// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.inspection

import cats.Eval
import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.ledger.participant.state.InternalIndexService.{
  AcsUpdate,
  AcsUpdateContainer,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.commitment.ReceivedAcsCommitments
import com.digitalasset.canton.participant.protocol.messages.{
  AcsCommitmentState,
  ComputedAcsDigest,
  TimeRange,
}
import com.digitalasset.canton.participant.store.AcsCommitmentPeriodStore.{
  CommitmentMatchPeriod,
  MatchedCommitmentMatchPeriod,
  MismatchedOrUnexpectedCommitmentMatchPeriod,
  OutstandingCommitmentMatchPeriod,
}
import com.digitalasset.canton.participant.store.AcsDigestStore.{AcsDigest, AcsDigestUpdate}
import com.digitalasset.canton.participant.store.{AcsCommitmentPeriodStore, AcsDigestStore}
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.protocol.messages.{CommitmentPeriod, Digest}
import com.digitalasset.canton.topology.{ParticipantId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ErrorUtil, MonadUtil}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Sink

import scala.collection.immutable.SortedMap
import scala.concurrent.ExecutionContext

class CommitmentInspection(
    syncPersistentStateManager: SyncPersistentStateManager,
    synchronizerOffsetStore: SynchronizerOffsetStore,
    internalIndexService: Eval[InternalIndexService],
    stringInterningEval: Eval[StringInterning],
    override protected val loggerFactory: NamedLoggerFactory,
    parallelism: PositiveInt,
)(implicit ec: ExecutionContext, mat: Materializer)
    extends NamedLogging {

  import CommitmentInspection.*

  private def stringInterning = stringInterningEval.value

  /** Using TimeRange instead of CommitmentPeriod for consistency across the entire feature.
    * TimeRange is expected to be validated before the call (the range should be non-empty)
    */
  def lookupAcsComputedDigests(
      synchronizerId: SynchronizerId,
      validity: TimeRange,
      counterparticipantId: ParticipantId,
      includeNonTickCheckpoints: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[ComputedAcsDigest]] = {
    val acsDigestStore = getAcsDigestStore(synchronizerId)

    for {
      checkpoints <- lookupCheckpointsWithinCommitmentPeriod(
        acsDigestStore,
        synchronizerId,
        validity,
        includeNonTickCheckpoints,
      )

      internalizedCounterparticipantId = internalizeCounterparticipant(counterparticipantId)

      acsDigests <- MonadUtil
        .parTraverseWithLimit(parallelism)(checkpoints) { checkpoint =>
          acsDigestStore.participant
            .lookup(
              internalizedCounterparticipantId,
              checkpoint.offset,
            )
            .map { updateO =>
              updateO.collect {
                case AcsDigestUpdate(
                      AcsDigest(_, _, digestTimestamp, Some(rawDigest), _),
                      _,
                    ) =>
                  ComputedAcsDigest(
                    counterparticipantId,
                    TimeRange(
                      digestTimestamp.immediatePredecessor,
                      checkpoint.recordTime,
                    ),
                    !checkpoint.checkpointType.isTickCheckpoint,
                    Digest.hashDigest(rawDigest).getCryptographicEvidence,
                  )
              }
            }
        }
        .map { updates =>
          updates.flatten
        }
    } yield acsDigests
  }

  @VisibleForTesting
  private[inspection] def lookupCheckpointsWithinCommitmentPeriod(
      acsDigestStore: AcsDigestStore,
      synchronizerId: SynchronizerId,
      timeRange: TimeRange,
      includeNonTickCheckpoints: Boolean,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[AcsDigestStore.Checkpoint]] = {
    val checkpointFilter =
      if (includeNonTickCheckpoints) AcsDigestStore.allCheckpointsFilter
      else AcsDigestStore.checkpointTickFilter

    // We search for offsets first, potentially more broadly than needed.
    // Unnecessary checkpoints are then filtered out.
    for {
      fromOffsetExclusiveO <- synchronizerOffsetStore.lastSynchronizerOffsetBeforeOrAt(
        synchronizerId,
        timeRange.startExclusive,
      )
      toOffsetInclusiveO <- synchronizerOffsetStore.firstSynchronizerOffsetAfterOrAt(
        synchronizerId,
        timeRange.endInclusive,
      )

      checkpoints <- acsDigestStore.checkpointsBetween(
        fromOffsetExclusiveO.map(_.offset),
        toOffsetInclusiveO.map(_.offset).getOrElse(Offset.MaxValue),
        checkpointFilter,
      )
    } yield checkpoints.filter { checkpoint =>
      checkpoint.recordTime > timeRange.startExclusive && checkpoint.recordTime <= timeRange.endInclusive
    }
  }

  /** Using TimeRange instead of CommitmentPeriod for consistency across the entire feature.
    * TimeRange is expected to be validated before the call (the range should be non-empty)
    */
  def lookupAcsCommitmentStates(
      synchronizerId: SynchronizerId,
      timeRange: TimeRange,
      counterparticipantId: ParticipantId,
      limit: PositiveInt,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[AcsCommitmentState]] = {
    val acsCommitmentPeriodStore = getAcsCommitmentPeriodStore(synchronizerId)

    val internalizedCounterparticipantId = internalizeCounterparticipant(counterparticipantId)

    val periods = Seq(
      internalizedCounterparticipantId -> CommitmentPeriod.tryCreate(
        timeRange.startExclusive,
        timeRange.endInclusive,
      )
    )

    for {
      originalMatchedPeriods <- acsCommitmentPeriodStore.lookupMatched(periods)
      originalOutstandingPeriods <- acsCommitmentPeriodStore.lookupOutstanding(periods)
      originalMismatchedOrUnexpectedPeriods <- acsCommitmentPeriodStore
        .lookupMismatchedOrUnexpected(periods)

      // `fromExclusive` should be unique across all the periods
      combined = SortedMap.from[CantonTimestamp, TaggedCommitmentMatchPeriod](
        originalMatchedPeriods.map(period =>
          period.fromExclusive -> TaggedCommitmentMatchPeriod.Matched(period)
        )
          ++ originalOutstandingPeriods.map(period =>
            period.fromExclusive -> TaggedCommitmentMatchPeriod.Outstanding(period)
          )
          ++ originalMismatchedOrUnexpectedPeriods.map(period =>
            period.fromExclusive -> TaggedCommitmentMatchPeriod.MismatchedOrUnexpected(
              period
            )
          )
      )

      combinedLimited = combined.take(limit.value).toSeq.map(_._2)

      periodsToLookupHashes = combinedLimited.collect {
        case TaggedCommitmentMatchPeriod.Matched(period) => period
        case TaggedCommitmentMatchPeriod.MismatchedOrUnexpected(period) => period
      }

      hashes <- lookupHashesForCommitmentPeriods(
        synchronizerId,
        periodsToLookupHashes,
      )
    } yield {
      combinedLimited.map { taggedCommitmentMatchPeriod =>
        val state = taggedCommitmentMatchPeriod match {
          case TaggedCommitmentMatchPeriod.Outstanding(outstanding) =>
            AcsCommitmentState.State.Outstanding(outstanding.hashedDigest)
          case TaggedCommitmentMatchPeriod.Matched(matched) =>
            AcsCommitmentState.State.Match(hashes(matched.offset))
          case TaggedCommitmentMatchPeriod.MismatchedOrUnexpected(mismatchedOrUnexpected) =>
            val receivedHash = hashes(mismatchedOrUnexpected.offset)

            mismatchedOrUnexpected.hashedDigest match {
              case Some(expectedHash) =>
                AcsCommitmentState.State.Mismatch(
                  expectedHash,
                  receivedHash,
                )
              case None =>
                AcsCommitmentState.State.Unexpected(
                  receivedHash
                )
            }
        }

        val commitmentPeriod = taggedCommitmentMatchPeriod.commitmentPeriod

        AcsCommitmentState(
          counterparticipantId,
          TimeRange(
            commitmentPeriod.fromExclusive,
            commitmentPeriod.toInclusive,
          ),
          state,
        )
      }
    }
  }

  private def lookupHashesForCommitmentPeriods[Digest](
      synchronizerId: SynchronizerId,
      commitmentPeriods: Seq[CommitmentMatchPeriod[Digest, Offset]],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[Offset, ByteString]] =
    MonadUtil
      .parTraverseWithLimit(parallelism)(commitmentPeriods) { commitmentPeriod =>
        lookupAcsUpdateDigestHash(synchronizerId, commitmentPeriod).map { hash =>
          commitmentPeriod.offset -> hash
        }
      }
      .map(_.toMap)

  private def lookupAcsUpdateDigestHash(
      synchronizerId: SynchronizerId,
      commitmentPeriod: CommitmentMatchPeriod[?, Offset],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[ByteString] = {
    // Decrement the offset to change it from inclusive to exclusive
    // If the offset is already zero, then the returned None is a valid input for `acsUpdates`
    val lookupOffset = commitmentPeriod.offset.decrement

    val hashF = internalIndexService.value
      // TODO(#38382) Use a more efficient way to query the single update
      // For example, extend the IndexUpdateService.getUpdateBy method
      .acsUpdates(synchronizerId, lookupOffset)
      .collect { case AcsUpdateContainer(AcsUpdate.AcsCommitment(payload), _, offset, _) =>
        payload -> offset
      }
      .runWith(Sink.headOption)
      .map { resultO =>
        val (payload, offset) = resultO.getOrElse(
          ErrorUtil.invalidState(
            s"Digest hash returned by the index service for commitment period $commitmentPeriod cannot be empty"
          )
        )

        ErrorUtil.requireState(
          offset === commitmentPeriod.offset,
          s"Offset of the retrieved ACS update ($offset) must be the same as the offset of the commitment period (${commitmentPeriod.offset})",
        )

        ReceivedAcsCommitments.fromTrustedByteString(payload) match {
          case Right(commitments) =>
            commitments.messages
              // We assume that a single ACS commitment batch contains only one commitment
              // for each period. (Otherwise, in case of a mismatch, the first such entry
              // is the one that triggered the mismatch. But in case of a match,
              // we wouldn't be able to reconstruct the correct entry.)
              .find(
                _.acsCommitment.period.overlaps(commitmentPeriod.commitmentPeriod)
              )
              .map(_.acsCommitment.digest)
              .getOrElse(
                ErrorUtil.invalidArgument(
                  s"[CommitmentInspection] Expected commitment was not found for commitment period $commitmentPeriod"
                )
              )
          case Left(error) =>
            ErrorUtil.invalidArgument(
              s"[CommitmentInspection] An error occurred when deserializing commitments: ${error.message}"
            )
        }
      }

    FutureUnlessShutdown.outcomeF(hashF)
  }

  private def getAcsCommitmentPeriodStore(synchronizerId: SynchronizerId)(implicit
      traceContext: TraceContext
  ): AcsCommitmentPeriodStore =
    syncPersistentStateManager
      .acsCommitmentPeriodStore(synchronizerId)
      .getOrElse(
        ErrorUtil.invalidArgument("AcsDigestStore not initialized")
      )

  private def getAcsDigestStore(synchronizerId: SynchronizerId)(implicit
      traceContext: TraceContext
  ): AcsDigestStore =
    syncPersistentStateManager
      .acsDigestStore(synchronizerId)
      .getOrElse(
        ErrorUtil.invalidArgument("AcsDigestStore not initialized")
      )

  private def internalizeCounterparticipant(
      counterparticipantId: ParticipantId
  )(implicit traceContext: TraceContext) =
    stringInterning.participantId
      .tryInternalize(
        counterparticipantId.toLf
      )
      .getOrElse(
        ErrorUtil.invalidArgument(s"Failed to internalize participant $counterparticipantId")
      )
}

object CommitmentInspection {

  private sealed trait TaggedCommitmentMatchPeriod extends Product with Serializable {
    def commitmentPeriod: CommitmentPeriod
  }

  private object TaggedCommitmentMatchPeriod {
    final case class Outstanding(matchPeriod: OutstandingCommitmentMatchPeriod)
        extends TaggedCommitmentMatchPeriod {
      override def commitmentPeriod: CommitmentPeriod = matchPeriod.commitmentPeriod
    }

    final case class MismatchedOrUnexpected(
        matchPeriod: MismatchedOrUnexpectedCommitmentMatchPeriod
    ) extends TaggedCommitmentMatchPeriod {
      override def commitmentPeriod: CommitmentPeriod = matchPeriod.commitmentPeriod
    }

    final case class Matched(matchPeriod: MatchedCommitmentMatchPeriod)
        extends TaggedCommitmentMatchPeriod {
      override def commitmentPeriod: CommitmentPeriod = matchPeriod.commitmentPeriod
    }
  }
}
