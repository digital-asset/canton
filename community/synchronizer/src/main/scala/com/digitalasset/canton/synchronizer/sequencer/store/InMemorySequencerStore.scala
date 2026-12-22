// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.store

import cats.data.EitherT
import cats.syntax.option.*
import cats.syntax.order.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{CloseContext, FlagCloseable, FutureUnlessShutdown}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.sequencing.protocol.{Batch, ClosedEnvelope}
import com.digitalasset.canton.synchronizer.block.UninitializedBlockHeight
import com.digitalasset.canton.synchronizer.block.update.InFlightAggregations
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.*
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerBatchingConfig
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.digitalasset.nonempty.NonEmptyReturningOps.*
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentSkipListMap}
import scala.collection.concurrent.TrieMap
import scala.collection.immutable.SortedSet
import scala.collection.mutable
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

/** Thrown when a record that must be unique is inserted with a non-unique key. Mirrors the type of
  * exceptions that we would expect to see from a database.
  */
class UniqueKeyViolationException(message: String) extends RuntimeException(message)

class InMemorySequencerStore(
    protocolVersion: ProtocolVersion,
    override val sequencerMember: Member,
    protected val loggerFactory: NamedLoggerFactory,
    protected override val timeouts: ProcessingTimeout,
    override protected val sequencerMetrics: SequencerMetrics,
)(implicit
    protected val executionContext: ExecutionContext
) extends SequencerStore
    with FlagCloseable {

  override protected val batchingConfig: SequencerBatchingConfig = SequencerBatchingConfig()

  private case class StoredPayload(instanceDiscriminator: UUID, content: ByteString)

  private val nextNewMemberId = new AtomicInteger()
  private val memberMap = TrieMap[Member, RegisteredMember]()
  private val memberOnboardedAt = TrieMap[Member, CantonTimestamp]()
  private val memberPrunedPreviousEventTimestamps: mutable.Map[Member, CantonTimestamp] =
    mutable.Map.empty
  private val payloads = new ConcurrentSkipListMap[CantonTimestamp, StoredPayload]()
  private val events = new ConcurrentSkipListMap[CantonTimestamp, StoreEvent[PayloadId]]()
  private val watermark = new AtomicReference[Option[Watermark]](None)
  // using a concurrent hash map for the thread safe computeIfPresent updates
  private val acknowledgements =
    new ConcurrentHashMap[SequencerMemberId, CantonTimestamp]()
  private val lowerBound =
    new AtomicReference[Option[(CantonTimestamp, Option[CantonTimestamp])]](None)

  override def validateCommitMode(
      configuredCommitMode: CommitMode
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, String, Unit] =
    // we're running in-memory so we immediately committing to the "store" we have
    EitherTUtil.unitUS

  protected override def registerOnboardingMemberInternal(
      member: Member,
      timestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[RegisteredMember] =
    FutureUnlessShutdown.pure {
      memberMap
        .getOrElseUpdate(
          member, {
            memberOnboardedAt.putIfAbsent(member, timestamp).discard
            RegisteredMember.Onboarding(SequencerMemberId(nextNewMemberId.getAndIncrement()))
          },
        )
    }

  protected override def registerMemberInternal(member: Member, timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[RegisteredMember] =
    FutureUnlessShutdown.pure {
      memberMap
        .updateWith(member) {
          case Some(registeredMember) =>
            registeredMember match {
              case RegisteredMember.Onboarding(memberId) =>
                Some(RegisteredMember.Active(memberId, timestamp))
              case existing =>
                Some(existing)
            }
          case None =>
            Some(
              RegisteredMember.Active(
                SequencerMemberId(nextNewMemberId.getAndIncrement()),
                timestamp,
              )
            )
        }
        .getOrElse(
          // Never happens as long as we return Some(_) above
          ErrorUtil.invalidState(s"Failed to register member $member")
        )
    }

  protected override def lookupMemberInternal(member: Member)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[RegisteredMember]] =
    FutureUnlessShutdown.pure(
      memberMap.get(member)
    )

  protected override def lookupMembersInternal(members: Set[Member])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[Member, Option[RegisteredMember]]] =
    FutureUnlessShutdown.pure(
      members.map { member =>
        member -> memberMap.get(member)
      }.toMap
    )

  override def allRegisteredMembers(registeredAtBeforeInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Set[Member]] =
    FutureUnlessShutdown.pure(
      memberMap
        .filter { case (_, registeredMember) =>
          registeredMember.registeredFrom.exists(_ <= registeredAtBeforeInclusive)
        }
        .map { case (member, _) => member }
        .toSet
    )

  override def onboardingMembersAt(asOf: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Set[Member]] =
    FutureUnlessShutdown.pure(
      memberMap.collect {
        case (member, _: RegisteredMember.Onboarding) => member
        case (member, RegisteredMember.Active(_, registeredAt))
            if registeredAt >= asOf && memberOnboardedAt.contains(member) =>
          member
      }.toSet
    )

  override def savePayloads(
      payloadsToInsert: NonEmpty[Seq[BytesPayload]],
      instanceDiscriminator: UUID,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SavePayloadsError, Unit] =
    EitherT.pure[FutureUnlessShutdown, SavePayloadsError](
      payloadsToInsert.foreach { case BytesPayload(id, content) =>
        // payloads that already exist are left untouched
        val _ = payloads.putIfAbsent(id.unwrap, StoredPayload(instanceDiscriminator, content))
      }
    )

  override def saveEvents(instanceIndex: Int, eventsToInsert: NonEmpty[Seq[Sequenced[PayloadId]]])(
      implicit traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    FutureUnlessShutdown.pure(
      eventsToInsert.foreach { event =>
        Option(events.putIfAbsent(event.timestamp, event.event))
          .foreach(_ =>
            throw new UniqueKeyViolationException(
              s"Event timestamp is not unique [${event.timestamp}]"
            )
          )
      }
    )

  // Disable the buffer for in-memory store
  override def bufferedEventsMaxMemory: BytesUnit = BytesUnit.zero

  override def resetWatermark(instanceIndex: Int, ts: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SaveWatermarkError, Unit] =
    EitherT.pure[FutureUnlessShutdown, SaveWatermarkError] {
      watermark.getAndUpdate {
        case None => None
        case Some(current) if ts <= current.timestamp => Some(Watermark(ts, online = false))
        case Some(current) => Some(current)
      }.discard
    }

  override def saveWatermark(instanceIndex: Int, ts: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SaveWatermarkError, Unit] =
    EitherT.pure[FutureUnlessShutdown, SaveWatermarkError] {
      watermark.set(Some(Watermark(ts, online = true)))
    }

  override def fetchWatermark(instanceIndex: Int, maxRetries: Int = retry.Forever)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[Watermark]] =
    FutureUnlessShutdown.pure(watermark.get())

  override def safeWatermark(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    FutureUnlessShutdown.pure(watermark.get.map(_.timestamp))

  override def goOffline(instanceIndex: Int)(implicit
      traceContext: TraceContext,
      callerCloseContext: CloseContext,
  ): FutureUnlessShutdown[Unit] =
    FutureUnlessShutdown.unit

  override def goOnline(instanceIndex: Int, now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[CantonTimestamp] =
    FutureUnlessShutdown.pure {
      // we're the only sequencer that can write the watermark so just take the provided value
      watermark.set(Some(Watermark(now, online = true)))
      now
    }

  override protected def readEventsInternal(
      memberId: SequencerMemberId,
      memberRegisteredFrom: CantonTimestamp,
      fromExclusiveO: Option[CantonTimestamp] = None,
      limit: Int = 100,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[ReadEvents] = FutureUnlessShutdown.pure {
    import scala.jdk.CollectionConverters.*

    val watermarkO = watermark.get().map(_.timestamp)

    // if there's no watermark, we can't return any events
    watermarkO.fold[ReadEvents](SafeWatermark(watermarkO)) { watermark =>
      val payloads =
        fromExclusiveO
          .map(_ max memberRegisteredFrom)
          .fold(events.tailMap(CantonTimestamp.MinValue, true))(events.tailMap(_, false))
          .entrySet()
          .iterator()
          .asScala
          .takeWhile(e => e.getKey <= watermark)
          .filter(e => isMemberRecipient(memberId)(e.getValue))
          .take(limit)
          .map { entry =>
            val event = entry.getValue match {
              case deliver: DeliverStoreEvent[PayloadId] =>
                val sequencerMemberId = memberMap
                  .getOrElse(
                    sequencerMember,
                    ErrorUtil.invalidState(
                      s"Sequencer member $sequencerMember is not registered in the sequencer store"
                    ),
                  )
                  .memberId
                if (deliver.members.contains(sequencerMemberId)) {
                  deliver.copy(members = NonEmpty(SortedSet, memberId, sequencerMemberId))
                } else {
                  deliver.copy(members = NonEmpty(SortedSet, memberId))
                }
              case other => other
            }
            Sequenced(entry.getKey, event, fromStore = true)
          }
          .toList

      if (payloads.nonEmpty)
        ReadEventPayloads(payloads)
      else
        SafeWatermark(Some(watermark))
    }
  }

  override def readPayloads(payloadIds: Seq[IdOrPayload], member: Member, recentEvents: Boolean)(
      implicit traceContext: TraceContext
  ): FutureUnlessShutdown[Map[PayloadId, Batch[ClosedEnvelope]]] =
    FutureUnlessShutdown.pure(
      payloadIds.flatMap {
        case id: PayloadId =>
          Option(payloads.get(id.unwrap))
            .map(storedPayload =>
              id -> BytesPayload(id, storedPayload.content)
                .decodeBatchAndTrim(member)
            )
            .toList
        case payload: BytesPayload =>
          List(
            payload.id -> payload.decodeBatchAndTrim(member)
          )
      }.toMap
    )

  override def readPayloadsByIdWithoutCacheLoading(
      payloadIds: Seq[IdOrPayload]
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[PayloadId, Batch[ClosedEnvelope]]] =
    FutureUnlessShutdown.pure(
      payloadIds.flatMap {
        case id: PayloadId =>
          Option(payloads.get(id.unwrap))
            .map(storedPayload =>
              id -> BytesPayload(id, storedPayload.content)
                .decodeBatch()
            )
            .toList
        case payload: BytesPayload =>
          List(payload.id -> payload.decodeBatch())
      }.toMap
    )

  private def isMemberRecipient(member: SequencerMemberId)(event: StoreEvent[?]): Boolean =
    event match {
      case deliver: DeliverStoreEvent[?] =>
        deliver.members.contains(SequencerMemberId.Broadcast) ||
        deliver.members.contains(
          member
        ) // only if they're a recipient (sender should already be a recipient)
      case receipt: ReceiptStoreEvent => receipt.sender == member // only if we're the sender
      case error: DeliverErrorStoreEvent => error.sender == member // only if we're the sender
    }

  /** No implementation as only required for crash recovery */
  override def deleteEventsPastWatermark(instanceIndex: Int)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    FutureUnlessShutdown.pure(watermark.get().map(_.timestamp))

  def fetchPreviousEventTimestamp(memberId: SequencerMemberId, timestampInclusive: CantonTimestamp)(
      implicit traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    FutureUnlessShutdown.pure {
      events
        .headMap(
          timestampInclusive.min(
            watermark.get().map(_.timestamp).getOrElse(CantonTimestamp.MaxValue)
          ),
          true,
        )
        .asScala
        .filter { case (_, event) => isMemberRecipient(memberId)(event) }
        .map { case (ts, _) => ts }
        .maxOption
        .orElse(memberPrunedPreviousEventTimestamps.get(lookupExpectedMember(memberId)))
    }

  override def acknowledge(
      member: SequencerMemberId,
      timestamp: CantonTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.pure {
    // update the acknowledges with this timestamp only if greater than a existing value
    val _ = acknowledgements
      .compute(
        member,
        (_, existingOrNull) => Option(existingOrNull).map(_ max timestamp).getOrElse(timestamp),
      )
  }

  override def latestAcknowledgements()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[SequencerMemberId, CantonTimestamp]] =
    FutureUnlessShutdown.pure(acknowledgements.asScala.toMap)

  override def fetchLowerBound()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[(CantonTimestamp, Option[CantonTimestamp])]] =
    FutureUnlessShutdown.pure(lowerBound.get())

  override def saveLowerBound(
      ts: CantonTimestamp,
      latestTopologyClientTimestamp: Option[CantonTimestamp],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SaveLowerBoundError, Unit] = {
    val newValueO = lowerBound.updateAndGet { existingO =>
      existingO
        .map { case (existingTs, existingTopologyTs) =>
          (existingTs max ts, existingTopologyTs max latestTopologyClientTimestamp)
        }
        .getOrElse((ts, latestTopologyClientTimestamp))
        .some
    }

    newValueO match {
      case Some(updatedValue) =>
        EitherT.cond[FutureUnlessShutdown](
          updatedValue == (ts, latestTopologyClientTimestamp),
          (),
          SaveLowerBoundError.BoundLowerThanExisting(
            updatedValue,
            (ts, latestTopologyClientTimestamp),
          ),
        )
      case None => // shouldn't happen
        ErrorUtil.internalError(new IllegalStateException("Lower bound should have been updated"))
    }
  }

  override protected[store] def pruneEvents(beforeExclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Int] =
    FutureUnlessShutdown.pure(prune(events, beforeExclusive))

  override protected[store] def prunePayloads(beforeExclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Int] =
    FutureUnlessShutdown.pure(prune(payloads, beforeExclusive))

  private def prune[A](
      timeOrderedSkipMap: ConcurrentSkipListMap[CantonTimestamp, A],
      pruningTimestamp: CantonTimestamp,
  ): Int = {
    val removed = new AtomicInteger()

    // .headMap returns everything before and not including the timestamp.
    // as the pruning timestamp should have been calculated based on the safe watermarks, and we ensure no records earlier
    // than these are inserted we can safely do this iteration to remove.
    timeOrderedSkipMap.headMap(pruningTimestamp) forEach { case (timestamp, _) =>
      removed.incrementAndGet()
      val _ = timeOrderedSkipMap.remove(timestamp)
    }

    removed.get()
  }

  override def findPruningTimestamp(skip: NonNegativeInt)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] = FutureUnlessShutdown.pure {
    import scala.jdk.OptionConverters.*
    events.keySet().stream().skip(skip.value.toLong).findFirst().toScala
  }

  override def status(
      now: CantonTimestamp
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[SequencerPruningStatus] =
    FutureUnlessShutdown.pure(internalStatus(now))

  override def statusOfMembers(now: CantonTimestamp, members: Set[Member])(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SequencerPruningStatus] =
    FutureUnlessShutdown.pure {
      SequencerPruningStatus(
        lowerBound = CantonTimestamp.Epoch,
        now = now,
        members = memberMap.collect {
          case (member, registeredMember)
              if members.contains(member) &&
                (registeredMember.registeredFrom.exists(_ <= now) ||
                  memberOnboardedAt.get(member).exists(_ <= now)) =>
            memberStatusAt(member, registeredMember, now, lastAcknowledged = None)
        }.toSet,
      )
    }

  private def internalStatus(
      now: CantonTimestamp
  ): SequencerPruningStatus =
    SequencerPruningStatus(
      lowerBound =
        lowerBound.get().map { case (timestamp, _) => timestamp }.getOrElse(CantonTimestamp.Epoch),
      now = now,
      members = memberMap.collect {
        case (member, registeredMember)
            if registeredMember.registeredFrom.exists(_ <= now) ||
              memberOnboardedAt.get(member).exists(_ <= now) =>
          memberStatusAt(
            member,
            registeredMember,
            now,
            acknowledgements.asScala.get(registeredMember.memberId),
          )
      }.toSet,
    )

  /** This store does not support multiple concurrent instances so will do nothing. */
  override def markLaggingSequencersOffline(cutoffTime: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = FutureUnlessShutdown.unit

  /** Members must be registered to receive a memberId, so can typically assume they exist in this
    * structure
    */
  private def lookupExpectedMember(memberId: SequencerMemberId): Member =
    memberMap
      .collectFirst {
        case (member, registeredMember) if registeredMember.memberId == memberId =>
          member
      }
      .getOrElse(sys.error(s"Member id [$memberId] is not registered"))

  override protected def disableMemberInternal(
      memberId: SequencerMemberId
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    FutureUnlessShutdown.pure {
      val member = lookupExpectedMember(memberId)
      val registeredMember = memberMap(member)
      memberMap
        .put(member, RegisteredMember.Disabled(memberId, registeredMember.registeredFrom))
        .discard
    }

  /** There can be no other sequencers sharing this storage */
  override def fetchOnlineInstances(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SortedSet[Int]] =
    FutureUnlessShutdown.pure(SortedSet.empty)

  @VisibleForTesting
  override protected[canton] def countRecords(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SequencerStoreRecordCounts] =
    FutureUnlessShutdown.pure(
      SequencerStoreRecordCounts(
        events.size().toLong,
        events.asScala.values.flatMap(_.members).size.toLong,
        payloads.size.toLong,
      )
    )

  override def readStateAtTimestamp(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SequencerSnapshot] = {

    // expand every event with members, group by timestamps per member, and take the max timestamp
    val previousEventTimestamps = events
      .headMap(timestamp, true)
      .asScala
      .toList
      .flatMap { case (timestamp, event) =>
        event.members.toList.map(member => (member, timestamp))
      }
      .groupMap1 { case (member, _) => member } { case (_, timestamp) => timestamp }
      .map { case (memberId, timestamps) =>
        (lookupExpectedMember(memberId), Some(timestamps.max1))
      }

    val previousEventTimestampsWithFallback = memberMap.keySet.map { member =>
      member -> previousEventTimestamps.getOrElse(
        member,
        memberPrunedPreviousEventTimestamps.get(member),
      )
    }.toMap

    FutureUnlessShutdown.pure(
      SequencerSnapshot(
        timestamp,
        UninitializedBlockHeight,
        previousEventTimestampsWithFallback,
        internalStatus(timestamp),
        InFlightAggregations.empty,
        None,
        protocolVersion,
        Seq.empty,
        Seq.empty,
      )
    )
  }

  override protected def updatePrunedPreviousEventTimestampsInternal(
      updatedPreviousTimestamps: Map[SequencerMemberId, CantonTimestamp]
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    updatedPreviousTimestamps.foreach { case (memberId, timestamp) =>
      memberPrunedPreviousEventTimestamps.put(lookupExpectedMember(memberId), timestamp).discard
    }
    FutureUnlessShutdown.unit
  }

  // Buffer is disabled for in-memory store
  override protected def preloadBufferInternal()(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    FutureUnlessShutdown.unit

  override def latestTopologyClientRecipientTimestamp(
      member: Member,
      timestampExclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    fetchLowerBound().map { lowerBoundO =>
      val registeredMember = memberMap.getOrElse(
        member,
        ErrorUtil.invalidState(
          s"Member $member is not registered in the sequencer store"
        ),
      )
      val sequencerMemberId = memberMap
        .getOrElse(
          sequencerMember,
          ErrorUtil.invalidState(
            s"Sequencer member $sequencerMember is not registered in the sequencer store"
          ),
        )
        .memberId
      val latestTopologyTimestampCandidate = events
        .headMap(
          timestampExclusive.min(
            watermark.get().map(_.timestamp).getOrElse(CantonTimestamp.MaxValue)
          ),
          false,
        )
        .asScala
        .filter { case (_, event) =>
          isMemberRecipient(registeredMember.memberId)(event) && isMemberRecipient(
            sequencerMemberId
          )(
            event
          )
        }
        .map { case (ts, _) => ts }
        .maxOption
        .orElse(
          memberPrunedPreviousEventTimestamps.get(member)
        )

      lowerBoundO match {
        // if onboarded / pruned and the candidate returns below the lower bound (from sequencer_members table),
        // we should rather use the lower bound
        case Some((lowerBound, topologyLowerBound))
            if latestTopologyTimestampCandidate.forall(_ < lowerBound) =>
          topologyLowerBound
        // if no lower bound is set we use the candidate or fall back to the member registration time
        case _ => latestTopologyTimestampCandidate.orElse(registeredMember.registeredFrom)
      }
    }

  override def previousEventTimestamp(
      memberId: SequencerMemberId,
      timestampExclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] = FutureUnlessShutdown.pure(
    events
      .headMap(
        timestampExclusive.min(
          watermark.get().map(_.timestamp).getOrElse(CantonTimestamp.MaxValue)
        ),
        false,
      )
      .asScala
      .filter { case (_, event) => isMemberRecipient(memberId)(event) }
      .map { case (ts, _) => ts }
      .maxOption
      .orElse(
        memberPrunedPreviousEventTimestamps.get(lookupExpectedMember(memberId))
      )
  )
}
