// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.mediator

import cats.data.EitherT
import cats.implicits.toFunctorFilterOps
import cats.syntax.foldable.*
import cats.syntax.functor.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{SynchronizerCryptoClient, SynchronizerSnapshotSyncCryptoApi}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.error.MediatorError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{CloseContext, FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.RequestId
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.RequestRefused
import com.digitalasset.canton.sequencing.client.SequencerClientSend.SendRequestTimestamps
import com.digitalasset.canton.sequencing.client.{
  SendAsyncClientError,
  SendCallback,
  SendResult,
  SequencerClientSend,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{MediatorId, ParticipantId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, FutureUnlessShutdownUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{LfPartyId, config}
import com.digitalasset.nonempty.NonEmpty

import java.time.Duration
import scala.concurrent.ExecutionContext

/** Sends confirmation result messages to the informee participants of a request. The result message
  * contains only one envelope addressed to a given informee participant. If the underlying request
  * has several root hashes and is therefore rejected, the VerdictSender will send several batches
  * (one per root hash).
  */
private[mediator] trait VerdictSender {

  /** Logs and skips results with no active informee participants to receive them. */
  def sendResult(
      requestId: RequestId,
      request: MediatorConfirmationRequest,
      verdict: Verdict,
      decisionTime: CantonTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  def sendResultBatch(
      requestId: RequestId,
      batch: Batch[DefaultOpenEnvelope],
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      // refers to the `clock.now` at the time of signing the verdicts
      approximateTimestampForSigning: CantonTimestamp,
      decisionTime: CantonTimestamp,
      aggregationRule: AggregationRule,
      sendVerdictWithDelay: Option[Duration],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]

  /** Mediator rejects are important for situations where malformed mediator confirmation request or
    * RHMs can have valid state and thus consume resources on the participant side. A prompt
    * rejection will allow to free these resources. RHMs are used in this method to identify the
    * affected participants that may have received them and to whom the rejects will be addressed
    * to.
    */
  def sendReject(
      requestId: RequestId,
      requestO: Option[MediatorConfirmationRequest],
      rootHashMessages: Seq[OpenEnvelope[RootHashMessage[SerializedRootHashMessagePayload]]],
      rejectionReason: Verdict.MediatorReject,
      decisionTime: CantonTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit]
}

private[mediator] object VerdictSender {
  def apply(
      sequencerSend: SequencerClientSend,
      crypto: SynchronizerCryptoClient,
      mediatorId: MediatorId,
      parameters: VerdictSenderParameters,
      clock: Clock,
      loggerFactory: NamedLoggerFactory,
  )(implicit executionContext: ExecutionContext, closeContext: CloseContext): VerdictSender =
    new DefaultVerdictSender(sequencerSend, crypto, mediatorId, parameters, clock, loggerFactory)
}

final case class VerdictSenderParameters(
    enableDelay: Boolean,
    livenessMargin: NonNegativeInt,
    immediateBeforeDeadline: config.NonNegativeFiniteDuration,
    initialDelay: config.NonNegativeFiniteDuration,
    delay: config.NonNegativeFiniteDuration,
    parallelism: PositiveInt,
)

private[mediator] class DefaultVerdictSender(
    sequencerSend: SequencerClientSend,
    crypto: SynchronizerCryptoClient,
    mediatorId: MediatorId,
    parameters: VerdictSenderParameters,
    clock: Clock,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext, closeContext: CloseContext)
    extends VerdictSender
    with NamedLogging {
  private val protocolVersion = sequencerSend.protocolVersion

  override def sendResult(
      requestId: RequestId,
      request: MediatorConfirmationRequest,
      verdict: Verdict,
      decisionTime: CantonTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val resultET = for {
      // Checks for aggregation should be done with the snapshot at the time of the request.
      snapshot <- EitherT.right(crypto.awaitSnapshot(requestId.unwrap))
      aggregationRule <- EitherT
        .right(
          groupAggregationRule(
            snapshot.ipsSnapshot,
            request.mediator,
            protocolVersion,
          )
            .valueOr(err =>
              ErrorUtil.invalidState(
                s"Mediator rule should not fail at this point, the error was: $err"
              )
            )
        )
      sendVerdict <- EitherT
        .right(shouldSendVerdict(requestId, request.mediator, snapshot.ipsSnapshot))

      // we use a snapshot approximation to generate the signature, effectively "guessing" what the sequenced time
      // is going to be.
      currentSnapshotApproximation <- EitherT.right(crypto.currentSnapshotApproximation)
      // Reused for both the inner result message signing and the submission request signing
      // below, so that both signatures are computed as of the same approximate time.
      signingTimestamp = clock.now
      batch <- createResults(
        requestId,
        request,
        verdict,
        currentSnapshotApproximation,
        signingTimestamp,
        decisionTime,
      )
      _ <- EitherT.right[String](
        sendResultBatch(
          requestId,
          batch,
          Some(currentSnapshotApproximation),
          signingTimestamp,
          decisionTime,
          aggregationRule,
          sendVerdict,
        )
      )
    } yield ()

    // we don't want to halt the mediator if an individual send fails or if we're unable to create a batch, so just log
    resultET
      .leftMap(err => logger.warn(s"Failed to create or send result message for $requestId: $err"))
      .value
      .map(_.merge)
  }

  override def sendResultBatch(
      requestId: RequestId,
      batch: Batch[DefaultOpenEnvelope],
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      approximateTimestampForSigning: CantonTimestamp,
      decisionTime: CantonTimestamp,
      aggregationRule: AggregationRule,
      sendVerdictWithDelay: Option[Duration],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val callback: SendCallback = {
      case UnlessShutdown.Outcome(SendResult.Success(_)) =>
        logger.debug(s"Sent result for request ${requestId.unwrap}")
      case UnlessShutdown.Outcome(SendResult.Error(error)) =>
        val reason = error.reason
        reason match {
          // The V2 error may appear with PV36
          case SequencerErrors.AggregateSubmissionAlreadySent(_) =>
            logger.info(
              s"Result message was already sent for $requestId: $reason"
            )
          case SequencerErrors.SubmissionRequestRefused(_) =>
            logger.warn(
              s"Result message was refused for $requestId: $reason"
            )
          case _ =>
            logger.error(
              s"Failed to send result message for $requestId: $reason"
            )
        }
      case UnlessShutdown.Outcome(_: SendResult.Timeout) =>
        logger.info(
          s"Sequencing result message timed out asynchronously for request ${requestId.unwrap}"
        )
      case UnlessShutdown.AbortedDueToShutdown =>
        logger.debug("Sequencing result processing was aborted due to shutdown")
    }

    val sendET = if (sendVerdictWithDelay.nonEmpty) {
      implicit val metricsContext: MetricsContext = MetricsContext("type" -> "send-verdict")

      def doSend() =
        // the result of send request will be logged within the returned future however any error is effectively
        // discarded. Any error logged by the eventual callback will most likely occur after the returned future has
        // completed.
        // we use decision-time for max-sequencing-time as recipients will simply ignore the message if received after
        // that point.
        EitherTUtil.leftSubflatMap(
          sequencerSend
            .send(
              batch,
              currentSnapshotApproximation = currentSnapshotApproximation,
              timestamps = SendRequestTimestamps(
                // We reuse the same `approximateTimestampForSigning` used to sign the inner result message, so that both
                // signatures are computed as of the same approximate time (and thus consistently
                // pick the same session signing key, if any).
                approximateTimestampForSigning = approximateTimestampForSigning,
                maxSequencingTime = decisionTime,
              ),
              callback = callback,
              aggregationRule = Some(aggregationRule),
              amplify = true,
            )
        ) {
          case RequestRefused(refused) if refused.hasMaxSequencingTimeElapsed =>
            logger.info(
              s"Sequencing result message timed out synchronously for request ${requestId.unwrap}"
            )
            Right(())
          case SendAsyncClientError.RequestAlreadyExists(err) =>
            logger.info(s"Verdict aggregation for $requestId already completed $err.")
            Right(())
          case other =>
            Left(other)
        }

      // Delay the submission of the verdict to increase the chance that we don't have to process all mediator verdicts
      val delay = sendVerdictWithDelay.getOrElse(Duration.ZERO)
      if (
        delay.isZero || !parameters.enableDelay ||
        // if the request is about to expire, respond immediately to avoid the transaction failing
        // all this depends on the local clock being reasonably in sync with the sequencer's clock.
        // a send time beyond, or a deadline before, the timestamp range means "respond immediately"
        ((
          sequencerSend.clock.now.safeAdd(delay),
          decisionTime.safeSubtract(parameters.immediateBeforeDeadline.asJava),
        ) match {
          case (Right(sendAt), Right(sendBy)) => sendAt.isAfter(sendBy)
          case _ => true
        })
      ) {
        doSend()
      } else {
        logger.debug(s"Delaying sending of verdict by ${delay.toMillis} ms")
        EitherT
          .right(
            sequencerSend.clock
              .scheduleAfterCancelledOnShutdown(_ => (), "delayed-send-verdict", delay)
          )
          .flatMap(_ => doSend())
      }
    } else {
      logger.info(
        s"Not sending the message batch of size ${batch.envelopes.size} for request $requestId as this mediator is passive in the request's mediator group."
      )
      EitherTUtil.unitUS
    }
    EitherTUtil
      .logOnErrorU(sendET, s"Failed to send result to sequencer for request ${requestId.unwrap}")
      .value
      .void
  }

  private[this] def createResults(
      requestId: RequestId,
      request: MediatorConfirmationRequest,
      verdict: Verdict,
      snapshotForSigning: SynchronizerSnapshotSyncCryptoApi,
      now: CantonTimestamp,
      decisionTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Batch[DefaultOpenEnvelope]] =
    for {
      snapshot <- EitherT.right(crypto.awaitSnapshot(requestId.unwrap))
      informeesMap <- EitherT
        .right(
          informeesByParticipant(
            request.allInformees.toList,
            snapshot.ipsSnapshot,
          )
        )
      recipientSeq = informeesMap.keys.toSeq.map(MemberRecipient.apply)
      recipients <- EitherT.fromOption[FutureUnlessShutdown](
        NonEmpty
          .from(recipientSeq.map((r: Recipient) => NonEmpty(Set, r).toSet))
          .map(Recipients.recipientGroups),
        "No active participants for informees",
      )
      envelopes <- {
        val result = ConfirmationResultMessage.create(
          crypto.psid,
          request.viewType,
          requestId,
          request.rootHash,
          verdict,
          protocolVersion,
        )
        SignedProtocolMessage
          .signAndCreate(
            result,
            snapshotForSigning,
            Some(
              SigningTimestampOverrides(
                approximateTimestamp = now,
                validityPeriodEnd = Some(decisionTime),
              )
            ),
            protocolVersion,
          )
          .leftMap(_.toString)
          .map(signedResult => List(OpenEnvelope(signedResult, recipients)(protocolVersion)))
      }

    } yield Batch(envelopes, protocolVersion)

  private def informeesByParticipant(
      informees: List[LfPartyId],
      topologySnapshot: TopologySnapshot,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[ParticipantId, Set[LfPartyId]]] =
    for {
      participantsByParty <- topologySnapshot.activeParticipantsOfParties(informees)
    } yield {
      participantsByParty
        .foldLeft(Map.empty[ParticipantId, Set[LfPartyId]]) { case (acc, (party, participants)) =>
          participants.foldLeft(acc) { case (acc, participant) =>
            val parties = acc.getOrElse(participant, Set.empty) + party
            acc.updated(participant, parties)
          }
        }
    }

  private def shouldSendVerdict(
      requestId: RequestId,
      mediatorGroup: MediatorGroupRecipient,
      topologySnapshot: TopologySnapshot,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[Duration]] = {
    val mediatorGroupIndex = mediatorGroup.group
    topologySnapshot.mediatorGroup(mediatorGroupIndex).map { groupO =>
      val group = groupO
        .getOrElse(
          // This has been checked in the `validateRequest`
          ErrorUtil.invalidState(
            s"Unexpected absent mediator group $mediatorGroupIndex."
          )
        )
      val index = group.active.indexOf(mediatorId)
      if (index > -1) {
        val position =
          ((index + requestId.unwrap.toMicros) % group.active.size) - group.threshold.value - parameters.livenessMargin.value
        // if position is negative, then we want to send immediately as we are part of the first threshold + extra nodes
        // otherwise, send with a delay proportional to our position in the group
        if (position > -1) {
          Some(
            parameters.initialDelay.asJava.plusMillis(position * parameters.delay.asJava.toMillis)
          )
        } else Some(Duration.ZERO)
      } else None
    }
  }

  private def groupAggregationRule(
      topologySnapshot: TopologySnapshot,
      mediatorGroup: MediatorGroupRecipient,
      protocolVersion: ProtocolVersion,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, AggregationRule] = {
    val index = mediatorGroup.group
    for {
      mediatorGroup <- EitherT(
        topologySnapshot
          .mediatorGroup(index)
          .map(
            _.toRight(
              s"Mediator group $index does not exist in topology at ${topologySnapshot.timestamp}"
            )
          )
      )
    } yield {
      AggregationRule.activeMediators(
        mediatorGroup.index,
        protocolVersion,
      )
    }
  }

  override def sendReject(
      requestId: RequestId,
      requestO: Option[MediatorConfirmationRequest],
      rootHashMessages: Seq[OpenEnvelope[RootHashMessage[SerializedRootHashMessagePayload]]],
      rejectionReason: Verdict.MediatorReject,
      decisionTime: CantonTimestamp,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    // For each view type among the root hash messages,
    // we send one rejection message to all participants, where each participant is in its own recipient group.
    // This ensures that participants do not learn from the list of recipients who else is involved in the transaction.
    // This can happen without a malicious submitter, e.g., if the topology has changed.
    val recipientsByViewTypeAndRootHash =
      rootHashMessages
        .groupBy(m => m.protocolMessage.viewType -> m.protocolMessage.rootHash)
        .mapFilter { rhms =>
          val recipients = rhms
            .flatMap(_.recipients.allRecipients.collect[Recipient] {
              case p @ MemberRecipient(_: ParticipantId) => p
            })
            .toSet

          NonEmpty.from(recipients.toSeq)
        }
    if (recipientsByViewTypeAndRootHash.nonEmpty) {
      val mediatorGroupO = // we always use RHMs to figure out the mediator group, to address rejections from a correct mediator that participants that received the RHMs expect
        rootHashMessages.headOption // one RHM is enough because sequencer checks that all RHMs specify the same mediator recipient
          .flatMap { rhm =>
            rhm.recipients.allRecipients
              .collectFirst { case mediatorGroupRecipient: MediatorGroupRecipient =>
                mediatorGroupRecipient
              }
              .orElse {
                MediatorError.MalformedMessage
                  .Reject(
                    s"Received a root hash message for request $requestId without a mediator group recipient. Not sending a rejection."
                  )
                  .report()
                None
              }
          }
      mediatorGroupO.traverse_ {
        // if no mediator could be detected from RHMs, participants will also detect this and there's not need to send a reject
        mediatorGroup =>
          for {
            snapshot <- crypto.awaitSnapshot(requestId.unwrap)
            _ <- groupAggregationRule(snapshot.ipsSnapshot, mediatorGroup, protocolVersion).foldF(
              reason =>
                FutureUnlessShutdown.pure(
                  MediatorError.MalformedMessage
                    .Reject(
                      s"MediatorReject not sent. Failed to determine group aggregation rule for mediator $mediatorGroup due to: $reason"
                    )
                    .report()
                ),
              aggregationRule =>
                for {
                  // we use a snapshot approximation to generate the signature, effectively "guessing" what the sequenced time is going to be
                  currentSnapshotApproximation <- crypto.currentSnapshotApproximation
                  // Reused for both the inner rejection message signing and the submission request signing
                  // below, so that both signatures are computed as of the same approximate time.
                  signingTimestamp = clock.now
                  envs <- MonadUtil.parTraverseWithLimit(parameters.parallelism)(
                    recipientsByViewTypeAndRootHash.toSeq
                  ) { case ((viewType, rootHash), flatRecipients) =>
                    val rejection = ConfirmationResultMessage.create(
                      crypto.psid,
                      viewType,
                      requestId,
                      rootHash,
                      rejectionReason,
                      protocolVersion,
                    )

                    val recipients =
                      Recipients.recipientGroups(flatRecipients.map(r => NonEmpty(Set, r)))

                    SignedProtocolMessage
                      .trySignAndCreate(
                        rejection,
                        currentSnapshotApproximation,
                        Some(
                          SigningTimestampOverrides(
                            approximateTimestamp = signingTimestamp,
                            validityPeriodEnd = Some(decisionTime),
                          )
                        ),
                        protocolVersion,
                      )
                      .map(_ -> recipients)
                  }
                  batches = envs.map(Batch.of(protocolVersion, _))
                  sendVerdict <- shouldSendVerdict(requestId, mediatorGroup, snapshot.ipsSnapshot)
                } yield batches.foreach { batch =>
                  FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
                    sendResultBatch(
                      requestId,
                      batch,
                      Some(currentSnapshotApproximation),
                      signingTimestamp,
                      decisionTime,
                      aggregationRule = aggregationRule,
                      sendVerdict,
                    ),
                    s"Failed to send REJECT verdict for request=$requestId",
                  )
                },
            )
          } yield ()
      }
    } else FutureUnlessShutdown.unit
  }
}
