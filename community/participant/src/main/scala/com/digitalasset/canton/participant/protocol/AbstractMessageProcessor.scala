// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.functor.*
import com.daml.metrics.api.MetricsContext
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{SynchronizerCryptoClient, SynchronizerSnapshotSyncCryptoApi}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.{SequencedEventUpdate, Update}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FlagCloseable, FutureUnlessShutdown, HasCloseContext}
import com.digitalasset.canton.logging.NamedLogging
import com.digitalasset.canton.participant.protocol.conflictdetection.ActivenessSet
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.RequestId
import com.digitalasset.canton.protocol.messages.{
  ConfirmationResponses,
  ProtocolMessage,
  SignedProtocolMessage,
}
import com.digitalasset.canton.sequencing.client.SequencerClientSend.SendRequestTimestamps
import com.digitalasset.canton.sequencing.client.{
  SendAsyncClientError,
  SendCallback,
  SequencerClientSend,
}
import com.digitalasset.canton.sequencing.protocol.{Batch, MessageId, Recipients}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{ErrorUtil, FutureUnlessShutdownUtil, LoggerUtil}
import com.digitalasset.canton.{RequestCounter, SequencerCounter}
import org.slf4j.event.Level

import scala.concurrent.ExecutionContext

/** Collects helper methods for message processing */
abstract class AbstractMessageProcessor(
    ephemeral: SyncEphemeralState,
    crypto: SynchronizerCryptoClient,
    sequencerClient: SequencerClientSend,
)(implicit ec: ExecutionContext)
    extends NamedLogging
    with FlagCloseable
    with HasCloseContext {

  private def psid = sequencerClient.psid

  protected def terminateRequest(
      requestCounter: RequestCounter,
      requestTimestamp: CantonTimestamp,
      commitTime: CantonTimestamp,
      eventO: Option[SequencedEventUpdate],
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    for {
      _ <- ephemeral.requestJournal.terminate(
        requestCounter,
        requestTimestamp,
        commitTime,
      )
    } yield publishUpdate(eventO)

  /** Terminates a request whose views yield no event. If the request is fresh, it rejects the
    * in-flight submission sequenced at the request timestamp.
    *
    * @param freshOwnTimelyTxF
    *   The freshness of the request as returned by
    *   [[com.digitalasset.canton.participant.protocol.SubmissionTracker.register]]
    * @param trafficCost
    *   The traffic cost incurred by the sequencing of the request
    */
  protected def terminateRequestWithoutEvent(
      requestCounter: RequestCounter,
      requestTimestamp: CantonTimestamp,
      commitTime: CantonTimestamp,
      freshOwnTimelyTxF: FutureUnlessShutdown[Boolean],
      trafficCost: NonNegativeLong,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    for {
      freshOwnTimelyTx <- freshOwnTimelyTxF
      rejectionO <-
        if (!freshOwnTimelyTx || isCleanReplay(requestCounter)) FutureUnlessShutdown.pure(None)
        else
          ephemeral.inFlightSubmissionSynchronizerTracker.sequencedRejectionEvent(
            requestTimestamp,
            Update.CommandRejected.FinalReason(
              TransactionProcessor.SubmissionErrors.NoProcessableView
                .Error(requestTimestamp)
                .rpcStatus()
            ),
            trafficCost,
          )
      _ = rejectionO.foreach(rejection =>
        logger.info(s"Request $requestCounter yields no event: rejecting its submission $rejection")
      )
      _ <- terminateRequest(requestCounter, requestTimestamp, commitTime, rejectionO, publishUpdate)
    } yield ()

  /** A clean replay replays a request whose request counter is below the clean head in the request
    * journal. Since the replayed request is clean, its effects are not persisted.
    */
  protected def isCleanReplay(requestCounter: RequestCounter): Boolean =
    requestCounter < ephemeral.startingPoints.processing.nextRequestCounter

  private def unlessCleanReplay(requestCounter: RequestCounter)(
      f: => FutureUnlessShutdown[?]
  ): FutureUnlessShutdown[Unit] =
    if (isCleanReplay(requestCounter)) FutureUnlessShutdown.unit else f.void

  protected def signResponses(
      ips: SynchronizerSnapshotSyncCryptoApi,
      responses: ConfirmationResponses,
      now: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SignedProtocolMessage[ConfirmationResponses]] =
    SignedProtocolMessage.trySignAndCreate(
      responses,
      ips,
      Some(
        SigningTimestampOverrides(
          approximateTimestamp = now,
          validityPeriodEnd = Some(maxSequencingTime),
        )
      ),
      ips.psid.protocolVersion,
    )

  protected def maxSequencingTimeForConfirmationResponse(
      requestId: RequestId,
      currentSnapshotApproximation: SynchronizerSnapshotSyncCryptoApi,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[CantonTimestamp] =
    // TODO(#36493): Check if we should replace this with findDynamicSynchronizerParameters
    currentSnapshotApproximation.ipsSnapshot
      .findDynamicSynchronizerParametersOrDefault(crypto.protocolVersion)
      .map(synchronizerParameters =>
        requestId.unwrap.add(synchronizerParameters.confirmationResponseTimeout.unwrap)
      )

  // Assumes that we are not closing (i.e., that this is synchronized with shutdown somewhere higher up the call stack)
  protected def sendResponses(
      requestId: RequestId,
      messages: Seq[(ProtocolMessage, Recipients)],
      // Both the snapshot and signing timestamp should be the same as those used to sign the inner
      // `SignedProtocolMessage`. This helps prevent using two different session signing keys for the
      // inner and outer signatures, and avoids unexpected validation errors during sequencer verification
      // in `SubmissionRequestValidator.prevalidateEvent`.
      currentSnapshotApproximation: SynchronizerSnapshotSyncCryptoApi,
      // refers to the `clock.now` at the time of signing the responses
      approximateTimestampForSigning: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
      // use client.messageId. passed in here such that we can log it before sending
      messageId: Option[MessageId] = None,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = {
    implicit val metricsContext: MetricsContext = MetricsContext(
      "type" -> "send-confirmation-response"
    )
    if (messages.isEmpty) FutureUnlessShutdown.unit
    else {
      logger.trace(s"Request $requestId: ProtocolProcessor scheduling the sending of responses")
      def errorBody = s"Request $requestId: Failed to send responses"

      val sendResult = sequencerClient
        .sendAsync(
          Batch.of(psid.protocolVersion, messages*),
          currentSnapshotApproximation = Some(currentSnapshotApproximation),
          timestamps = SendRequestTimestamps(
            // We reuse the same `approximateTimestampForSigning` used to sign the inner response message, so that both
            // signatures are computed as of the same approximate time (and thus consistently pick
            // the same session signing key, if any).
            approximateTimestampForSigning = approximateTimestampForSigning,
            maxSequencingTime = maxSequencingTime,
          ),
          messageId = messageId.getOrElse(MessageId.randomMessageId()),
          callback = SendCallback.log(s"Response message for request [$requestId]", logger),
          amplify = true,
          // We want to use a shorter patience for the confirmation responses
          useConfirmationResponseAmplificationParameters = true,
        )

      /*
       Swallow Left errors to avoid stopping request processing, as sending response could fail for arbitrary reasons
       if the sequencer rejects them (e.g. max sequencing time has elapsed).

       Discard the inner future (actual send) and wait only on the outer future.
       As a result, we don't wait on the send of confirmation responses.
       */
      sendResult.value.value.map {
        case Left(err) =>
          logger.warn(s"$errorBody: ${err.show}")

        case Right(inner: EitherT[FutureUnlessShutdown, SendAsyncClientError, Unit]) =>
          FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
            inner.valueOr { err =>
              LoggerUtil
                .logAtLevel(SendAsyncClientError.logLevel(err), s"$errorBody: ${err.show}")
            },
            failureMessage = errorBody,
            level = Level.INFO,
          )
      }
    }
  }

  /** Immediately moves the request to Confirmed and register a timeout handler at the decision time
    * with the request tracker to cover the case that the mediator does not send a confirmation
    * result.
    */
  protected def prepareForMediatorResultOfBadRequest(
      requestCounter: RequestCounter,
      sequencerCounter: SequencerCounter,
      timestamp: CantonTimestamp,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    crypto.ips
      .awaitSnapshot(timestamp)
      .flatMap(snapshot => snapshot.findDynamicSynchronizerParameters())
      .flatMap { synchronizerParametersE =>
        val decisionTimeE = synchronizerParametersE.flatMap(_.decisionTimeFor(timestamp))
        val decisionTimeF = decisionTimeE.fold(
          err => FutureUnlessShutdown.failed(new IllegalStateException(err)),
          FutureUnlessShutdown.pure,
        )

        def onTimeout: FutureUnlessShutdown[Unit] = {
          logger.debug(
            s"Bad request $requestCounter: Timed out without a confirmation result message."
          )
          synchronizeWithClosing(functionFullName) {
            decisionTimeF.flatMap(
              terminateRequest(
                requestCounter,
                timestamp,
                _,
                None,
                publishUpdate,
              )
            )

          }
        }

        registerRequestWithTimeout(
          requestCounter,
          sequencerCounter,
          timestamp,
          decisionTimeF,
          onTimeout,
        )
      }

  private def registerRequestWithTimeout(
      requestCounter: RequestCounter,
      sequencerCounter: SequencerCounter,
      timestamp: CantonTimestamp,
      decisionTimeF: FutureUnlessShutdown[CantonTimestamp],
      onTimeout: => FutureUnlessShutdown[Unit],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    for {
      decisionTime <- decisionTimeF
      requestFutures <- ephemeral.requestTracker
        .addRequest(
          requestCounter,
          sequencerCounter,
          timestamp,
          timestamp,
          decisionTime,
          ActivenessSet.empty,
        )
        .valueOr(error =>
          ErrorUtil.internalError(new IllegalStateException(show"Request already exists: $error"))
        )
      _ <-
        unlessCleanReplay(requestCounter)(
          ephemeral.requestJournal.insert(requestCounter, timestamp)
        )
      _ <- requestFutures.activenessResult

      _ =
        if (!isCleanReplay(requestCounter)) {
          val timeoutF =
            requestFutures.timeoutResult.flatMap { timeoutResult =>
              if (timeoutResult.timedOut) onTimeout
              else FutureUnlessShutdown.unit
            }
          FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(timeoutF, "Handling timeout failed")
        }
    } yield ()

  /** Transition the request to Clean without doing anything */
  protected def invalidRequest(
      requestCounter: RequestCounter,
      sequencerCounter: SequencerCounter,
      timestamp: CantonTimestamp,
      eventO: Option[SequencedEventUpdate],
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    // Let the request immediately timeout (upon the next message) rather than explicitly adding an empty commit set
    // because we don't have a sequencer counter to associate the commit set with.
    timestamp.safeImmediateSuccessor match {
      case Left(err) =>
        ErrorUtil.invalidStateAsyncShutdown(
          s"Cannot determine the decision time of invalid request $requestCounter: $err"
        )
      case Right(decisionTime) =>
        registerRequestWithTimeout(
          requestCounter,
          sequencerCounter,
          timestamp,
          FutureUnlessShutdown.pure(decisionTime),
          terminateRequest(
            requestCounter,
            timestamp,
            decisionTime,
            eventO,
            publishUpdate,
          ),
        )
    }
}
