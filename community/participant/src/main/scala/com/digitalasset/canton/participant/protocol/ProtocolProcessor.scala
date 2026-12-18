// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol

import cats.data.{EitherT, Nested}
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.flatMap.*
import cats.syntax.foldable.*
import cats.syntax.traverse.*
import com.daml.metrics.api.MetricsContext
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.config.TestingConfigInternal
import com.digitalasset.canton.crypto.{
  DecryptionError,
  Signature,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.TransactionError
import com.digitalasset.canton.ledger.participant.state.SequencedEventUpdate
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FutureUnlessShutdown,
  PromiseUnlessShutdownFactory,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.participant.event.AcsChangeSupport
import com.digitalasset.canton.participant.protocol.EngineController.EngineAbortStatus
import com.digitalasset.canton.participant.protocol.Phase37Synchronizer.RequestOutcome
import com.digitalasset.canton.participant.protocol.ProcessingSteps.{
  CleanReplayData,
  DecryptedViewData,
  DecryptedViews,
  PendingRequestData,
  ReplayDataOr,
  Wrapped,
  WrapsProcessorError,
}
import com.digitalasset.canton.participant.protocol.conflictdetection.RequestTracker.TimeoutResult
import com.digitalasset.canton.participant.protocol.conflictdetection.{
  ActivenessSet,
  CommitSet,
  RequestTracker,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentValidation
import com.digitalasset.canton.participant.protocol.submission.*
import com.digitalasset.canton.participant.protocol.validation.RecipientsValidator
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend.TrafficRegistration
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.sequencing.client.*
import com.digitalasset.canton.sequencing.client.SequencerClientSend.SendRequestTimestamps
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.{AsyncResult, HandlerResult, UnthrottledAsync}
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.SynchronizerTrustCertificate.ParticipantTopologyFeatureFlag
import com.digitalasset.canton.topology.{
  ParticipantId,
  PhysicalSynchronizerId,
  SubmissionTopologyHelper,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.EitherTUtil.condUnitET
import com.digitalasset.canton.util.EitherUtil.RichEither
import com.digitalasset.canton.util.Thereafter.syntax.ThereafterOps
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{LfPartyId, RequestCounter, SequencerCounter, checked}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import org.slf4j.event.Level

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success}

/** The [[ProtocolProcessor]] orchestrates Phase 3, 4, and 7 of the synchronization protocol. For
  * this, it combines [[ProcessingSteps]] specific to a particular kind of request (transaction /
  * reassignment) with the common processing steps.
  *
  * @param steps
  *   The specific processing steps
  * @tparam SubmissionParam
  *   The bundled submission parameters
  * @tparam SubmissionResult
  *   The bundled submission results
  * @tparam RequestViewType
  *   The type of view trees used by the request
  * @tparam SubmissionError
  *   The type of errors that occur during submission processing
  */
abstract class ProtocolProcessor[
    SubmissionParam,
    SubmissionResult,
    RequestViewType <: ViewType,
    SubmissionError <: WrapsProcessorError,
](
    private[protocol] val steps: ProcessingSteps[
      SubmissionParam,
      SubmissionResult,
      RequestViewType,
      SubmissionError,
    ],
    inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
    ephemeral: SyncEphemeralState,
    crypto: SynchronizerCryptoClient,
    sequencerClient: SequencerClientSend,
    clock: Clock,
    override protected val loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
    promiseFactory: PromiseUnlessShutdownFactory,
)(implicit
    ec: ExecutionContext
) extends AbstractMessageProcessor(
      ephemeral,
      crypto,
      sequencerClient,
    )
    with RequestProcessor[RequestViewType, SequencedEventUpdate] {

  import ProtocolProcessor.*
  import com.digitalasset.canton.util.ShowUtil.*

  private val protocolVersion = sequencerClient.protocolVersion

  def testingConfig: TestingConfigInternal

  def participantId: ParticipantId

  private val recipientsValidator: RecipientsValidator[DecryptedViewData[steps.DecryptedView]] =
    new RecipientsValidator(_.view.unwrap, _.view.recipients, protocolVersion, loggerFactory)

  private[this] def withKind(message: String): String = s"${steps.requestKind}: $message"

  /** Stores a counter for the submissions. Incremented whenever we pick a mediator for a submission
    * so that we use mediators round-robin.
    *
    * Every processor picks the mediators independently, so it may be that the participant picks the
    * same mediator several times in a row, but for different kinds of requests.
    */
  private val submissionCounter: AtomicInteger = new AtomicInteger(0)

  /** Submits the request to the sequencer, using a recent topology snapshot and the current
    * persisted state as an approximation to the future state at the assigned request timestamp.
    *
    * @param submissionParam
    *   The bundled submission parameters
    * @param topologySnapshot
    *   A recent topology snapshot
    * @return
    *   The submission error or a future with the submission result. With submission tracking, the
    *   outer future completes after the submission is registered as in-flight, and the inner future
    *   after the submission has been sequenced or if it will never be sequenced. Without submission
    *   tracking, both futures complete after the submission has been sequenced or if it will not be
    *   sequenced.
    */
  def submit(submissionParam: SubmissionParam, topologySnapshot: TopologySnapshot)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SubmissionError, FutureUnlessShutdown[SubmissionResult]] = {
    logger.debug(withKind(s"Preparing request ${steps.submissionDescription(submissionParam)}"))

    val recentSnapshot = crypto.create(topologySnapshot)
    val explicitMediatorGroupIndex = steps.explicitMediatorGroup(submissionParam)

    logger.debug(
      s"Topology snapshot timestamp at submission: ${recentSnapshot.ipsSnapshot.timestamp}"
    )

    for {
      _ <- steps.validateSubmittersNotOnboarding(submissionParam, topologySnapshot, participantId)

      mediator <- chooseMediator(recentSnapshot.ipsSnapshot, explicitMediatorGroupIndex)
        .leftMap(steps.embedNoMediatorError)
      submissionData <- steps.createSubmission(
        submissionParam,
        mediator,
        ephemeral,
        recentSnapshot,
        sequencerClient.generateMaxSequencingTime,
      )
      (submission, pendingSubmission) =
        submissionData

      result <- {
        submission match {
          case untracked: steps.UntrackedSubmission =>
            submitWithoutTracking(
              submissionParam,
              untracked,
              pendingSubmission,
              Some(recentSnapshot),
              untracked.approximateTimestampForSigning,
              untracked.maxSequencingTime,
            ).tapLeft {
              // A TEA rejection is a client error, not a participant problem, so only log it as info.
              case submissionError @ TrafficEnforcementRejection(_) =>
                logger.info(s"Failed to submit submission due to $submissionError")
              case submissionError =>
                logger.warn(s"Failed to submit submission due to $submissionError")
            }
          case tracked: steps.TrackedSubmission =>
            submitWithTracking(
              submissionParam,
              tracked,
              pendingSubmission,
              Some(recentSnapshot),
              tracked.approximateTimestampForSigning,
              tracked.maxSequencingTime,
            )
        }
      }
    } yield result
  }

  private def chooseMediator(
      recentSnapshot: TopologySnapshot,
      explicitMediatorGroupIndex: Option[MediatorGroupIndex],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, NoMediatorError, MediatorGroupRecipient] = {
    val fut = for {
      allMediatorGroups <- recentSnapshot.mediatorGroups()
      allActiveMediatorGroups = allMediatorGroups.filter(_.isActive)
    } yield {
      val mediatorCount = allActiveMediatorGroups.size
      if (mediatorCount === 0) {
        Left(NoMediatorError(recentSnapshot.timestamp))
      } else {
        explicitMediatorGroupIndex
          .map { index =>
            allActiveMediatorGroups
              .find(_.index === index)
              .map(group => MediatorGroupRecipient(group.index))
              .toRight(NoMediatorError(recentSnapshot.timestamp))
          }
          .getOrElse {
            // Pick the next by incrementing the counter and selecting the mediator modulo the number of all mediators.
            // When the number of mediators changes, this strategy may result in the same mediator being picked twice in a row.
            // This is acceptable as mediator changes are rare.
            //
            // This selection strategy assumes that the `mediators` method in the `MediatorSynchronizerStateClient`
            // returns the mediators in a consistent order. This assumption holds mostly because the cache
            // usually returns the fixed `Seq` in the cache.
            val newSubmissionCounter = submissionCounter.incrementAndGet()
            val chosenIndex = {
              val mod = newSubmissionCounter % mediatorCount
              // The submissionCounter overflows after Int.MAX_VALUE submissions
              // and then the modulo is negative. We must ensure that it's positive!
              if (mod < 0) mod + mediatorCount else mod
            }
            val chosen = checked(allActiveMediatorGroups(chosenIndex)).index
            if (mediatorCount > 1)
              logger.debug(s"Chose the mediator group $chosen")
            Right(MediatorGroupRecipient(chosen))
          }
      }
    }
    EitherT(fut)
  }

  /** Submits the batch without registering as in-flight and reports send errors as [[scala.Left$]]
    */
  private def submitWithoutTracking(
      submissionParam: SubmissionParam,
      untracked: steps.UntrackedSubmission,
      pendingSubmission: steps.PendingSubmissionData,
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      approximateTimestampForSigning: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SubmissionError, FutureUnlessShutdown[SubmissionResult]] = {
    val result = for {
      sendResult <- submitInternal(
        submissionParam,
        untracked.pendingSubmissionId,
        MessageId.randomMessageId(),
        untracked.batch,
        currentSnapshotApproximation,
        approximateTimestampForSigning,
        maxSequencingTime,
        untracked.embedSubmissionError,
        pendingSubmission,
      )
      result <- EitherT.fromEither[FutureUnlessShutdown](sendResult match {
        case SendResult.Success(deliver) =>
          Right(steps.createSubmissionResult(deliver, pendingSubmission))
        case SendResult.Error(error) =>
          Left(untracked.embedSubmissionError(SequencerDeliverError(error)))
        case SendResult.Timeout(_sequencerTime) =>
          Left(untracked.embedSubmissionError(SequencerTimeoutError))
      })
    } yield result
    result.bimap(untracked.toSubmissionError, FutureUnlessShutdown.pure)
  }

  /** Register the submission at the [[submission.InFlightSubmissionTracker]] as in-flight,
    * deduplicate it, and submit it. Errors after the registration are reported asynchronously only
    * and return a [[scala.Right$]]. This ensures that every submission generates at most one
    * rejection reason, namely through the timely rejection mechanism. In-flight tracking may
    * concurrently remove the submission at any time and publish the timely rejection event instead
    * of the actual error.
    */
  private def submitWithTracking(
      submissionParam: SubmissionParam,
      tracked: steps.TrackedSubmission,
      pendingSubmission: steps.PendingSubmissionData,
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      approximateTimestampForSigning: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SubmissionError, FutureUnlessShutdown[SubmissionResult]] = {
    val messageUuid = UUID.randomUUID()
    val inFlightSubmission = InFlightSubmission(
      changeIdHash = tracked.changeIdHash,
      submissionId = tracked.submissionId,
      submissionSynchronizerId = sequencerClient.psid.logical,
      messageUuid = messageUuid,
      rootHashO = None,
      sequencingInfo = UnsequencedSubmission(
        maxSequencingTime,
        tracked.submissionTimeoutTrackingData,
      ),
      submissionTraceContext = traceContext,
    )
    val messageId = inFlightSubmission.messageId
    logger.debug(s"Registering the submission as in-flight")

    val registeredF = EitherT(
      (tracked match {
        case withDeduplication: steps.TrackedSubmissionWithDeduplication =>
          inFlightSubmissionSynchronizerTracker
            .register(inFlightSubmission, withDeduplication.specifiedDeduplicationPeriod)
            .map {
              case Left(failed) =>
                EitherT.leftT[FutureUnlessShutdown, steps.PreparedBatch](
                  withDeduplication.commandDeduplicationFailure(failed)
                )
              case Right(actualDeduplicationOffset) =>
                withDeduplication.prepareBatch(
                  actualDeduplicationOffset,
                  approximateTimestampForSigning,
                  maxSequencingTime,
                  ephemeral.sessionKeyStore,
                )
            }
        case withoutDeduplication: steps.TrackedSubmissionWithoutDeduplication =>
          inFlightSubmissionSynchronizerTracker
            .registerWithoutDeduplication(inFlightSubmission)
            .map(_ =>
              withoutDeduplication.prepareBatch(
                approximateTimestampForSigning,
                maxSequencingTime,
                ephemeral.sessionKeyStore,
              )
            )
      })
        .leftMap(tracked.embedInFlightSubmissionTrackerError)
        .value
        .transformOnShutdown {
          // If we abort due to a shutdown, we don't know whether the submission was registered.
          // The ConnectedSynchronizer should guard this method call with a performUnlessClosing,
          // so we should see a shutdown here only if the ConnectedSynchronizer close timeout was exceeded.
          // Therefore, WARN makes sense as a logging level.
          logger.warn(s"Shutdown while registering the submission as in-flight.")
          Left(tracked.shutdownDuringInFlightRegistration)
        }
    )

    def observeSubmissionError(
        newTrackingData: SubmissionTrackingData
    ): FutureUnlessShutdown[SubmissionResult] =
      inFlightSubmissionSynchronizerTracker
        .observeSubmissionError(
          tracked.changeIdHash,
          inFlightSubmission.messageId,
          newTrackingData,
          maxSequencingTime,
        )
        .map(_ => tracked.onDefinitiveFailure(Some(newTrackingData)))

    // After in-flight registration, Make sure that all errors get a chance to update the tracking data and
    // instead return a `SubmissionResult` so that the submission will be acknowledged over the ledger API.
    def unlessError[A](
        eitherT: EitherT[FutureUnlessShutdown, SubmissionTrackingData, A],
        mayHaveBeenSent: Boolean,
    )(
        continuation: A => FutureUnlessShutdown[SubmissionResult]
    ): FutureUnlessShutdown[SubmissionResult] =
      eitherT.value.transformWith {
        case Success(UnlessShutdown.Outcome(Right(a))) => continuation(a)
        case Success(UnlessShutdown.Outcome(Left(newTrackingData))) =>
          // The sequencer client's `sendAsync` method returns a `Left`, the participant knows
          // that the submission request has not reached the sequencer. So even if `mayHaveBeenSent`
          // is true, we know that the request has not made it and we can therefore call `observeSubmissionError`.
          observeSubmissionError(newTrackingData)
        case Success(UnlessShutdown.AbortedDueToShutdown) =>
          logger.debug(s"Failed to process submission due to shutdown")
          if (mayHaveBeenSent) {
            FutureUnlessShutdown.pure(tracked.onPotentialFailure(maxSequencingTime))
          } else {
            val trackingData =
              tracked.definiteFailureTrackingData(UnlessShutdown.AbortedDueToShutdown)
            observeSubmissionError(trackingData)
          }
        case Failure(exception) =>
          logger.error(s"Failed to submit submission", exception)
          if (mayHaveBeenSent) {
            // We merely log an error and rely on the maxSequencingTimeout to produce a rejection event eventually.
            // It is not clear whether we managed to send the submission.
            FutureUnlessShutdown.pure(tracked.onPotentialFailure(maxSequencingTime))
          } else {
            val trackingData =
              tracked.definiteFailureTrackingData(UnlessShutdown.Outcome(exception))
            observeSubmissionError(trackingData)
          }
      }

    def afterRegistration(
        preparedBatchF: EitherT[FutureUnlessShutdown, SubmissionTrackingData, steps.PreparedBatch]
    ): FutureUnlessShutdown[SubmissionResult] = {
      def sendBatch(
          preparedBatch: steps.PreparedBatch
      ): FutureUnlessShutdown[SubmissionResult] = {
        val submittedEF = submitInternal(
          submissionParam,
          preparedBatch.pendingSubmissionId,
          messageId,
          preparedBatch.batch,
          currentSnapshotApproximation,
          approximateTimestampForSigning,
          maxSequencingTime,
          identity[SubmissionSendFailure],
          pendingSubmission,
        ).leftMap { submissionError =>
          val logLevel = submissionError match {
            // A TEA rejection is a client error, not a participant problem.
            case _: TrafficEnforcementRejected => Level.INFO
            case SequencerRequestError(sendError) => SendAsyncClientError.logLevel(sendError)
          }
          LoggerUtil.logAtLevel(
            logLevel,
            s"Failed to submit ${steps.requestKind.toLowerCase} due to $submissionError",
          )
          preparedBatch.submissionErrorTrackingData(submissionError)
        }

        // As the `SendTracker` does not persist its state,
        // we would observe the sequencing here only if the participant has not crashed.
        // We therefore delegate observing the sequencing to the MessageDispatcher,
        // which can rely on the SequencedEventStore for persistence.
        unlessError(submittedEF, mayHaveBeenSent = true) { sendResult =>
          val submissionResult = sendResult match {
            case SendResult.Success(deliver) =>
              steps.createSubmissionResult(deliver, pendingSubmission)
            case _: SendResult.NotSequenced =>
              tracked.onDefinitiveFailure(None)
          }
          FutureUnlessShutdown.pure(submissionResult)
        }
      }

      val batchF = for {
        batch <- preparedBatchF
        _ <- EitherT
          .right[SubmissionTrackingData](
            inFlightSubmissionSynchronizerTracker.updateRegistration(
              inFlightSubmission,
              batch.rootHash,
            )
          )
      } yield batch
      unlessError(batchF, mayHaveBeenSent = false)(sendBatch)
    }

    registeredF.map(afterRegistration)
  }

  protected def metricsContextForSubmissionParam(submissionParam: SubmissionParam): MetricsContext

  /** We release the returned registration when the send definitely wasn't sequenced. */
  protected def registerTrafficCost(
      submissionParam: SubmissionParam,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Option[TrafficRegistration]]

  protected def releaseTrafficRegistration(registration: TrafficRegistration)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit]

  /** Submit the batch to the sequencer. Also registers `submissionParam` as pending submission.
    */
  private def submitInternal[E](
      submissionParam: SubmissionParam,
      submissionId: steps.PendingSubmissionId,
      messageId: MessageId,
      batch: Batch[DefaultOpenEnvelope],
      currentSnapshotApproximation: Option[SynchronizerSnapshotSyncCryptoApi],
      approximateTimestampForSigning: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
      embedSubmissionError: SubmissionSendFailure => E,
      pendingSubmission: steps.PendingSubmissionData,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, E, SendResult] = {
    implicit val metricsContext: MetricsContext = metricsContextForSubmissionParam(submissionParam)

    def removePendingSubmission(): Unit =
      steps
        .removePendingSubmission(steps.pendingSubmissions(ephemeral), submissionId)
        .discard[Option[steps.PendingSubmissionData]]

    def removePendingOnFailure[A](
        step: EitherT[FutureUnlessShutdown, SubmissionSendFailure, A]
    ): EitherT[FutureUnlessShutdown, SubmissionSendFailure, A] =
      step.thereafter {
        case Success(UnlessShutdown.Outcome(Right(_))) => ()
        case _ => removePendingSubmission()
      }

    def prepareSend(): EitherT[
      FutureUnlessShutdown,
      SubmissionSendFailure,
      SequencerClientSend.PreparedSubmission,
    ] =
      sequencerClient
        .prepareSend(
          batch,
          currentSnapshotApproximation = currentSnapshotApproximation,
          timestamps = SendRequestTimestamps(
            approximateTimestampForSigning = approximateTimestampForSigning,
            maxSequencingTime = maxSequencingTime,
          ),
          messageId = messageId,
          aggregationRule = None,
        )
        .leftMap[SubmissionSendFailure](SequencerRequestError(_))

    def registerTraffic(
        prepared: SequencerClientSend.PreparedSubmission
    ): EitherT[FutureUnlessShutdown, SubmissionSendFailure, Option[TrafficRegistration]] =
      prepared.trafficCost.flatTraverse(cost =>
        registerTrafficCost(submissionParam, cost, maxSequencingTime)
          .leftMap[SubmissionSendFailure](TrafficEnforcementRejected(_))
      )

    def sendAndWait(
        prepared: SequencerClientSend.PreparedSubmission
    ): EitherT[FutureUnlessShutdown, SendAsyncClientError, SendResult] = {
      // use the send callback and a promise to capture the eventual sequenced event read by the submitter
      // We use a promise produced by the passed-in promise factory instead of `SendCallback.future` so that
      // we stop waiting for the result as soon as the promise factory (typically the connected synchronizer) is closed.
      // This way, we can safely wrap the submission in a `performUnlessClosing*F` call without getting into
      // tricky shutdown order dependencies.
      val sendResultP = promiseFactory.mkPromise[SendResult](
        "sequenced-event-send-result",
        futureSupervisor,
      )
      for {
        _ <- prepared
          .sendAsync(
            callback = res => sendResultP.trySuccess(res).discard,
            amplify = true,
            useConfirmationResponseAmplificationParameters = false,
          )
          .value
          .flatMap(identity)

        // Ensure that we will observe a timeout if there is no other activity
        maxSequencingTimeTick = ephemeral.timeTracker.requestTick(maxSequencingTime)

        sendResult <- EitherT.right[SendAsyncClientError](
          FutureUnlessShutdown(sendResultP.future.map { result =>
            maxSequencingTimeTick.cancel()
            result match {
              case UnlessShutdown.AbortedDueToShutdown =>
                logger.debug(s"Submission $submissionId aborted due to shutdown")
              case outcome @ UnlessShutdown.Outcome(_) =>
                SendResult.log("Submission", logger)(outcome)
            }
            result
          })
        )
      } yield sendResult
    }

    def sendAndCleanUp(
        prepared: SequencerClientSend.PreparedSubmission,
        registration: Option[TrafficRegistration],
    ): EitherT[FutureUnlessShutdown, SubmissionSendFailure, SendResult] =
      EitherT(sendAndWait(prepared).value.flatTap { sent =>
        sendOutcome(sent, prepared.mayHaveSentMultipleCopies) match {
          case SendOutcome.Delivered(deliver) =>
            // We only need to schedule a removal if the submission data actually contains something
            if (pendingSubmission.isEmpty) FutureUnlessShutdown.unit
            else
              schedulePendingSubmissionRemoval(deliver.timestamp, submissionId).map(
                decisionTimeTick =>
                  steps.setDecisionTimeTickRequest(pendingSubmission, decisionTimeTick)
              )
          case SendOutcome.NotDelivered =>
            removePendingSubmission()
            registration.traverse_(releaseTrafficRegistration)
          case SendOutcome.RejectedWithCost =>
            FutureUnlessShutdown.pure(removePendingSubmission())
          case SendOutcome.Unknown =>
            if (registration.isDefined)
              logger.info(
                s"Keeping the traffic registration of submission $submissionId because a copy of the request may still be delivered"
              )
            FutureUnlessShutdown.pure(removePendingSubmission())
        }
      }).leftMap[SubmissionSendFailure](SequencerRequestError(_))

    logger.info(
      s"Phase 1 completed: Submitting ${batch.envelopes.length} envelopes for ${steps.requestKind} request, ${steps
          .submissionDescription(submissionParam)}"
    )

    val prepareAndSend = for {
      prepared <- prepareSend()
      registration <- registerTraffic(prepared)
      sendResult <- sendAndCleanUp(prepared, registration)
    } yield sendResult

    removePendingOnFailure(prepareAndSend).leftMap(embedSubmissionError)
  }

  /** Schedules removal of the pending submission once the request tracker has advanced to the
    * decision time. This happens if the request times out (w.r.t. the submission timestamp) or the
    * sequencer never delivers a request.
    */
  private def schedulePendingSubmissionRemoval(
      submissionTimestamp: CantonTimestamp,
      submissionId: steps.PendingSubmissionId,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SynchronizerTimeTracker.TickRequest] =
    for {
      synchronizerParameters <- crypto.ips
        .awaitSnapshot(submissionTimestamp)
        .flatMap(snapshot => snapshot.findDynamicSynchronizerParameters())
        .flatMap(_.toFutureUS(new RuntimeException(_)))
      decisionTime <- synchronizerParameters.decisionTimeForF(submissionTimestamp)
    } yield {
      // This submission has been observed as sequenced, so the request processing part
      // should scheduled a tick at the decision time. Yet, this is not foolproof, as request processing
      // might consider the request as malformed, say because the submitting participant has rolled its
      // public encryption keys between submission and sequencing and therefore cannot decrypt the view
      // payload and find out that it is the submitting node. Therefore, we separately schedule a tick here.
      val decisionTimeTick = ephemeral.timeTracker.requestTick(decisionTime)
      val removeF = for {
        _ <- ephemeral.requestTracker
          .awaitTimestampUS(decisionTime)
          .getOrElse(FutureUnlessShutdown.unit)
      } yield {
        steps.removePendingSubmission(steps.pendingSubmissions(ephemeral), submissionId).foreach {
          submissionData =>
            logger.debug(s"Removing sent submission $submissionId without a result.")
            steps.postProcessResult(
              Verdict.ParticipantReject.create(
                NonEmpty(
                  List,
                  (
                    Set.empty[LfPartyId],
                    participantId,
                    LocalRejectError.TimeRejects.LocalTimeout
                      .Reject()
                      .toLocalReject(protocolVersion),
                  ),
                ),
                protocolVersion,
              ),
              submissionData,
            )
        }
      }

      FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
        removeF,
        s"Failed to remove the pending submission $submissionId",
      )
      decisionTimeTick
    }

  private def handlerResultForRequest(
      ts: CantonTimestamp,
      result: EitherT[
        FutureUnlessShutdown,
        steps.RequestError,
        EitherT[FutureUnlessShutdown, steps.RequestError, Unit],
      ],
  )(implicit traceContext: TraceContext): HandlerResult =
    // We transform the lefts into exceptions to abort the application handler and prevent further execution
    logRequestWarnings(ts, result)
      .map(innerAsync =>
        AsyncResult(
          innerAsync.valueOr(err =>
            ErrorUtil.invalidState(s"Asynchronous failure in application handler: $err")
          )
        )
      )
      .valueOr(err => ErrorUtil.invalidState(s"Synchronous failure in application handler: $err"))

  private[this] def logRequestWarnings(
      resultTimestamp: CantonTimestamp,
      result: EitherT[
        FutureUnlessShutdown,
        steps.RequestError,
        EitherT[FutureUnlessShutdown, steps.RequestError, Unit],
      ],
  )(implicit traceContext: TraceContext): EitherT[
    FutureUnlessShutdown,
    steps.RequestError,
    EitherT[FutureUnlessShutdown, steps.RequestError, Unit],
  ] = {

    def doLog[T](
        result: EitherT[FutureUnlessShutdown, steps.RequestError, T]
    ): EitherT[FutureUnlessShutdown, steps.RequestError, T] =
      EitherTUtil.logOnErrorU(
        result,
        s"${steps.requestKind} ${RequestId(resultTimestamp)}: Failed to process request",
      )

    doLog(result.map(doLog))
  }

  // methods to measure validation performance
  // phase 3 starts
  protected def phase3validationStarts(rootHash: RootHash): Unit = ()
  // phase 3 completed, 4 starts
  protected def phase3validationCompleted(rootHash: RootHash): Unit = ()
  // phase 4 completed
  protected def phase4responseCompleted(rootHash: RootHash): Unit = ()
  // phase 7 starts
  protected def phase7startsWithVerdict(rootHash: RootHash): Unit = ()

  override def processRequest(
      ts: CantonTimestamp,
      rc: RequestCounter,
      sc: SequencerCounter,
      batch: steps.RequestBatch,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      trafficCost: NonNegativeLong,
  )(implicit traceContext: TraceContext): HandlerResult = {
    val RequestAndRootHashMessage(_viewMessages, _rootHashMessage, _mediatorId, _isReceipt) = batch
    val requestId = RequestId(ts)

    if (precedesCleanReplay(requestId)) {
      // The `MessageDispatcher` should not call this method for requests before the clean replay starting point
      ErrorUtil.internalErrorAsyncShutdown(
        new IllegalArgumentException(
          s"Request with timestamp $ts precedes the clean replay starting point"
        )
      )
    } else {
      logger.info(
        show"Phase 3: Validating ${steps.requestKind.unquoted} request=${requestId.unwrap} with ${batch.requestEnvelopes.length} envelope(s)"
      )

      val rootHash = batch.rootHashMessage.rootHash
      phase3validationStarts(rootHash)
      val freshOwnTimelyTxF = ephemeral.submissionTracker.register(rootHash, requestId)

      val processedET = synchronizeWithClosing(
        s"ProtocolProcess.processRequest(rc=$rc, sc=$sc, traceId=${traceContext.traceId})"
      ) {
        // registering the request has to be done synchronously
        val registeredET =
          EitherT.rightT[FutureUnlessShutdown, ProtocolProcessor.this.steps.RequestError](
            ephemeral.phase37Synchronizer.registerRequest(steps.requestType)(RequestId(ts))
          )
        registeredET.map { requestDataHandle =>
          processRequestInternal(
            ts,
            rc,
            sc,
            batch,
            requestDataHandle,
            freshOwnTimelyTxF,
            publishUpdate,
            trafficCost,
          )
            // If the result is not a success, we still need to complete the request data in some way
            .thereafter {
              case Failure(exception) => requestDataHandle.failed(exception)
              case Success(UnlessShutdown.Outcome(Left(_))) => requestDataHandle.complete(None)
              case Success(UnlessShutdown.AbortedDueToShutdown) => requestDataHandle.shutdown()
              case _ =>
            }
        }
      }
      handlerResultForRequest(ts, processedET)
    }
  }

  @VisibleForTesting
  private[protocol] def processRequestInternal(
      ts: CantonTimestamp,
      rc: RequestCounter,
      sc: SequencerCounter,
      batch: steps.RequestBatch,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      freshOwnTimelyTxF: FutureUnlessShutdown[Boolean],
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      trafficCost: NonNegativeLong,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.RequestError, Unit] = {
    val RequestAndRootHashMessage(_viewMessages, rootHashMessage, mediator, isReceipt) = batch
    val requestId = RequestId(ts)
    val rootHash = rootHashMessage.rootHash

    def observeSequencedRootHash(amSubmitter: Boolean): FutureUnlessShutdown[Unit] =
      if (amSubmitter && !isReceipt) {
        // We are the submitting participant and yet the request does not have a message ID.
        // This looks like a preplay attack, and we mark the request as sequenced in the in-flight
        // submission tracker to avoid the situation that our original submission never gets sequenced
        // and gets picked up by a timely rejection, which would emit a duplicate command completion.
        inFlightSubmissionSynchronizerTracker.observeSequencedRootHash(rootHash, ts)
      } else FutureUnlessShutdown.unit

    synchronizeWithClosing(show"$functionFullName(rc=$rc, sc=$sc, traceId=$traceContext)") {
      preliminaryChecksET(
        ts,
        rc,
        sc,
        batch,
        requestDataHandle,
        freshOwnTimelyTxF,
        trafficCost,
        publishUpdate,
      )
        .leftMap { err =>
          ephemeral.submissionTracker.cancelRegistration(rootHash, requestId)
          err
        }
        .flatMap {
          case None =>
            EitherT.rightT[FutureUnlessShutdown, steps.RequestError](())

          case Some((snapshot, uncheckedDecryptedViews, synchronizerParameters)) =>
            for {
              result <- validateAndReconstructViews(
                rc,
                ts,
                rootHashMessage,
                uncheckedDecryptedViews,
                snapshot,
              )

              (
                fullViewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects,
                submitterMetadataO,
                malformedPayloads,
                submissionTopologySnapshotO,
              ) = result
              submissionDataForTrackerO = submitterMetadataO.flatMap(_.submissionTrackerData)
              _ <- NonEmpty.from(
                fullViewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects
              ) match {
                case None =>
                  /*
                    If fullViewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects is empty, it does not necessarily mean that we have a
                    malicious submitter (e.g., if there is concurrent topology change). Hence, if we have a submission data,
                    then we will aim to generate a command completion.
                   */
                  submissionDataForTrackerO match {
                    // TODO(i17075): study scenarios exploitable by honest-but-curious sequencers
                    case Some(submissionDataForTracker) =>
                      ephemeral.submissionTracker.provideSubmissionData(
                        rootHash,
                        requestId,
                        submissionDataForTracker,
                      )

                      val error =
                        TransactionProcessor.SubmissionErrors.NoViewWithValidRecipients.Error(ts)

                      for {
                        _ <- EitherT
                          .right(
                            observeSequencedRootHash(
                              submissionDataForTracker.submittingParticipant === participantId
                            )
                          )
                        _ <- stopRequestProcessing(
                          ts,
                          rc,
                          sc,
                          requestDataHandle,
                          submitterMetadataO,
                          rootHash,
                          freshOwnTimelyTxF,
                          error,
                          publishUpdate,
                          trafficCost,
                        )
                      } yield ()

                    case None =>
                      // We were not able to find submitter metadata within the decrypted views with correct root hash.
                      // Either there is no such view, or none of them are root views.
                      // We generate a command completion only for our own receipt, from its in-flight submission.
                      for {
                        _ <- EitherT.right[steps.RequestError](
                          provideSubmissionDataIfReceipt(rootHash, requestId, isReceipt)
                        )
                        _ <- trackAndSendResponsesMalformed(
                          rc,
                          sc,
                          ts,
                          rootHash,
                          requestDataHandle,
                          mediator,
                          malformedPayloads,
                          freshOwnTimelyTxF,
                          trafficCost,
                          publishUpdate,
                        )
                      } yield ()
                  }

                case Some(goodViewsWithSignatures) =>
                  // All views with the same correct root hash declare the same mediator, so it's enough to look at the head
                  val (firstView, _, _) = goodViewsWithSignatures.head1

                  val observeFUS = submissionDataForTrackerO match {
                    case Some(submissionDataForTracker) =>
                      ephemeral.submissionTracker.provideSubmissionData(
                        rootHash,
                        requestId,
                        submissionDataForTracker,
                      )

                      observeSequencedRootHash(
                        submissionDataForTracker.submittingParticipant === participantId
                      )
                    case None =>
                      // There are no root views
                      ephemeral.submissionTracker.cancelRegistration(
                        rootHash,
                        requestId,
                      )

                      FutureUnlessShutdown.unit
                  }

                  val declaredMediator = firstView.unwrap.mediator
                  // Lazy so as to prevent this running concurrently with `observeF`
                  lazy val processF = if (declaredMediator === mediator) {

                    for {
                      isFreshOwnTimelyRequest <- EitherT.right(freshOwnTimelyTxF)

                      parsedRequest <- EitherT
                        .right(
                          steps.computeParsedRequest(
                            rc,
                            ts,
                            sc,
                            goodViewsWithSignatures,
                            submitterMetadataO,
                            isFreshOwnTimelyRequest,
                            malformedPayloads,
                            mediator,
                            snapshot,
                            synchronizerParameters,
                            trafficCost,
                          )
                        )

                      _ <- processRequestWithGoodViews(
                        parsedRequest,
                        requestDataHandle,
                        publishUpdate,
                        submissionTopologySnapshotO,
                      )
                    } yield ()
                  } else {
                    // When the mediator `mediatorId` receives the root hash message,
                    // it will either lack the full informee tree or find the wrong mediator ID in it.
                    // A local submitter still needs a rejection completion for in-flight cleanup.
                    // Other participants can wait for the mediator result and do not emit one.
                    logger.error(
                      s"Mediator $declaredMediator declared in views is not the recipient $mediator of the root hash message"
                    )
                    val amSubmitter = submitterMetadataO.exists(
                      _.submissionTrackerData.exists(_.submittingParticipant === participantId)
                    )
                    if (amSubmitter) {
                      // Emit a submitter rejection completion to ensure in-flight cleanup
                      stopRequestProcessing(
                        ts,
                        rc,
                        sc,
                        requestDataHandle,
                        submitterMetadataO,
                        rootHash,
                        freshOwnTimelyTxF,
                        TransactionProcessor.SubmissionErrors.NoViewWithValidRecipients.Error(ts),
                        publishUpdate,
                        trafficCost,
                      )
                    } else {
                      EitherT
                        .right[steps.RequestError](
                          prepareForMediatorResultOfBadRequest(rc, sc, ts, publishUpdate)
                        )
                        .thereafter(_ => requestDataHandle.complete(None))
                    }
                  }

                  for {
                    _ <- EitherT.right(observeFUS)
                    _ <- processF
                  } yield ()
              }
            } yield ()
        }

    }
  }

  /** Performs preliminary checks for the request, such as decrypting the views, checking the root
    * hash, and fetching synchronizer parameters. In case multi-synchronizer is not enabled for a
    * reassignment request, we consider the request as malformed.
    */
  private def preliminaryChecksET(
      ts: CantonTimestamp,
      rc: RequestCounter,
      sc: SequencerCounter,
      batch: steps.RequestBatch,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      freshOwnTimelyTxF: FutureUnlessShutdown[Boolean],
      trafficCost: NonNegativeLong,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    steps.RequestError,
    Option[
      (
          SynchronizerSnapshotSyncCryptoApi,
          DecryptedViews[steps.DecryptedView],
          DynamicSynchronizerParametersWithValidity,
      )
    ],
  ] = {
    val RequestAndRootHashMessage(viewMessages, rootHashMessage, mediator, isReceipt) = batch
    val rootHash = rootHashMessage.rootHash

    def isMultiSynchronizerEnabled(
        snapshot: SynchronizerSnapshotSyncCryptoApi
    ): EitherT[FutureUnlessShutdown, steps.RequestError, Boolean] =
      EitherT.right[steps.RequestError](
        snapshot.ipsSnapshot
          .participantsWithSupportedFeature(
            Set(participantId),
            ParticipantTopologyFeatureFlag.EnableMultiSynchronizer,
          )
          .map(_.headOption.nonEmpty)
      )

    def fetchSynchronizerParameters(
        snapshot: SynchronizerSnapshotSyncCryptoApi
    ): EitherT[
      FutureUnlessShutdown,
      steps.RequestError,
      DynamicSynchronizerParametersWithValidity,
    ] =
      EitherT(
        snapshot.ipsSnapshot
          .findDynamicSynchronizerParameters()
          .map(
            _.leftMap(_ =>
              steps.embedRequestError(
                UnableToGetDynamicSynchronizerParameters(
                  snapshot.psid,
                  snapshot.ipsSnapshot.timestamp,
                )
              )
            )
          )
      )

    def checkDeclaredDecompressedSizes(
        synchronizerParameters: DynamicSynchronizerParametersWithValidity
    ): Unit =
      if (protocolVersion >= ProtocolVersion.declaredViewDecompressedSize) {
        synchronizerParameters.parameters.maxRequestSize
          .checkSum(viewMessages.map(_.protocolMessage.declaredDecompressedSize))
          .left
          .foreach(error =>
            SyncServiceAlarm
              .Warn(s"Request $rc (timestamp: $ts): The view messages declare $error.")
              .report()
          )
      }

    val multiSynchronizerFlagRequired = rootHashMessage.viewType.isReassignment &&
      ReassignmentValidation.isMultiSynchronizerFlagRequired(sequencerClient.psid)

    for {
      snapshot <- EitherT.right(crypto.awaitSnapshotUSSupervised(s"await crypto snapshot $ts")(ts))
      multiSynchronizerEnabled <-
        if (multiSynchronizerFlagRequired) isMultiSynchronizerEnabled(snapshot)
        else EitherT.rightT[FutureUnlessShutdown, steps.RequestError](true)
      result <-
        if (multiSynchronizerFlagRequired && !multiSynchronizerEnabled) {
          // Whether an alarm is raised depends on each participant's feature flag setting.
          // Participants with the flag enabled will still reject the request, but without triggering an alarm.
          SyncServiceAlarm
            .Warn(
              s"(sequencer counter: $sc, timestamp: $ts): Received ${steps.requestKind} " +
                s"but multi-synchronizer feature flag is not set. Ignoring the request."
            )
            .report()
          for {
            _ <- EitherT.right[steps.RequestError](
              provideSubmissionDataIfReceipt(rootHash, RequestId(ts), isReceipt)
            )
            _ <- trackAndSendResponsesMalformed(
              rc,
              sc,
              ts,
              rootHash,
              requestDataHandle,
              mediator,
              Nil,
              freshOwnTimelyTxF,
              trafficCost,
              publishUpdate,
            )
          } yield None
        } else {
          for {
            synchronizerParameters <- fetchSynchronizerParameters(snapshot)
            _ = checkDeclaredDecompressedSizes(synchronizerParameters)
            uncheckedDecryptedViews <- steps.decryptViews(
              viewMessages,
              snapshot,
              crypto.ips.getSynchronizerLimits,
              ephemeral.sessionKeyStore.convertStore,
            )
          } yield Option((snapshot, uncheckedDecryptedViews, synchronizerParameters))
        }
    } yield result
  }

  private def validateAndReconstructViews(
      rc: RequestCounter,
      ts: CantonTimestamp,
      rootHashMessage: RootHashMessage[SerializedRootHashMessagePayload],
      uncheckedDecryptedViews: DecryptedViews[steps.DecryptedView],
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  )(implicit traceContext: TraceContext): EitherT[
    FutureUnlessShutdown,
    steps.RequestError,
    (
        Seq[
          (WithRecipients[steps.FullView], Option[Signature], steps.FullViewAbsoluteLedgerEffects)
        ],
        Option[steps.ViewSubmitterMetadata],
        Seq[MalformedPayload],
        Option[TopologySnapshot],
    ),
  ] = {
    val correctRootHash = rootHashMessage.rootHash

    val DecryptedViews(decryptedViewsWithSignatures, rawDecryptionErrors) =
      uncheckedDecryptedViews

    // TODO(#38134): Replace with alarm and check if failure is due to concurrent topology changes
    rawDecryptionErrors.foreach { decryptionError =>
      logger.warn(s"Request $rc: Decryption error: $decryptionError")
    }

    // Hide internal decryption details to prevent leaking sensitive information to callers
    val decryptionErrors = rawDecryptionErrors.map {
      case EncryptedViewMessageError.SymmetricDecryptError(DecryptionError.FailedToDecrypt(_)) =>
        ViewMessageError(
          EncryptedViewMessageError.SymmetricDecryptError(
            DecryptionError.FailedToDecrypt("Symmetric decryption failed")
          )
        )
      case EncryptedViewMessageError.SyncCryptoDecryptError(
            DecryptionError.FailedToDecrypt(_)
          ) =>
        ViewMessageError(
          EncryptedViewMessageError.SyncCryptoDecryptError(
            DecryptionError.FailedToDecrypt("Asymmetric decryption failed")
          )
        )
      case other =>
        ViewMessageError(other)
    }

    val (viewsWithCorrectRootHash, viewsWithWrongRootHash) =
      decryptedViewsWithSignatures.partition(decryptedView =>
        decryptedView.view.unwrap.rootHash === correctRootHash
      )

    val incorrectRootHashes: Seq[MalformedPayload] =
      viewsWithWrongRootHash.map(decryptedView =>
        ProtocolProcessor.WrongRootHash(decryptedView.view.unwrap, correctRootHash)
      )

    incorrectRootHashes.foreach { incorrectRootHash =>
      logger.warn(s"Request $rc: Found malformed payload: $incorrectRootHash")
    }

    val submitterMetadataO = steps.getSubmitterInformation(
      viewsWithCorrectRootHash.map(decryptedView => decryptedView.view.unwrap)
    )

    val submissionTopologyTimestamp = rootHashMessage.submissionTopologyTimestamp

    for {
      submissionTopologySnapshotO <- EitherT.right(
        SubmissionTopologyHelper.getSubmissionTopologySnapshot(
          timeouts,
          ts,
          submissionTopologyTimestamp,
          crypto,
        )
      )

      checkRecipientsResult <- EitherT.right(
        recipientsValidator.retainInputsWithValidRecipients(
          RequestId(ts),
          viewsWithCorrectRootHash,
          snapshot.ipsSnapshot,
          submissionTopologySnapshotO.map(_.ipsSnapshot),
        )
      )
      (incorrectRecipients, viewsWithCorrectRootHashAndRecipientsAndValidity) =
        checkRecipientsResult
      viewsWithCorrectRootHashAndRecipients = viewsWithCorrectRootHashAndRecipientsAndValidity.map {
        case (view, validOnlyBelow) => view.copy(validOnlyBelow = validOnlyBelow)
      }
      (
        viewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects,
        incorrectAbsolutizationViews,
      ) = steps.absolutizeLedgerEffects(viewsWithCorrectRootHashAndRecipients)

      (
        fullViewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects,
        incorrectFullViews,
      ) = steps.computeFullViews(viewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects)

      malformedPayloads =
        decryptionErrors ++ incorrectRootHashes ++ incorrectRecipients ++ incorrectAbsolutizationViews ++ incorrectFullViews
    } yield (
      fullViewsWithCorrectRootHashAndRecipientsAndAbsoluteLedgerEffects,
      submitterMetadataO,
      malformedPayloads,
      submissionTopologySnapshotO.map(_.ipsSnapshot),
    )
  }

  private def stopRequestProcessing(
      ts: CantonTimestamp,
      rc: RequestCounter,
      sc: SequencerCounter,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      submitterMetadataO: Option[steps.ViewSubmitterMetadata],
      rootHash: RootHash,
      freshOwnTimelyTxF: FutureUnlessShutdown[Boolean],
      error: TransactionError,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      trafficCost: NonNegativeLong,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.RequestError, Unit] =
    for {
      freshOwnTimelyTx <- EitherT.right(freshOwnTimelyTxF)

      (eventO, submissionIdO) = submitterMetadataO
        .map { submitterMetadata =>
          steps.eventAndSubmissionIdForRejectedCommand(
            ts,
            sc,
            submitterMetadata,
            rootHash,
            freshOwnTimelyTx,
            error,
            trafficCost,
          )
        }
        .getOrElse((None, None))

      eventToPublishO = if (!isCleanReplay(rc)) eventO else None

      pendingSubmissionDataO = submissionIdO.flatMap(submissionId =>
        // This removal does not interleave with `schedulePendingSubmissionRemoval`
        // as the sequencer respects the max sequencing time of the request.
        // TODO(M99) Gracefully handle the case that the sequencer does not respect the max sequencing time.
        steps.removePendingSubmission(
          steps.pendingSubmissions(ephemeral),
          submissionId,
        )
      )
      _ = pendingSubmissionDataO.foreach(
        steps.postProcessSubmissionRejectedCommand(error, _)
      )
      _ <- EitherT.right[steps.RequestError] {
        requestDataHandle.complete(None)
        invalidRequest(rc, sc, ts, eventToPublishO, publishUpdate)
      }
    } yield ()

  private def processRequestWithGoodViews(
      parsedRequest: steps.ParsedRequestType,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      submissionTopologySnapshotO: Option[TopologySnapshot],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ProtocolProcessor.this.steps.RequestError, Unit] = {
    val rc = parsedRequest.rc
    val sc = parsedRequest.sc
    val ts = parsedRequest.requestTimestamp
    val mediator = parsedRequest.mediator

    phase3validationCompleted(parsedRequest.rootHash)
    // Check whether the declared mediator is still an active mediator.
    for {
      snapshot <- EitherT.rightT(parsedRequest.snapshot)
      mediatorIsActive <- EitherT
        .right(snapshot.ipsSnapshot.isMediatorActive(mediator))
      _ <-
        if (mediatorIsActive)
          for {
            activenessSet <- EitherT.fromEither[FutureUnlessShutdown](
              steps.computeActivenessSet(parsedRequest)
            )
            _ <- trackAndSendResponsesWellformed(
              parsedRequest,
              activenessSet,
              requestDataHandle,
              publishUpdate,
              submissionTopologySnapshotO,
            )
          } yield phase4responseCompleted(parsedRequest.rootHash)
        else {
          SyncServiceAlarm
            .Warn(
              s"Request $rc: Chosen mediator $mediator is inactive at $ts. Skipping this request."
            )
            .report()

          // The chosen mediator may have become inactive between submission and sequencing.
          // All honest participants and the mediator will ignore the request,
          // but the submitting participant still must produce a completion event.
          val error =
            TransactionProcessor.SubmissionErrors.InactiveMediatorError
              .Error(mediator, ts)

          stopRequestProcessing(
            ts,
            rc,
            sc,
            requestDataHandle,
            parsedRequest.submitterMetadataO,
            parsedRequest.rootHash,
            FutureUnlessShutdown.pure(parsedRequest.isFreshOwnTimelyRequest),
            error,
            publishUpdate,
            parsedRequest.trafficCost,
          )
        }
    } yield ()
  }

  /** Updates trackers and sends confirmation responses in the case that at least one view is
    * wellformed.
    */
  private def trackAndSendResponsesWellformed(
      parsedRequest: steps.ParsedRequestType,
      activenessSet: ActivenessSet,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      submissionTopologySnapshotO: Option[TopologySnapshot],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.RequestError, Unit] = {
    val requestId = parsedRequest.requestId
    val rc = parsedRequest.rc
    val sc = parsedRequest.sc
    val ts = parsedRequest.requestTimestamp
    val mediator = parsedRequest.mediator
    val decisionTime = parsedRequest.decisionTime
    val engineController = EngineController(
      participantId,
      requestId,
      loggerFactory,
      testingConfig.reinterpretationTestHookFor,
    )

    for {
      requestFuturesF <- EitherT
        .fromEither[FutureUnlessShutdown](
          ephemeral.requestTracker
            .addRequest(rc, sc, ts, ts, decisionTime, activenessSet)
        )
        .leftMap(err => steps.embedRequestError(RequestTrackerError(err)))

      pendingDataAndResponsesAndTimeoutEvent <-
        if (isCleanReplay(rc)) {
          val pendingData =
            CleanReplayData(
              rc,
              sc,
              mediator,
              locallyRejectedF = FutureUnlessShutdown.pure(false),
              abortEngine = _ => (), // No need to abort
              engineAbortStatusF = FutureUnlessShutdown.pure(EngineAbortStatus.notAborted),
            )
          val responses = EitherT.pure[FutureUnlessShutdown, steps.RequestError](
            Option.empty[(ConfirmationResponses, Recipients)]
          )
          val timeoutEvent = Either.right(Option.empty[SequencedEventUpdate])
          EitherT.pure[FutureUnlessShutdown, steps.RequestError](
            (pendingData, responses, () => timeoutEvent)
          )
        } else {
          // Request to observe a timestamp >= the decision time, so that the timeout can be triggered
          val decisionTimeTick = ephemeral.timeTracker.requestTick(decisionTime)
          for {
            _ <- EitherT.right(
              ephemeral.requestJournal.insert(rc, ts)
            )

            pendingDataAndResponses <- steps.constructPendingDataAndResponse(
              parsedRequest,
              ephemeral.reassignmentCache,
              requestFuturesF.flatMap(_.activenessResult),
              engineController,
              decisionTimeTick,
              publishUpdate,
              submissionTopologySnapshotO,
            )

            steps.StorePendingDataAndSendResponseAndCreateTimeout(
              pendingData,
              responsesF,
              rejectionArgs,
            ) = pendingDataAndResponses
            PendingRequestData(
              pendingRequestCounter,
              pendingSequencerCounter,
              _,
              _locallyRejected,
            ) = pendingData
            _ = if (pendingRequestCounter =!= rc || pendingSequencerCounter =!= sc)
              throw new RuntimeException("Pending result data inconsistent with request")

          } yield (
            Wrapped(pendingData),
            responsesF,
            () => steps.createRejectionEvent(rejectionArgs),
          )
        }

      (
        pendingData,
        responsesToET,
        timeoutEvent,
      ) =
        pendingDataAndResponsesAndTimeoutEvent

      // Make sure activeness result finished
      requestFutures <- EitherT.right[steps.RequestError](requestFuturesF)
      _activenessResult <- EitherT.right[steps.RequestError](requestFutures.activenessResult)

      _ = requestDataHandle.complete(Some(pendingData))
      timeoutET = EitherT
        .right(requestFutures.timeoutResult)
        .flatMap(
          handleTimeout(
            parsedRequest,
            decisionTime,
            timeoutEvent(),
          )
        )
      _ = EitherTUtil.doNotAwaitUS(timeoutET, "Handling timeout failed")

      responsesTo <- responsesToET
      // we use a snapshot approximation so we can potentially batch multiple requests together
      currentSnapshotApproximation <- EitherT.right[steps.RequestError](
        crypto.currentSnapshotApproximation
      )
      synchronizerParameters <- EitherT(
        currentSnapshotApproximation.ipsSnapshot.findDynamicSynchronizerParameters()
      ).leftMap(_ =>
        steps.embedRequestError(
          UnableToGetDynamicSynchronizerParameters(
            currentSnapshotApproximation.psid,
            currentSnapshotApproximation.ipsSnapshot.timestamp,
          )
        )
      )
      maxSequencingTime = requestId.unwrap.add(
        synchronizerParameters.parameters.confirmationResponseTimeout.unwrap
      )
      // Reused for both the inner response signing and the submission request signing below, so
      // that both signatures are computed as of the same approximate time.
      signingTimestamp = clock.now

      signedResponsesTo <- EitherT.right[steps.RequestError](
        responsesTo.traverse { case (responses, recipients) =>
          signResponses(
            currentSnapshotApproximation,
            responses,
            signingTimestamp,
            maxSequencingTime,
          ).map(
            _ -> recipients
          )
        }
      )

      engineAbortStatus <- EitherT.right(pendingData.engineAbortStatusF)
      _ <-
        if (engineAbortStatus.isAborted) {
          // There is no point in sending a response if we have aborted
          logger.info(
            s"Phase 4: Finished validation for request=${requestId.unwrap} with abort."
          )
          EitherTUtil.unitUS[steps.RequestError]
        } else {
          signedResponsesTo match {
            case Some((spm, recipients)) =>
              lazy val (approved, rejected, abstained) = spm.message.responses.foldLeft((0, 0, 0)) {
                case ((app, rej, abst), response) =>
                  response.localVerdict match {
                    case LocalApprove() => (app + 1, rej, abst)
                    case _: LocalReject => (app, rej + 1, abst)
                    case _: LocalAbstain => (app, rej, abst + 1)
                  }
              }
              val messageId = sequencerClient.generateMessageId
              logger.info(
                s"Phase 4: Sending for request=${requestId.unwrap} with msgId=$messageId approved=$approved, rejected=$rejected, abstained=$abstained"
              )
              EitherT.right[steps.RequestError](
                sendResponses(
                  requestId,
                  Seq(spm -> recipients),
                  currentSnapshotApproximation,
                  signingTimestamp,
                  maxSequencingTime,
                  Some(messageId),
                )
              )
            case _ =>
              logger.info(
                s"Phase 4: Finished validation for request=${requestId.unwrap} with nothing to approve."
              )
              EitherTUtil.unitUS[steps.RequestError]
          }
        }
    } yield ()

  }

  /** Only a receipt proves that this participant submitted the request. Taking its slot without
    * submitter metadata ensures that at most one request with its root hash emits a completion.
    */
  private def provideSubmissionDataIfReceipt(
      rootHash: RootHash,
      requestId: RequestId,
      isReceipt: Boolean,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    if (isReceipt)
      inFlightSubmissionSynchronizerTracker
        .sequencedMaxSequencingTime(requestId.unwrap)
        .map {
          case Some(maxSequencingTime) =>
            ephemeral.submissionTracker.provideSubmissionData(
              rootHash,
              requestId,
              SubmissionTrackerData(participantId, maxSequencingTime),
            )
          case None => ephemeral.submissionTracker.cancelRegistration(rootHash, requestId)
        }
    else {
      ephemeral.submissionTracker.cancelRegistration(rootHash, requestId)
      FutureUnlessShutdown.unit
    }

  /** Updates trackers and sends confirmation responses in the case that all views are malformed. */
  private def trackAndSendResponsesMalformed(
      rc: RequestCounter,
      sc: SequencerCounter,
      ts: CantonTimestamp,
      rootHash: RootHash,
      requestDataHandle: Phase37Synchronizer.PendingRequestDataHandle[
        steps.requestType.PendingRequestData
      ],
      mediatorGroup: MediatorGroupRecipient,
      malformedPayloads: Seq[MalformedPayload],
      freshOwnTimelyTxF: FutureUnlessShutdown[Boolean],
      trafficCost: NonNegativeLong,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.RequestError, Unit] = {

    val requestId = RequestId(ts)

    if (isCleanReplay(rc)) {
      ephemeral.requestTracker.tick(sc, ts)
      requestDataHandle.complete(None)
      EitherTUtil.unitUS
    } else {
      for {
        _ <- EitherT
          .right(ephemeral.requestJournal.insert(rc, ts))

        _ = ephemeral.requestTracker.tick(sc, ts)

        confirmationResponsesO = steps.constructResponsesForMalformedPayloads(
          requestId,
          rootHash,
          malformedPayloads,
        )

        // we use a snapshot approximation for signing so we can potentially batch multiple requests together
        currentSnapshotApproximation <- EitherT.right(crypto.currentSnapshotApproximation)

        maxSequencingTime <- EitherT.right(
          maxSequencingTimeForConfirmationResponse(
            requestId,
            currentSnapshotApproximation,
          )
        )
        // Reused for both the inner response signing and the submission request signing below, so
        // that both signatures are computed as of the same approximate time.
        signingTimestamp = clock.now

        _ <- confirmationResponsesO match {
          case Some(responses) =>
            val recipients = Recipients.cc(mediatorGroup)
            EitherT.right(
              signResponses(
                currentSnapshotApproximation,
                responses,
                signingTimestamp,
                maxSequencingTime,
              )
                .map(message =>
                  sendResponses(
                    requestId,
                    Seq(message -> recipients),
                    currentSnapshotApproximation,
                    signingTimestamp,
                    maxSequencingTime,
                  )
                )
            )
          case None => EitherTUtil.unitUS
        }
        _ = requestDataHandle.complete(None)

        _ <- EitherT.right[steps.RequestError](
          terminateRequestWithoutEvent(rc, ts, ts, freshOwnTimelyTxF, trafficCost, publishUpdate)
        )
      } yield ()
    }
  }

  private def handlerResultForConfirmationResult(
      ts: CantonTimestamp,
      result: EitherT[
        FutureUnlessShutdown,
        steps.ResultError,
        EitherT[FutureUnlessShutdown, steps.ResultError, Unit],
      ],
  )(implicit traceContext: TraceContext): HandlerResult =
    // We discard the lefts because they are logged by `logResultWarnings`
    logResultWarnings(ts, result)
      .map { innerAsync =>
        AsyncResult(
          innerAsync.map(_ => UnthrottledAsync.immediate).getOrElse(UnthrottledAsync.immediate)
        )
      }
      .getOrElse(AsyncResult.immediate)

  override def processResult(
      counter: SequencerCounter,
      resultTs: CantonTimestamp,
      resultEnvelope: OpenEnvelope[SignedProtocolMessage[ConfirmationResultMessage]],
  )(implicit traceContext: TraceContext): HandlerResult = {
    val processedET = synchronizeWithClosing(
      s"ProtocolProcess.processResult(sc=$counter, traceId=${traceContext.traceId}"
    ) {
      val result = resultEnvelope.protocolMessage
      val requestId = result.message.requestId

      logger.debug(
        show"Got result for ${steps.requestKind.unquoted} request at $requestId: $resultEnvelope"
      )
      phase7startsWithVerdict(result.message.rootHash)

      Nested(processResultInternal1(result, requestId, resultTs, counter))
    }.value

    handlerResultForConfirmationResult(resultTs, processedET)
  }

  @VisibleForTesting
  private[protocol] def processResultInternal1(
      result: SignedProtocolMessage[ConfirmationResultMessage],
      requestId: RequestId,
      resultTs: CantonTimestamp,
      sc: SequencerCounter,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.ResultError, EitherT[
    FutureUnlessShutdown,
    steps.ResultError,
    Unit,
  ]] = {
    val snapshotTs = requestId.unwrap

    for {
      // Check against future-dated request IDs to prevent a deadlock due to waiting for a topology snapshot in the future.
      _ <- EitherT.cond[FutureUnlessShutdown](
        requestId.unwrap < resultTs,
        (),
        steps.embedResultError(
          FutureRequestId(requestId, resultTs)
        ),
      )
      requestSnapshot <- EitherT.right(
        crypto.ips.awaitSnapshotUSSupervised(s"await crypto snapshot $snapshotTs")(snapshotTs)
      )

      synchronizerParameters <- EitherT(
        requestSnapshot
          .findDynamicSynchronizerParameters()
          .map(
            _.leftMap(_ =>
              steps.embedResultError(
                UnableToGetDynamicSynchronizerParameters(
                  sequencerClient.psid,
                  requestId.unwrap,
                )
              )
            )
          )
      )

      decisionTime = synchronizerParameters
        .decisionTimeFor(requestId.unwrap)
        .valueOr(err =>
          // This should not happen as synchronizerParameters come from snapshot at requestId
          throw new IllegalStateException(err)
        )

      participantDeadline = synchronizerParameters
        .participantResponseDeadlineFor(requestId.unwrap)
        .valueOr(err =>
          // This should not happen as synchronizerParameters come from snapshot at requestId
          throw new IllegalStateException(err)
        )

      _ <- condUnitET[FutureUnlessShutdown](
        resultTs <= decisionTime, {
          ephemeral.requestTracker.tick(sc, resultTs)
          steps.embedResultError(DecisionTimeElapsed(requestId, resultTs))
          /* We must not evict the request from `pendingRequestData` or `pendingSubmissionMap`
           * because this will have been taken care of by `handleTimeout`
           * when the request tracker progresses to the decision time.
           */
        },
      )
      _ <- EitherT.cond[FutureUnlessShutdown](
        resultTs > participantDeadline || !result.message.verdict.isTimeoutDeterminedByMediator,
        (), {
          SyncServiceAlarm
            .Warn(
              s"Received mediator timeout message at $resultTs before response deadline for request $requestId."
            )
            .report()

          ephemeral.requestTracker.tick(sc, resultTs)
          steps.embedResultError(TimeoutResultTooEarly(requestId))
        },
      )
      asyncResult <-
        if (!precedesCleanReplay(requestId))
          processResultInternal2(
            result,
            requestId,
            resultTs,
            sc,
            synchronizerParameters,
          )
        else
          EitherT.pure[FutureUnlessShutdown, steps.ResultError](
            EitherT.pure[FutureUnlessShutdown, steps.ResultError](())
          )
    } yield asyncResult
  }

  /** This processing step corresponds to the end of the synchronous part of the processing of
    * confirmation result. The inner `EitherT` corresponds to the subsequent async stage.
    */
  private[this] def processResultInternal2(
      result: SignedProtocolMessage[ConfirmationResultMessage],
      requestId: RequestId,
      resultTs: CantonTimestamp,
      sc: SequencerCounter,
      synchronizerParameters: DynamicSynchronizerParametersWithValidity,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.ResultError, EitherT[
    FutureUnlessShutdown,
    steps.ResultError,
    Unit,
  ]] = {
    val unsignedResult = result.message

    def filterInvalidSignature(
        pendingRequestData: PendingRequestData
    ): FutureUnlessShutdown[Boolean] =
      for {
        snapshot <- crypto.awaitSnapshot(resultTs)
        res <- result.verifyMediatorSignatures(snapshot, pendingRequestData.mediator.group).value
      } yield {
        res match {
          case Left(err) =>
            SyncServiceAlarm
              .Warn(
                s"Received a confirmation result at $resultTs for $requestId " +
                  s"with an invalid signature for ${pendingRequestData.mediator}. Discarding message... Details: $err"
              )
              .report()
            false
          case Right(()) =>
            true
        }
      }

    def filterInvalidRootHash(
        pendingRequestDataOrReplayData: PendingRequestData
    ): FutureUnlessShutdown[Boolean] = FutureUnlessShutdown.pure {
      pendingRequestDataOrReplayData.rootHashO.forall { txRootHash =>
        val resultRootHash = unsignedResult.rootHash
        val rootHashMatches = resultRootHash === txRootHash

        if (!rootHashMatches) {
          val cause =
            s"Received a confirmation result message at $resultTs from ${pendingRequestDataOrReplayData.mediator} " +
              s"for $requestId with an invalid root hash $resultRootHash instead of $txRootHash. Discarding message..."
          SyncServiceAlarm.Warn(cause).report()
        }

        rootHashMatches
      }
    }

    val combinedFilter =
      (prd: PendingRequestData) =>
        MonadUtil
          .foldLeftM(true, Seq(filterInvalidSignature _, filterInvalidRootHash _))((acc, x) =>
            if (acc) x(prd) else FutureUnlessShutdown.pure(acc)
          )

    // Wait until we have processed the corresponding request
    //
    // This may deadlock if we haven't received the `requestId` as a request.
    // For example, if there never was a request with the given timestamp,
    // then the phase 3-7 synchronizer waits until the all requests until `requestId`'s timestamp
    // and the next request have reached `Confirmed`.
    // However, if there was no request between `requestId` and `ts`,
    // then the next request will not reach `Confirmed`
    // because the request tracker will not progress beyond `ts` as the `tick` for `ts` comes only after this point.
    // Accordingly, time proofs will not trigger a timeout either.
    //
    // We don't know whether any protocol processor has ever seen the request with `requestId`;
    // it might be that the message dispatcher already decided that the request is malformed and should not be processed.
    // In this case, the message dispatcher has assigned a request counter to the request if it expects to get a confirmation result
    // and the BadRootHashMessagesRequestProcessor moved the request counter to `Confirmed`.
    // So the deadlock should happen only if the mediator or sequencer are dishonest.
    //
    // TODO(M99) This argument relies on the mediator sending a MalformedMediatorConfirmationRequest only to participants
    //  that have also received a message with the request.
    //  A dishonest sequencer or mediator could break this assumption.

    // Some more synchronization is done in the Phase37Synchronizer.
    val res = synchronizeWithClosing(
      s"$functionFullName(sc=$sc, traceId=${traceContext.traceId})"
    )(
      EitherT(
        ephemeral.phase37Synchronizer
          .awaitConfirmed(steps.requestType)(requestId, combinedFilter)
          .map {
            case RequestOutcome.Success(pendingRequestData) =>
              Right(pendingRequestData)
            case RequestOutcome.AlreadyServedOrTimeout =>
              ephemeral.requestTracker.tick(sc, resultTs)
              Left(steps.embedResultError(UnknownPendingRequest(requestId)))
            case RequestOutcome.Invalid =>
              ephemeral.requestTracker.tick(sc, resultTs)
              Left(steps.embedResultError(InvalidPendingRequest(requestId)))
          }
      ).flatMap { pendingRequestDataOrReplayData =>
        processResultInternal3(
          unsignedResult.verdict,
          requestId,
          resultTs,
          sc,
          synchronizerParameters,
          pendingRequestDataOrReplayData,
        )
      }
    )

    // This is now lifted to the asynchronous part of the processing.
    EitherT.pure(res)
  }

  // The processing in this method is done in the asynchronous part of the processing.
  // Assigning the internal contract ids to the contracts requires that all the contracts are
  // already persisted in the contract store.
  private[this] def processResultInternal3(
      verdict: Verdict,
      requestId: RequestId,
      resultTs: CantonTimestamp,
      sc: SequencerCounter,
      synchronizerParameters: DynamicSynchronizerParametersWithValidity,
      pendingRequestDataOrReplayData: ReplayDataOr[
        steps.requestType.PendingRequestData
      ],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, steps.ResultError, Unit] = {
    // We have received a verdict. So no need to observe the decision time any more.
    pendingRequestDataOrReplayData.cancelDecisionTimeTickRequest()

    // If we have received a negative verdict, we will not need the result of the engine computation, and
    // we can therefore abort. If the computation has already completed, this will have no effect.
    if (!verdict.isApprove)
      pendingRequestDataOrReplayData.abortEngine(s"received negative mediator verdict $verdict")

    val PendingRequestData(requestCounter, requestSequencerCounter, _, locallyRejectedF) =
      pendingRequestDataOrReplayData
    val publishUpdateO =
      publishUpdateUnlessCleanReplay(requestCounter, pendingRequestDataOrReplayData)
    val pendingSubmissionDataO = removePendingSubmissionForRequest(pendingRequestDataOrReplayData)

    for {
      locallyRejected <- EitherT.right(locallyRejectedF)
      _ = if (verdict.isApprove && locallyRejected) {
        SyncServiceAlarm
          .Warn(s"Mediator approved a request that has been locally rejected.")
          .report()
      }

      commitAndEventFactory <- pendingRequestDataOrReplayData match {
        case Wrapped(pendingRequestData) =>
          for {
            commitSetAndContractsAndEventFactory <- steps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                verdict,
                pendingRequestData,
                pendingSubmissionDataO,
                crypto.pureCrypto,
              )
          } yield {
            val steps.CommitAndStoreContractsAndPublishEvent(
              commitSetOF,
              contractsToBeStored,
              eventO,
            ) = commitSetAndContractsAndEventFactory

            val isApproval = verdict.isApprove

            if (!isApproval && commitSetOF.isDefined)
              throw new RuntimeException("Negative verdicts entail an empty commit set")

            (commitSetOF, contractsToBeStored, eventO)
          }
        case _: CleanReplayData =>
          val commitSetOF =
            Option.when(verdict.isApprove)(FutureUnlessShutdown.pure(CommitSet.empty))
          val eventFactoryO = None

          EitherT.pure[FutureUnlessShutdown, steps.ResultError](
            (commitSetOF, Seq.empty, eventFactoryO)
          )
      }
      (commitSetOF, contractsToBeStored, eventFactoryO) = commitAndEventFactory

      commitTime = resultTs
      commitSetF <- signalResultToRequestTracker(
        requestCounter,
        sc,
        requestId,
        resultTs,
        commitTime,
        commitSetOF,
        synchronizerParameters,
      ).leftMap(err => steps.embedResultError(RequestTrackerError(err)))

      internalContractIdsForStoredContracts <- EitherT.right(
        ephemeral.contractStore.storeContracts(contractsToBeStored)
      )

      _ <- publishUpdateO.traverse_ { publishUpdate =>
        logger.debug(
          show"Finalizing ${steps.requestKind.unquoted} request=${requestId.unwrap}."
        )
        for {
          commitSet <- EitherT.right[steps.ResultError](commitSetF)
          eventO = eventFactoryO.map(
            _(AcsChangeSupport.fromCommitSet(commitSet))(internalContractIdsForStoredContracts)
          )
          _ = logger.debug(show"About to wrap up request $requestId with event $eventO")
          requestTimestamp = requestId.unwrap
          _unit <- EitherT.right[steps.ResultError](
            terminateRequest(
              requestCounter,
              requestTimestamp,
              commitTime,
              eventO,
              publishUpdate,
            )
          )
        } yield pendingSubmissionDataO.foreach(steps.postProcessResult(verdict, _))
      }
    } yield logger.debug(show"Finished async result processing of request $requestId")
  }

  private[this] def logResultWarnings(
      resultTimestamp: CantonTimestamp,
      result: EitherT[
        FutureUnlessShutdown,
        steps.ResultError,
        EitherT[FutureUnlessShutdown, steps.ResultError, Unit],
      ],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.ResultError, EitherT[
    FutureUnlessShutdown,
    steps.ResultError,
    Unit,
  ]] = {

    def logResultWarnings[T](
        result: EitherT[FutureUnlessShutdown, steps.ResultError, T],
        default: T,
    ): EitherT[FutureUnlessShutdown, steps.ResultError, T] = {
      val warningsLogged = EitherTUtil.leftSubflatMap(result) { processorError =>
        processorError.underlyingProcessorError() match {
          case Some(DecisionTimeElapsed(requestId, _)) =>
            logger.warn(
              show"${steps.requestKind.unquoted} request at $requestId: Result arrived after the decision time (arrived at $resultTimestamp)"
            )
            Right(default)
          case Some(UnknownPendingRequest(requestId)) =>
            // the mediator can send duplicate transaction results during crash recovery and fail over, triggering this error
            logger.info(
              show"${steps.requestKind.unquoted} request at $requestId: Received event at $resultTimestamp for request that is not pending"
            )
            Right(default)
          case Some(InvalidPendingRequest(requestId)) =>
            logger.info(
              show"${steps.requestKind.unquoted} request at $requestId: Received event at $resultTimestamp for request that is invalid"
            )
            Right(default)
          case _err => Left(processorError)
        }
      }

      EitherTUtil.logOnErrorU(warningsLogged, s"${steps.requestKind}: Failed to process result")
    }

    logResultWarnings(
      result.map(logResultWarnings(_, ())),
      EitherT.pure[FutureUnlessShutdown, steps.ResultError](()),
    )
  }

  private[this] def removePendingSubmissionForRequest(
      pendingRequestDataOrReplayData: ReplayDataOr[
        steps.requestType.PendingRequestData
      ]
  ): Option[steps.PendingSubmissionData] =
    for {
      pendingRequestData <- pendingRequestDataOrReplayData.toOption
      submissionId = steps.submissionIdOfPendingRequest(pendingRequestData)
      submissionData <- steps.removePendingSubmission(
        steps.pendingSubmissions(ephemeral),
        submissionId,
      )
    } yield submissionData

  private def signalResultToRequestTracker(
      rc: RequestCounter,
      sc: SequencerCounter,
      requestId: RequestId,
      resultTimestamp: CantonTimestamp,
      commitTime: CantonTimestamp,
      commitSetOF: Option[FutureUnlessShutdown[CommitSet]],
      synchronizerParameters: DynamicSynchronizerParametersWithValidity,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, RequestTracker.RequestTrackerError, FutureUnlessShutdown[
    CommitSet
  ]] = {

    def withRc(rc: RequestCounter, msg: String): String = s"Request $rc: $msg"

    val requestTimestamp = requestId.unwrap

    ErrorUtil.requireArgument(
      resultTimestamp <= synchronizerParameters
        .decisionTimeFor(requestTimestamp)
        .valueOr(e =>
          throw new IllegalStateException(s"Cannot enforce decision time constraint: $e")
        ),
      withRc(rc, "Result message after decision time"),
    )

    for {
      _ <- EitherT
        .fromEither[FutureUnlessShutdown](
          ephemeral.requestTracker.addResult(rc, sc, resultTimestamp, commitTime)
        )
        .leftMap { e =>
          SyncServiceAlarm.Warn(s"Failed to add result for $requestId. $e").report()
          e
        }
      commitSetF = commitSetOF.getOrElse(FutureUnlessShutdown.pure(CommitSet.empty))
      commitSetT <- EitherT.right(commitSetF.transform(ap => Success(UnlessShutdown.Outcome(ap))))
      commitFuture <- EitherT
        .fromEither[FutureUnlessShutdown](ephemeral.requestTracker.addCommitSet(rc, commitSetT))
        .leftMap { e =>
          SyncServiceAlarm
            .Warn(s"Unexpected confirmation result message for $requestId. $e")
            .report()
          e: RequestTracker.RequestTrackerError
        }
    } yield {
      commitFuture
        .valueOr(e =>
          SyncServiceAlarm
            .Warn(withRc(rc, s"An error occurred while persisting commit set: $e"))
            .report()
        )
        .flatMap(_ =>
          commitSetT match {
            case Success(result) => FutureUnlessShutdown.lift(result)
            case Failure(ex) => FutureUnlessShutdown.failed(ex)
          }
        )
    }
  }

  private def handleTimeout(
      parsedRequest: steps.ParsedRequestType,
      decisionTime: CantonTimestamp,
      timeoutEvent: => Either[steps.ResultError, Option[SequencedEventUpdate]],
  )(
      result: TimeoutResult
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, steps.ResultError, Unit] =
    if (result.timedOut) {
      val requestId = parsedRequest.requestId
      val requestCounter = parsedRequest.rc

      logger.info(
        show"${steps.requestKind.unquoted} request at $requestId timed out without a transaction result message."
      )

      def publishEvent(
          publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]
      ): EitherT[FutureUnlessShutdown, steps.ResultError, Unit] =
        for {
          maybeEvent <- EitherT.fromEither[FutureUnlessShutdown](timeoutEvent)
          requestTimestamp = requestId.unwrap
          _ <- EitherT.right[steps.ResultError](
            terminateRequest(
              requestCounter,
              requestTimestamp,
              decisionTime,
              maybeEvent,
              publishUpdate,
            )
          )
        } yield ()

      for {
        pendingRequestDataOrReplayData <- EitherT.right(
          ephemeral.phase37Synchronizer
            .awaitConfirmed(steps.requestType)(requestId)
            .map {
              case RequestOutcome.Success(pendingRequestData) =>
                // If the request has timed out (past its decision time), we will not need the result of the engine
                // computation, and we can therefore abort. If the computation has already completed, this will have no effect.
                pendingRequestData.abortEngine(s"request $requestId has timed out")
                pendingRequestData
              case RequestOutcome.AlreadyServedOrTimeout =>
                throw new IllegalStateException(s"Unknown pending request $requestId at timeout.")
              case RequestOutcome.Invalid =>
                throw new IllegalStateException(s"Invalid pending request $requestId.")
            }
        )

        // No need to clean up the pending submissions because this is handled (concurrently) by schedulePendingSubmissionRemoval
        publishUpdateO = publishUpdateUnlessCleanReplay(
          requestCounter,
          pendingRequestDataOrReplayData,
        )

        _ <- steps.handleTimeout(parsedRequest)

        _ <- publishUpdateO.traverse_(publishEvent)
      } yield ()
    } else EitherT.pure[FutureUnlessShutdown, steps.ResultError](())

  private[this] def publishUpdateUnlessCleanReplay(
      requestCounter: RequestCounter,
      pendingData: PendingRequestData,
  ): Option[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]] = {
    val cleanReplay = isCleanReplay(requestCounter)
    val publishUpdateO = pendingData.publishUpdateO
    if (cleanReplay =!= publishUpdateO.isEmpty)
      throw new IllegalStateException(
        s"Request $requestCounter is before the starting point at ${ephemeral.startingPoints.processing.nextRequestCounter}, but not a replay"
      )
    publishUpdateO
  }

  /** A request precedes the clean replay if it came before the
    * [[com.digitalasset.canton.participant.sync.SyncEphemeralState.startingPoints]]'s
    * [[com.digitalasset.canton.participant.sync.SyncEphemeralStateFactory.StartingPoints.cleanReplay]].
    */
  private[this] def precedesCleanReplay(requestId: RequestId): Boolean =
    requestId.unwrap <= ephemeral.startingPoints.cleanReplay.prenextTimestamp
}

object ProtocolProcessor {

  private sealed trait SendOutcome extends Product with Serializable
  private object SendOutcome {
    final case class Delivered(deliver: Deliver[Batch[Envelope[?]]]) extends SendOutcome
    // No copy of the request was delivered, and none can be later.
    case object NotDelivered extends SendOutcome
    // The sequencer charged the rejection, so TEA deletes the row when it charges the completion.
    case object RejectedWithCost extends SendOutcome
    // An amplified copy of this request may still be sequenced.
    case object Unknown extends SendOutcome
  }

  private def sendOutcome(
      sent: Either[SendAsyncClientError, SendResult],
      mayHaveSentMultipleCopies: Boolean,
  ): SendOutcome =
    sent match {
      case Right(SendResult.Success(deliver)) => SendOutcome.Delivered(deliver)
      // An amplified copy of this request already reached the sequencers, so it may still be sequenced.
      case Left(_: SendAsyncClientError.RequestAlreadyExists) => SendOutcome.Unknown
      // The sequencer client only returns these when no attempt was accepted.
      case Left(
            _: SendAsyncClientError.RequestInvalid | SendAsyncClientError.DuplicateMessageId |
            _: SendAsyncClientError.RequestFailed | _: SendAsyncClientError.RequestRefused
          ) =>
        SendOutcome.NotDelivered
      case Right(SendResult.Error(error)) =>
        error.reason match {
          case SequencerErrors.AggregateSubmissionAlreadySent(_) => SendOutcome.Unknown
          // The sequencer rejected one copy, but it can still deliver another one we sent.
          case _ if mayHaveSentMultipleCopies => SendOutcome.Unknown
          case _ if error.trafficCost.value > 0L => SendOutcome.RejectedWithCost
          case _ => SendOutcome.NotDelivered
        }
      case Right(SendResult.Timeout(_)) => SendOutcome.NotDelivered
    }

  sealed trait ProcessorError extends Product with Serializable with PrettyPrintingFromCompanion

  sealed trait SubmissionProcessingError extends ProcessorError

  sealed trait RequestProcessingError extends ProcessorError

  sealed trait ResultProcessingError extends ProcessorError

  sealed trait SubmissionOrTimeoutError extends SubmissionProcessingError

  /** Preparing, registering, or sending the submission request failed. */
  sealed trait SubmissionSendFailure extends SubmissionProcessingError

  /** We were unable to send the request to the sequencer */
  final case class SequencerRequestError(sendError: SendAsyncClientError)
      extends SubmissionOrTimeoutError
      with RequestProcessingError
      with SubmissionSendFailure {
    override def prettyCompanion: PrettyPrintingCompanion[SequencerRequestError] =
      SequencerRequestError
  }

  object SequencerRequestError extends PrettyPrintingCompanion[SequencerRequestError] {
    override protected val pretty: Pretty[SequencerRequestError] = prettyOfParam(_.sendError)
  }

  final case class TrafficEnforcementRejected(reason: RpcError) extends SubmissionSendFailure {
    override def prettyCompanion: PrettyPrintingCompanion[TrafficEnforcementRejected] =
      TrafficEnforcementRejected
  }

  object TrafficEnforcementRejected extends PrettyPrintingCompanion[TrafficEnforcementRejected] {
    override protected val pretty: Pretty[TrafficEnforcementRejected] = prettyOfClass(
      param("code", _.reason.code.id.unquoted),
      param("cause", _.reason.cause.unquoted),
    )
  }

  /** Matches submissions rejected by TEA and passes the error to the client. */
  object TrafficEnforcementRejection {
    def unapply(error: WrapsProcessorError): Option[RpcError] =
      error.underlyingProcessorError() match {
        case Some(TrafficEnforcementRejected(reason)) => Some(reason)
        case _ => None
      }
  }

  /** The sequencer refused to sequence the batch for delivery */
  final case class SequencerDeliverError(deliverError: DeliverError)
      extends SubmissionProcessingError
      with RequestProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[SequencerDeliverError] =
      SequencerDeliverError
  }

  object SequencerDeliverError extends PrettyPrintingCompanion[SequencerDeliverError] {
    override protected val pretty: Pretty[SequencerDeliverError] = prettyOfParam(_.deliverError)
  }

  /** The identity snapshot does not list a mediator, so we cannot pick one. */
  final case class NoMediatorError(topologySnapshotTimestamp: CantonTimestamp)
      extends SubmissionProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[NoMediatorError] = NoMediatorError
  }

  object NoMediatorError extends PrettyPrintingCompanion[NoMediatorError] {
    override protected val pretty: Pretty[NoMediatorError] = prettyOfClass(
      param("topology snapshot timestamp", _.topologySnapshotTimestamp)
    )
  }

  /** The sequencer did not sequence our event within the allotted time
    */
  case object SequencerTimeoutError extends SubmissionOrTimeoutError with RequestProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[SequencerTimeoutError.this.type] =
      SequencerTimeoutErrorPrettyPrintingCompanion
  }

  private object SequencerTimeoutErrorPrettyPrintingCompanion
      extends PrettyPrintingCompanion[SequencerTimeoutError.type] {
    override protected val pretty: Pretty[SequencerTimeoutError.type] =
      prettyOfObject[SequencerTimeoutError]
  }
  type SequencerTimeoutError = SequencerTimeoutError.type

  final case class UnableToGetDynamicSynchronizerParameters(
      synchronizerId: PhysicalSynchronizerId,
      ts: CantonTimestamp,
  ) extends RequestProcessingError
      with ResultProcessingError {
    override def prettyCompanion
        : PrettyPrintingCompanion[UnableToGetDynamicSynchronizerParameters] =
      UnableToGetDynamicSynchronizerParameters
  }

  object UnableToGetDynamicSynchronizerParameters
      extends PrettyPrintingCompanion[UnableToGetDynamicSynchronizerParameters] {
    override protected val pretty: Pretty[UnableToGetDynamicSynchronizerParameters] = prettyOfClass(
      param("synchronizer id", _.synchronizerId),
      param("timestamp", _.ts),
    )
  }

  final case class RequestTrackerError(error: RequestTracker.RequestTrackerError)
      extends RequestProcessingError
      with ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[RequestTrackerError] = RequestTrackerError
  }

  object RequestTrackerError extends PrettyPrintingCompanion[RequestTrackerError] {
    override protected val pretty: Pretty[RequestTrackerError] = prettyOfParam(_.error)
  }

  final case class DecisionTimeElapsed(requestId: RequestId, timestamp: CantonTimestamp)
      extends ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[DecisionTimeElapsed] = DecisionTimeElapsed
  }

  object DecisionTimeElapsed extends PrettyPrintingCompanion[DecisionTimeElapsed] {
    override protected val pretty: Pretty[DecisionTimeElapsed] = prettyOfClass(
      param("request id", _.requestId),
      param("timestamp", _.timestamp),
    )
  }

  final case class UnknownPendingRequest(requestId: RequestId) extends ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[UnknownPendingRequest] =
      UnknownPendingRequest
  }

  object UnknownPendingRequest extends PrettyPrintingCompanion[UnknownPendingRequest] {
    override protected val pretty: Pretty[UnknownPendingRequest] = prettyOfClass(
      unnamedParam(_.requestId)
    )
  }

  final case class InvalidPendingRequest(requestId: RequestId) extends ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidPendingRequest] =
      InvalidPendingRequest
  }

  object InvalidPendingRequest extends PrettyPrintingCompanion[InvalidPendingRequest] {
    override protected val pretty: Pretty[InvalidPendingRequest] = prettyOfClass(
      unnamedParam(_.requestId)
    )
  }

  final case class TimeoutResultTooEarly(requestId: RequestId) extends ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[TimeoutResultTooEarly] =
      TimeoutResultTooEarly
  }

  object TimeoutResultTooEarly extends PrettyPrintingCompanion[TimeoutResultTooEarly] {
    override protected val pretty: Pretty[TimeoutResultTooEarly] = prettyOfClass(
      unnamedParam(_.requestId)
    )
  }

  final case class FutureRequestId(requestId: RequestId, resultTs: CantonTimestamp)
      extends ResultProcessingError {
    override def prettyCompanion: PrettyPrintingCompanion[FutureRequestId] = FutureRequestId
  }

  object FutureRequestId extends PrettyPrintingCompanion[FutureRequestId] {
    override protected val pretty: Pretty[FutureRequestId] = prettyOfClass(
      param("request id", _.requestId),
      param("result timestamp", _.resultTs),
    )
  }

  sealed trait MalformedPayload extends Product with Serializable with PrettyPrintingFromCompanion

  final case class ViewMessageError[VT <: ViewType](
      error: EncryptedViewMessageError
  ) extends MalformedPayload {
    override def prettyCompanion: PrettyPrintingCompanion[ViewMessageError[?]] = ViewMessageError
  }

  object ViewMessageError extends PrettyPrintingCompanion[ViewMessageError[?]] {
    override protected val pretty: Pretty[ViewMessageError[?]] = prettyOfParam(_.error)
  }

  final case class WrongRootHash(viewTree: ViewTree, expectedRootHash: RootHash)
      extends MalformedPayload {
    override def prettyCompanion: PrettyPrintingCompanion[WrongRootHash] = WrongRootHash
  }

  object WrongRootHash extends PrettyPrintingCompanion[WrongRootHash] {
    override protected val pretty: Pretty[WrongRootHash] = prettyOfClass(
      param("view tree", _.viewTree),
      param("expected root hash", _.expectedRootHash),
    )
  }

  sealed trait WrongRecipientsBase extends MalformedPayload

  final case class WrongRecipients(viewTree: ViewTree) extends WrongRecipientsBase {

    override def prettyCompanion: PrettyPrintingCompanion[WrongRecipients] = WrongRecipients

    def dueToTopologyChange: WrongRecipientsDueToTopologyChange =
      WrongRecipientsDueToTopologyChange(viewTree)
  }

  object WrongRecipients extends PrettyPrintingCompanion[WrongRecipients] {
    override protected val pretty: Pretty[WrongRecipients] =
      prettyOfClass(
        param("viewHash", _.viewTree.viewHash),
        param("viewPosition", _.viewTree.viewPosition),
      )
  }

  final case class WrongRecipientsDueToTopologyChange(viewTree: ViewTree)
      extends WrongRecipientsBase {

    override def prettyCompanion: PrettyPrintingCompanion[WrongRecipientsDueToTopologyChange] =
      WrongRecipientsDueToTopologyChange
  }

  object WrongRecipientsDueToTopologyChange
      extends PrettyPrintingCompanion[WrongRecipientsDueToTopologyChange] {
    override protected val pretty: Pretty[WrongRecipientsDueToTopologyChange] =
      prettyOfClass(
        param("viewHash", _.viewTree.viewHash),
        param("viewPosition", _.viewTree.viewPosition),
      )
  }

  final case class IncompleteLightViewTree(
      position: ViewPosition
  ) extends MalformedPayload {

    override def prettyCompanion: PrettyPrintingCompanion[IncompleteLightViewTree] =
      IncompleteLightViewTree
  }

  object IncompleteLightViewTree extends PrettyPrintingCompanion[IncompleteLightViewTree] {
    override protected val pretty: Pretty[IncompleteLightViewTree] =
      prettyOfClass(param("position", _.position))
  }

  final case class DuplicateLightViewTree(
      position: ViewPosition
  ) extends MalformedPayload {

    override def prettyCompanion: PrettyPrintingCompanion[DuplicateLightViewTree] =
      DuplicateLightViewTree
  }

  object DuplicateLightViewTree extends PrettyPrintingCompanion[DuplicateLightViewTree] {
    override protected val pretty: Pretty[DuplicateLightViewTree] =
      prettyOfClass(param("position", _.position))
  }
}
