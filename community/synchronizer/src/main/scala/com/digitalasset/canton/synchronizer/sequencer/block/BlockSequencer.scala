// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block

import cats.data.{EitherT, OptionT}
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.common.sequencer.SequencerConnectClient
import com.digitalasset.canton.common.sequencer.SequencerConnectClient.SynchronizerClientBootstrapInfo
import com.digitalasset.canton.common.sequencer.grpc.GrpcSequencerConnectClient
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.CantonRequireTypes.String73
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.{
  HashPurpose,
  SyncCryptoClient,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerSuccessor}
import com.digitalasset.canton.error.{CantonBaseError, FatalError}
import com.digitalasset.canton.health.HealthComponent
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.ClientChannelParams
import com.digitalasset.canton.protocol.SynchronizerLimits
import com.digitalasset.canton.protocol.messages.{
  EncryptedViewMessage,
  LsuSequencingTestMessage,
  LsuSequencingTestMessageContent,
}
import com.digitalasset.canton.resource.{DbExceptionRetryPolicy, Storage}
import com.digitalasset.canton.sequencer.admin.v30.{EnvelopeTrafficSummary, TrafficSummary}
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.ErrorCode
import com.digitalasset.canton.sequencing.client.{
  RequestSigner,
  SendAsyncClientError,
  SequencerClientSend,
}
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.protocol.SequencerErrors.{
  AggregateSubmissionAlreadySent,
  AggregateSubmissionInvalidRule,
  Overloaded,
  SubmissionRequestRefused,
}
import com.digitalasset.canton.sequencing.traffic.TrafficControlErrors.{
  TrafficControlDisabled,
  TrafficControlError,
  TrafficStateNotFound,
}
import com.digitalasset.canton.sequencing.traffic.{
  EventCostCalculator,
  TrafficConsumed,
  TrafficControlErrors,
  TrafficPurchased,
  TrafficPurchasedSubmissionHandler,
}
import com.digitalasset.canton.sequencing.{GroupAddressResolver, GrpcSequencerConnection}
import com.digitalasset.canton.serialization.HasCryptographicEvidence
import com.digitalasset.canton.synchronizer.block.BlockSequencerStateManagerBase
import com.digitalasset.canton.synchronizer.block.data.SequencerBlockStore
import com.digitalasset.canton.synchronizer.block.update.{
  BlockProcessingParameters,
  BlockUpdateGeneratorImpl,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.*
import com.digitalasset.canton.synchronizer.sequencer.PruningError.UnsafePruningPoint
import com.digitalasset.canton.synchronizer.sequencer.Sequencer.SignedSubmissionRequest
import com.digitalasset.canton.synchronizer.sequencer.admin.data.SequencerHealthStatus
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerNodeParameters
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError.{
  BlockNotFound,
  ExceededMaxSequencingTime,
  InvalidTrafficState,
  LsuSequencerError,
  LsuTrafficAlreadyInitialized,
  MissingSynchronizerPredecessor,
  SequencerPastUpgradeTime,
}
import com.digitalasset.canton.synchronizer.sequencer.store.{
  MemberLifeCycleStatus,
  PayloadId,
  SequencerMemberId,
  SequencerStore,
}
import com.digitalasset.canton.synchronizer.sequencer.traffic.TimestampSelector.*
import com.digitalasset.canton.synchronizer.sequencer.traffic.{
  LsuTrafficState,
  SequencerRateLimitError,
  SequencerRateLimitManager,
  SequencerTrafficStatus,
}
import com.digitalasset.canton.synchronizer.sequencing.traffic.TrafficPurchasedManager
import com.digitalasset.canton.synchronizer.sequencing.traffic.store.TrafficPurchasedStore
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.processing.EffectiveTime
import com.digitalasset.canton.topology.transaction.{
  LsuSequencerConnectionSuccessor,
  TopologyChangeOp,
  TopologyTransaction,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.EitherTUtil.condUnitET
import com.digitalasset.canton.util.FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown
import com.digitalasset.canton.util.retry.{AllExceptionRetryPolicy, Backoff, Pause}
import com.digitalasset.canton.util.signalling.LocalEventSignaller
import com.digitalasset.canton.util.{
  EitherTUtil,
  ErrorUtil,
  FutureUnlessShutdownUtil,
  MonadUtil,
  PekkoUtil,
  SimpleExecutionQueue,
}
import com.digitalasset.canton.{RichGeneratedMessage, SequencerAlias}
import io.grpc.ServerServiceDefinition
import io.opentelemetry.api.trace.Tracer
import io.scalaland.chimney.dsl.*
import org.apache.pekko.stream.*
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.slf4j.event.Level

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.annotation.nowarn
import scala.collection.concurrent.TrieMap
import scala.collection.immutable.SortedSet
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContextExecutor, Future, Promise}
import scala.util.{Failure, Success}

class BlockSequencer(
    blockOrderer: BlockOrderer,
    name: String,
    cryptoApi: SynchronizerCryptoClient,
    sequencerId: SequencerId,
    stateManager: BlockSequencerStateManagerBase,
    store: SequencerBlockStore,
    dbSequencerStore: SequencerStore,
    blockSequencerConfig: BlockSequencerConfig,
    trafficPurchasedStore: TrafficPurchasedStore,
    storage: Storage,
    futureSupervisor: FutureSupervisor,
    health: Option[SequencerHealthConfig],
    clock: Clock,
    blockRateLimitManager: SequencerRateLimitManager,
    blockProcessingParameters: BlockProcessingParameters,
    parameters: SequencerNodeParameters,
    metrics: SequencerMetrics,
    loggerFactory: NamedLoggerFactory,
    runtimeReady: FutureUnlessShutdown[Unit],
)(implicit
    executionContext: ExecutionContextExecutor,
    materializer: Materializer,
    val tracer: Tracer,
) extends DatabaseSequencer(
      dbSequencerStore,
      blockSequencerConfig.toDatabaseSequencerConfig,
      new LocalEventSignaller[SequencerMemberId, Unit](
        "member",
        parameters.processingTimeouts,
        loggerFactory,
      ),
      None,
      parameters.processingTimeouts,
      storage,
      health,
      clock,
      sequencerId,
      cryptoApi,
      metrics,
      loggerFactory,
      blockProcessingParameters.lsuSequencingBounds,
      parameters.drSequencingTimeUpperBound,
      rateLimitManagerO = Some(blockRateLimitManager),
      disableSubmissionChecksForTesting = parameters.disableSubmissionChecksForTesting,
    )
    with DatabaseSequencerIntegration
    with NamedLogging
    with FlagCloseableAsync {

  import BlockSequencer.MemberTraffic

  private val protocolVersion = cryptoApi.protocolVersion

  override protected def batchingParallelism: PositiveInt = parameters.batchingConfig.parallelism

  private def lsuSequencingBounds = blockProcessingParameters.lsuSequencingBounds

  private[sequencer] val pruningQueue = new SimpleExecutionQueue(
    "block-sequencer-pruning-queue",
    futureSupervisor,
    timeouts,
    loggerFactory,
    crashOnFailure = parameters.exitOnFatalFailures,
  )
  private val sequencerPruningPromises = TrieMap[CantonTimestamp, Promise[Unit]]()

  // We use this promise on an LSU successor sequencer to wait until the traffic data
  // has been transferred from the predecessor and is available for use.
  private val lsuTrafficInitialized: PromiseUnlessShutdown[Unit] =
    TraceContext.withNewTraceContext("lsu-successor-traffic-initialized") {
      implicit tc: TraceContext =>
        PromiseUnlessShutdown
          .supervised[Unit]("lsu-successor-traffic-initialized", futureSupervisor)
    }
  // If the lower bound is not set (this sequencer is not an LSU successor),
  // we don't need to wait for traffic initialization.
  lsuSequencingBounds match {
    case None =>
      logger.info(
        s"Sequencer $sequencerId is not an LSU successor; traffic data initialization is not required."
      )(TraceContext.empty)
      lsuTrafficInitialized.success(UnlessShutdown.unit)
    case Some(lsuSequencingBounds) =>
      // check that traffic control is enabled in the current topology
      implicit val traceContext: TraceContext = TraceContext.createNew(
        "block-sequencer-lsu-traffic-control-check"
      )
      val checkLsuTrafficInitializedFUS = for {
        snapshot <- cryptoApi.ipsSnapshot(lsuSequencingBounds.upgradeTime)
        trafficControlParametersO <- snapshot.trafficControlParameters(protocolVersion)
        trafficPurchasedInitialized <- trafficPurchasedStore.getInitialTimestamp
      } yield {
        (trafficControlParametersO, trafficPurchasedInitialized) match {
          case (Some(_), None) =>
            logger.info(
              s"Sequencer $sequencerId is an LSU successor with traffic control enabled; awaiting traffic data initialization."
            )
          case (None, _) =>
            logger.info(
              s"Sequencer $sequencerId is an LSU successor with traffic control disabled; traffic data initialization is not required."
            )
            lsuTrafficInitialized.success(UnlessShutdown.unit)
            ()
          case (Some(_), Some(_)) =>
            logger.info(
              s"Sequencer $sequencerId is an LSU successor and traffic data has already been initialized."
            )
            lsuTrafficInitialized.success(UnlessShutdown.unit)
            ()
        }
      }

      doNotAwaitUnlessShutdown(
        checkLsuTrafficInitializedFUS,
        s"Failure during traffic initialization check for LSU successor sequencer",
      )
  }

  override lazy val rateLimitManager: Option[SequencerRateLimitManager] = Some(
    blockRateLimitManager
  )

  private val trafficPurchasedSubmissionHandler =
    new TrafficPurchasedSubmissionHandler(clock, loggerFactory)

  private val postProcessingLock = new AtomicReference[Future[Unit]](Future.unit)
  override def applyPostProcessingLockForTesting(
      continueAfter: scala.concurrent.Future[Unit]
  ): Unit =
    postProcessingLock.set(continueAfter)

  override protected def resetWatermarkTo: SequencerWriter.ResetWatermark =
    lsuSequencingBounds match {
      case Some(lsuSequencingBounds) =>
        SequencerWriter.ResetWatermarkToTimestamp(
          stateManager.getPersistenceHeadState.block.lastTs
            .max(lsuSequencingBounds.lowerBoundSequencingTimeExclusive)
        )

      case None =>
        SequencerWriter.ResetWatermarkToTimestamp(
          stateManager.getPersistenceHeadState.block.lastTs
        )
    }

  private val circuitBreaker = BlockSequencerCircuitBreaker(
    blockSequencerConfig.circuitBreaker,
    clock,
    metrics,
    materializer,
    loggerFactory,
  )
  private val throughputCap =
    new BlockSequencerThroughputCap(
      blockSequencerConfig.throughputCap,
      clock,
      materializer.system.scheduler,
      metrics,
      timeouts,
      loggerFactory,
    )

  private[sequencer] val announcedLsu: AtomicReference[Option[AnnouncedLsu]] =
    new AtomicReference(None)

  // The latest processed LsuSequencerConnectionSuccessor for this sequencer
  private val latestLsuSequencerConnectionSuccessorSerial: AtomicInteger = new AtomicInteger(0)

  private val (killSwitchF, done) = {
    val headState = stateManager.getPersistenceHeadState
    noTracingLogger.info(s"Subscribing to block source from ${headState.block.height + 1}")

    val updateGenerator = new BlockUpdateGeneratorImpl(
      cryptoApi,
      sequencerId,
      blockRateLimitManager,
      drSequencingTimeUpperBound = parameters.drSequencingTimeUpperBound,
      getAnnouncedLsu = announcedLsu.get(),
      consistencyChecks = parameters.enableAdditionalConsistencyChecks,
      parameters = blockProcessingParameters,
      metrics = metrics,
      memberValidator = memberValidator,
      loggerFactory,
    )(CloseContext(cryptoApi), tracer)

    implicit val traceContext: TraceContext =
      TraceContext.createNew("block-sequencer-driver-source")

    val pauseAtUpgradeTimeUntilLsuTrafficInitialized =
      lsuSequencingBounds.fold(Flow[Traced[RawLedgerBlock]]) { lsuSequencingBounds =>
        PekkoUtil.mapAsyncAndDrainUS(Flow[Traced[RawLedgerBlock]], 1) {
          case block
              if block.value.baseSequencingTimeMicrosFromEpoch > lsuSequencingBounds.upgradeTime.toMicros =>
            lsuTrafficInitialized.futureUS.map(_ => block)
          case block =>
            FutureUnlessShutdown.pure(block)
        }
      }

    val blockOrdererSource = {
      val step1 = Source
        .futureSource(runtimeReady.unwrap.map {
          case UnlessShutdown.AbortedDueToShutdown =>
            noTracingLogger.debug("Not initiating subscription to block source due to shutdown")
            Source.empty.viaMat(KillSwitches.single)(Keep.right)
          case UnlessShutdown.Outcome(_) =>
            noTracingLogger.debug("Subscribing to block source")
            blockOrderer.subscribe()
        })
        .via(pauseAtUpgradeTimeUntilLsuTrafficInitialized)
        // Explicit async to make sure that the block processing runs in parallel with the block retrieval
        .async

      val step2 =
        if (parameters.enableTestingFeatures)
          // If necessary apply post-processing lock for testing
          step1.mapAsync(parallelism = 1)(x => postProcessingLock.get().map(_ => x))
        else step1

      step2
        .map(updateGenerator.extractBlockEvents)
        .wireTap { update =>
          throughputCap.addBlockUpdate(update.value)
        }
        .async
        .via(stateManager.processBlock(updateGenerator))
        .async
        .via(stateManager.applyBlockUpdate(this))
        .wireTap { lastTs =>
          circuitBreaker.registerLastBlockTimestamp(lastTs)
        }
    }
    PekkoUtil.runSupervised(
      blockOrdererSource.toMat(Sink.ignore)(Keep.both),
      errorLogMessagePrefix = "Fatally failed to handle state changes",
    )
  }

  done.onComplete {
    case Success(_) => noTracingLogger.debug("Sequencer flow has shutdown")
    case Failure(ex) =>
      if (parameters.exitOnFatalFailures)
        FatalError.exitOnFatalError("Sequencer flow has failed", ex, logger)(TraceContext.empty)
      else
        noTracingLogger.error("Sequencer flow has failed", ex)
  }

  private def validateMaxSequencingTime(
      submission: SubmissionRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CantonBaseError, Unit] =
    for {
      estimatedSequencingTimestampO <- EitherT.right(sequencingTime)
      estimatedSequencingTimestamp = estimatedSequencingTimestampO.getOrElse(clock.now)
      _ = logger.debug(
        s"Estimated sequencing time $estimatedSequencingTimestamp for submission with id ${submission.messageId}"
      )
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        submission.maxSequencingTime > estimatedSequencingTimestamp,
        ExceededMaxSequencingTime.Error(
          estimatedSequencingTimestamp,
          submission.maxSequencingTime,
          s"Estimation for message id ${submission.messageId}",
        ),
      )
      _ <- submission.aggregationRule.traverse_ { _ =>
        // We can't easily use snapshot(topologyTimestamp), because the effective last snapshot transaction
        // visible in the BlockSequencer can be behind the topologyTimestamp and tracking that there's an
        // intermediate topology change is impossible here (will need to communicate with the BlockUpdateGenerator).
        // If topologyTimestamp happens to be ahead of current topology's timestamp we grab the latter
        // to prevent a deadlock.
        val topologyTimestamp = cryptoApi.approximateTimestamp
        for {
          snapshot <- EitherT.right(cryptoApi.snapshot(topologyTimestamp))
          synchronizerParameters <- EitherT(
            snapshot.ipsSnapshot.findDynamicSynchronizerParameters()
          ).leftMap(error =>
            SequencerErrors.Internal(
              s"Could not fetch dynamic synchronizer parameters: $error"
            ): CantonBaseError
          )
          // an upper bound beyond the timestamp range allows every max sequencing time
          maxSequencingTimeUpperBoundO = estimatedSequencingTimestamp
            .safeAdd(synchronizerParameters.parameters.sequencerAggregateSubmissionTimeout.duration)
            .toOption
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            maxSequencingTimeUpperBoundO.forall(submission.maxSequencingTime < _),
            SequencerErrors.MaxSequencingTimeTooFar(
              s"Max sequencing time ${submission.maxSequencingTime} for submission with id ${submission.messageId} is too far in the future, currently bounded at ${maxSequencingTimeUpperBoundO
                  .getOrElse(CantonTimestamp.MaxValue)}"
            ): CantonBaseError,
          )
        } yield ()
      }
    } yield ()

  override def adminServices: Seq[ServerServiceDefinition] = blockOrderer.adminServices

  private def enforceRateLimiting(
      request: SignedSubmissionRequest
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    blockRateLimitManager
      .validateRequestAtSubmissionTime(
        request.content,
        request.timestampOfSigningKey,
        // Use the timestamp of the latest chunk here, such that top ups that happened in an earlier chunk of the
        // current block can be reflected in the traffic state used to validate the request
        {
          val headChunkLastTs = stateManager.getPersistenceHeadState.chunk.lastTs
          lsuSequencingBounds
            .map(_.upgradeTime)
            .getOrElse(headChunkLastTs)
            .max(headChunkLastTs)
        },
        stateManager.getPersistenceHeadState.chunk.latestSequencerEventTimestamp
          .orElse(lsuSequencingBounds.map(_.upgradeTime)),
      )
      .leftMap {
        // If the cost is outdated, we bounce the request with a specific SendAsyncError so the
        // sender has the required information to retry the request with the correct cost
        case notEnoughTraffic: SequencerRateLimitError.AboveTrafficLimit =>
          logger.debug(
            s"Rejecting submission request because not enough traffic is available: $notEnoughTraffic"
          )
          SequencerErrors.TrafficCredit(
            s"Submission was rejected because no traffic is available: $notEnoughTraffic"
          )
        // If the cost is outdated, we bounce the request with a specific SendAsyncError so the
        // sender has the required information to retry the request with the correct cost
        case outdated: SequencerRateLimitError.OutdatedEventCost =>
          logger.debug(
            s"Rejecting submission request because the cost was computed using an outdated topology: $outdated"
          )
          SequencerErrors.OutdatedTrafficCost(
            s"Submission was refused because traffic cost was outdated. Re-submit after having observed the validation timestamp and processed its topology state: $outdated"
          )
        case error =>
          SequencerErrors.SubmissionRequestRefused(
            s"Submission was refused because traffic control validation failed: $error"
          )
      }

  private def enforceThroughputCap(
      submission: SubmissionRequest
  ): EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    EitherT
      .fromEither[FutureUnlessShutdown](
        throughputCap.shouldAllowTransaction(submission.requestType, submission.sender, 0)
      )
      .leftMap { msg =>
        SequencerErrors.Overloaded(
          s"Member ${submission.sender} has reached its throughput cap: $msg"
        )
      }

  /** This method rejects submissions before or at the lower bound of sequencing time. It compares
    * clock.now against the configured sequencingTimeLowerBoundExclusive. It cannot use the time
    * from the head state, because any blocks before sequencingTimeLowerBoundExclusive are filtered
    * out and therefore the time would never advance. The ordering service is expected to lag a bit
    * behind the (synchronized) wall clock, therefore this method does not reject submissions that
    * would be sequenced after sequencingTimeLowerBoundExclusive. It could however pass through
    * submissions that then get dropped, because they end up getting sequenced before
    * sequencingTimeLowerBoundExclusive.
    */
  private def rejectSubmissionsBeforeOrAtSequencingTimeLowerBound()
      : EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] = {
    val currentTime = clock.now

    lsuSequencingBounds.map(_.upgradeTime) match {
      case Some(boundExclusive) =>
        EitherTUtil.condUnitET[FutureUnlessShutdown](
          currentTime > boundExclusive,
          SubmissionRequestRefused(
            s"Cannot submit before or at the lower bound for sequencing time $boundExclusive; time is currently at $currentTime"
          ),
        )

      case None => EitherTUtil.unitUS
    }
  }

  private def validateAggregationAlreadyDelivered(
      submission: SubmissionRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    submission
      .aggregationId(cryptoApi.pureCrypto, protocolVersion)
      .leftMap { err =>
        AggregateSubmissionInvalidRule.apply(
          s"Failed to compute aggregation ID for submission with id ${submission.messageId}: $err"
        )
      }
      .flatMap {
        case Some((aggregationId, _)) =>
          Either.cond(
            // We can check if the aggregation has already been delivered by looking at the head
            // state. If the delivered at is not yet cached (after a crash) we just allow the submission
            // to go through for simplicity.
            !stateManager.getProcessingHeadState.inFlightAggregations.byId
              .get(aggregationId)
              .exists(_.cachedDeliveredAt.exists(_.nonEmpty)),
            (), {
              val str =
                s"Not accepting submission as aggregation ID $aggregationId is already marked as delivered"
              logger.debug(str)
              AggregateSubmissionAlreadySent(str)
            },
          )
        case None => Right(())
      }
      .toEitherT[FutureUnlessShutdown]

  private def rejectSubmissionsIfOverloaded(
      submission: SubmissionRequest
  ): EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    if (circuitBreaker.shouldRejectRequests(submission))
      EitherT.leftT(
        Overloaded("Sequencer can't take requests because it is behind on processing events")
      )
    else EitherTUtil.unitUS

  private def rejectAcknowledgementIfOverloaded()
      : EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    if (circuitBreaker.shouldRejectAcknowledgements)
      EitherT.leftT(
        Overloaded("Sequencer can't take requests because it is behind on processing events")
      )
    else EitherTUtil.unitUS

  override protected def sendAsyncSignedInternal(
      signedSubmission: SignedContent[SubmissionRequest],
      skipLsuChecks: Boolean = false,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CantonBaseError, Unit] = {
    val submission = signedSubmission.content
    val SubmissionRequest(
      sender,
      _,
      batch,
      maxSequencingTime,
      _,
      _,
    ) = submission

    val maybeDelayedProcessingMessage =
      if (lsuTrafficInitialized.isCompleted || skipLsuChecks)
        ""
      else " Traffic is not yet initialized. Handling of submission request might be delayed."

    logger.debug(
      s"Request to send submission with id ${submission.messageId} with max sequencing time $maxSequencingTime from $sender to ${batch.allRecipients}. $maybeDelayedProcessingMessage"
    )
    val validateET: EitherT[FutureUnlessShutdown, CantonBaseError, Unit] =
      if (disableSubmissionChecksForTesting) {
        EitherTUtil.unitUS
      } else {

        for {
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            !parameters.delayRequestsBeforeLsuTrafficInit || skipLsuChecks || lsuTrafficInitialized.isCompleted,
            TrafficControlErrors.LsuTrafficNotInitialized.Error(),
          )
          _ <-
            if (!skipLsuChecks && parameters.delayRequestsBeforeLsuTrafficInit)
              EitherT.right(lsuTrafficInitialized.futureUS)
            else EitherTUtil.unitUS
          _ <-
            if (!skipLsuChecks) rejectSubmissionsBeforeOrAtSequencingTimeLowerBound()
            else EitherTUtil.unitUS
          _ <- enforceThroughputCap(submission)
          _ <- rejectSubmissionsIfOverloaded(submission)
          _ <- validateMaxSequencingTime(submission)
          _ <- validateAggregationAlreadyDelivered(submission)
          approximateSnapshot <- EitherT.liftF(
            cryptoApi.currentSnapshotApproximation
          )
          _ <- SubmissionRequestValidations
            .checkSenderAndRecipientsAreRegistered(
              submission,
              // Using currentSnapshotApproximation due to members registration date
              // expected to be before submission sequencing time
              approximateSnapshot.ipsSnapshot,
            )
            .leftMap(_.toSequencerDeliverError)
          _ <- {
            if (batch.envelopes.isEmpty)
              EitherT.right(FutureUnlessShutdown.unit) // Allow timeproofs
            else checkBeforeUpgradeTime(approximateSnapshot)
          }
          prettyPrinter = parameters.loggingConfig.api.printer
          _ = if (parameters.loggingConfig.eventDetails)
            logger.debug(
              s"Invoking send operation on the ledger with the following protobuf message serialized to bytes ${prettyPrinter
                  .printAdHoc(submission.toProtoVersioned)}"
            )
          _ <- enforceRateLimiting(signedSubmission).leftWiden[CantonBaseError]
        } yield ()
      }

    validateET.flatMap { _ =>
      EitherT(
        futureSupervisor.supervised(
          s"Sending submission request with id ${submission.messageId} from $sender to ${batch.allRecipients}"
        )(blockOrderer.send(signedSubmission).value)
      ).mapK(FutureUnlessShutdown.outcomeK).leftWiden[CantonBaseError]
    }

  }

  private def checkBeforeUpgradeTime(
      snapshot: SynchronizerSnapshotSyncCryptoApi
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, SequencerDeliverError, Unit] =
    for {
      lsu <- EitherT.right(snapshot.ipsSnapshot.announcedLsu())
      sequencingTs = snapshot.ipsSnapshot.timestamp
      errO = lsu.collect {
        case (successor, _) if sequencingTs >= successor.upgradeTime =>
          SequencerErrors.PassedUpgradeTime(
            s"Submission request was refused because the sequencer can no longer accept transactions on " +
              s"${snapshot.psid} as sequencing time of $sequencingTs exceeds the upgrade time of " +
              successor.upgradeTime
          )
      }
      _ <- EitherT.fromEither[FutureUnlessShutdown](errO.toLeft(()))
    } yield ()

  override protected def localSequencerMember: Member = sequencerId

  override protected def acknowledgeSignedInternal(
      signedAcknowledgeRequest: SignedContent[AcknowledgeRequest]
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val req = signedAcknowledgeRequest.content
    logger.debug(s"Request for member ${req.member} to acknowledge timestamp ${req.timestamp}")
    for {
      _ <- EitherTUtil.toFutureUnlessShutdown(
        rejectAcknowledgementIfOverloaded().leftMap(_.toGrpcError)
      )

      waitForAcknowledgementF = stateManager.waitForAcknowledgementToComplete(
        req.member,
        req.timestamp,
      )
      _ <- EitherTUtil.toFutureUnlessShutdown(
        blockOrderer
          .acknowledge(signedAcknowledgeRequest)
          .leftMap(_.toGrpcError)
          .mapK(FutureUnlessShutdown.outcomeK)
      )
      _ <- FutureUnlessShutdown.outcomeF(waitForAcknowledgementF)
    } yield ()
  }

  override def awaitSnapshot(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerError, SequencerSnapshot] = {
    val delay = 1.second
    val waitForBlockContainingTimestamp = EitherT.right(
      Pause(
        logger,
        this,
        maxRetries = (timeouts.default.duration / delay).toInt,
        delay,
        s"$functionFullName($timestamp)",
      )
        .unlessShutdown(
          FutureUnlessShutdown.pure(timestamp <= stateManager.getPersistenceHeadState.block.lastTs),
          DbExceptionRetryPolicy,
        )
    )

    waitForBlockContainingTimestamp.flatMap { foundBlock =>
      if (foundBlock) {
        // if we found a block, now also await for the underlying DatabaseSequencer's snapshot to be ready.
        // since it uses a different, watermark-based mechanism to determine how far in time it has progressed.
        super[DatabaseSequencer].awaitSnapshot(timestamp).flatMap(_ => snapshot(timestamp))
      } else
        EitherT.leftT[FutureUnlessShutdown, SequencerSnapshot](
          BlockNotFound.InvalidTimestamp(timestamp): SequencerError
        )
    }
  }

  override protected def readPayloadsFromTimestampsInternal(timestamps: Seq[CantonTimestamp])(
      implicit traceContext: TraceContext
  ): FutureUnlessShutdown[Map[PayloadId, Batch[ClosedEnvelope]]] =
    // In the block sequencer, payload Ids are sequencing timestamps so we can use that to look up payloads directly
    // We don't load them in the cache though to avoid interfering with optimizations on event delivery to members
    reader.readPayloadsByIdWithoutCacheLoading(timestamps.map(PayloadId(_)))

  private val eventCostCalculator = new EventCostCalculator(loggerFactory)

  override def getTrafficSummaries(timestamps: Seq[CantonTimestamp])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Seq[TrafficSummary]] = {

    val timestampsSet = SortedSet.from(timestamps)
    val headBlock = stateManager.getPersistenceHeadState.block
    val latestSequencedTimestamp = headBlock.lastTs
    val latestSequencerEventTimestamp = headBlock.latestSequencerEventTimestamp.orElse(
      lsuSequencingBounds.map(_.upgradeTime)
    )

    // Get the latest snapshot available by making use of the latestSequencerEventTimestamp in the head state
    // This ensures we can immediately get topology snapshots for events that have been sequenced without
    // waiting for the head topolog snapshot to get updated
    def getSnapshot(timestamp: CantonTimestamp) = SyncCryptoClient
      .getSnapshotForTimestamp(
        cryptoApi,
        timestamp,
        latestSequencerEventTimestamp,
      )
      .map(_.ipsSnapshot)

    // Computes the detailed event cost for a batch at the sequencing timestamp
    def computeDetailedEventCostForBatch(
        batch: Batch[ClosedEnvelope],
        sequencingTime: CantonTimestamp,
    ): EitherT[FutureUnlessShutdown, TrafficControlError, EventCostCalculator.EventCostDetails] = {

      // TODO(i29505): remove once flat fees for broadcasts is implemented
      val groups =
        batch.envelopes.flatMap(_.recipients.allRecipients).collect { case g: GroupRecipient => g }

      for {
        topologySnapshot <- OptionT.liftF(getSnapshot(sequencingTime))
        trafficParams <- OptionT(
          topologySnapshot.trafficControlParameters(protocolVersion)
        )
        groupToMembers <- OptionT.liftF(
          GroupAddressResolver.resolveGroupsToMembers(groups.toSet, topologySnapshot)
        )
        eventCost = eventCostCalculator.computeEventCost(
          batch,
          trafficParams.readVsWriteScalingFactor,
          groupToMembers,
          trafficParams.baseEventCost,
          protocolVersion,
        )
      } yield eventCost
    }
      .toRight(TrafficControlErrors.TrafficControlDisabled.Error())
      .leftWiden[TrafficControlError]

    def buildEnvelopeTrafficSummary(
        eventCostDetails: EventCostCalculator.EventCostDetails,
        sequencingTimestamp: CantonTimestamp,
        synchronizerLimits: SynchronizerLimits,
    ): Seq[EnvelopeTrafficSummary] =
      eventCostDetails.envelopes.toSeq
        .map { case (closedEnvelope, costDetails) =>
          val viewHashes = closedEnvelope
            .toOpenEnvelope(cryptoApi.pureCrypto, synchronizerLimits, protocolVersion)
            .map { openEnvelope =>
              openEnvelope.protocolMessage match {
                // For encrypted view messages, extract the view hash
                case message: EncryptedViewMessage[?] =>
                  message.viewHashes.forgetNE.map(_.unwrap.getCryptographicEvidence)
                case _ => List.empty
              }
            }
            .valueOr { error =>
              logger.warn(
                s"Failed to open envelope to extract view hashes for event at timestamp $sequencingTimestamp. Returning an empty list of view hashes: ${error.message}"
              )
              Seq.empty
            }

          EnvelopeTrafficSummary(
            envelopeTrafficCost = costDetails.finalCost,
            viewHashes = viewHashes,
          )
        }

    def computeSummary(
        batch: Batch[ClosedEnvelope],
        sequencingTimestamp: CantonTimestamp,
    ): EitherT[FutureUnlessShutdown, TrafficControlError, TrafficSummary] =
      for {
        eventCostDetails <- computeDetailedEventCostForBatch(batch, sequencingTimestamp)
      } yield TrafficSummary(
        sequencingTime = Some(sequencingTimestamp.toProtoTimestamp),
        totalTrafficCost = eventCostDetails.eventCost.value,
        envelopes = buildEnvelopeTrafficSummary(
          eventCostDetails,
          sequencingTimestamp,
          cryptoApi.ips.getSynchronizerLimits,
        ),
      )

    for {
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        lsuTrafficInitialized.futureUS.isCompleted,
        TrafficStateNotFound.Error(),
      )

      // Check that the latest timestamp is not above the latest sequenced timestamp
      _ <- timestampsSet.lastOption
        .find(_ > latestSequencedTimestamp)
        .fold(EitherTUtil.unitUS[TrafficControlError])(inTheFuture =>
          EitherT.leftT[FutureUnlessShutdown, Unit](
            TrafficControlErrors.RequestedTimestampInTheFuture.Error(inTheFuture)
          )
        )
        .leftWiden[TrafficControlError]
      eventsMap <- EitherT.liftF(readPayloadsFromTimestampsInternal(timestamps))
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        eventsMap.size === timestampsSet.size,
        TrafficControlErrors.NoEventAtTimestamps.Error(
          timestampsSet.diff(eventsMap.keySet.map(_.unwrap))
        ),
      )
      trafficSummaries <- MonadUtil
        .parTraverseWithLimit(parameters.batchingConfig.parallelism)(
          eventsMap.toSeq
        ) { case (payloadId, batch) =>
          val sequencingTime = payloadId.unwrap
          computeSummary(batch, sequencingTime)
        }
    } yield trafficSummaries
  }

  override def awaitContainingBlockLastTimestamp(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerError, CantonTimestamp] = {
    val delay = 1.second
    EitherT(
      Pause(
        logger,
        this,
        maxRetries = (timeouts.default.duration / delay).toInt,
        delay,
        s"$functionFullName($timestamp)",
      ).unlessShutdown(
        store
          .findBlockContainingTimestamp(timestamp)
          .map(_.lastTs)
          .value,
        DbExceptionRetryPolicy,
      )
    )
  }

  @nowarn("cat=deprecation")
  override def snapshot(
      timestamp: CantonTimestamp
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerError, SequencerSnapshot] =
    // TODO(#12676) Make sure that we don't request a snapshot for a state that was already pruned

    for {
      additionalInfo <- blockOrderer
        .sequencerSnapshotAdditionalInfo(timestamp)
        .mapK(FutureUnlessShutdown.outcomeK)

      implementationSpecificInfo = additionalInfo.map(info =>
        SequencerSnapshot.ImplementationSpecificInfo(
          implementationName = "BlockSequencer",
          info.checkedToByteString,
        )
      )

      topologySnapshot <- EitherT.right(cryptoApi.awaitSnapshot(timestamp))
      parameterChanges <- EitherT.right(
        topologySnapshot.ipsSnapshot.listDynamicSynchronizerParametersChanges()
      )
      maxSequencingTimeBound = SequencerUtils.maxSequencingTimeUpperBoundAt(
        timestamp,
        parameterChanges,
      )
      blockState <- store
        .readStateForBlockContainingTimestamp(timestamp, maxSequencingTimeBound)
      // Look up traffic info at the latest timestamp from the block,
      // because that's where the onboarded sequencer will start reading
      trafficPurchased <- EitherT
        .right[SequencerError](
          trafficPurchasedStore
            .lookupLatestBeforeInclusive(blockState.latestBlock.lastTs)
        )
      trafficConsumed <- EitherT
        .right[SequencerError](
          blockRateLimitManager.trafficConsumedStore
            .lookupLatestBeforeInclusive(blockState.latestBlock.lastTs)
        )

      _ = if (logger.underlying.isDebugEnabled()) {
        logger.debug(
          s"""BlockSequencer data for snapshot for timestamp $timestamp:
             |blockState: $blockState
             |trafficPurchased: $trafficPurchased
             |trafficConsumed: $trafficConsumed
             |implementationSpecificInfo: $implementationSpecificInfo""".stripMargin
        )
      }
      finalSnapshot <- {
        super.snapshot(blockState.latestBlock.lastTs).map { dbsSnapshot =>
          val finalSnapshot = dbsSnapshot.copy(
            latestBlockHeight = blockState.latestBlock.height,
            inFlightAggregations = blockState.inFlightAggregations,
            additional = implementationSpecificInfo,
            trafficPurchased = trafficPurchased,
            trafficConsumed = trafficConsumed,
          )(dbsSnapshot.representativeProtocolVersion)
          finalSnapshot
        }
      }
    } yield {
      logger.trace(
        s"Resulting snapshot for timestamp $timestamp:\n$finalSnapshot"
      )
      finalSnapshot
    }

  private def waitForPruningToComplete(timestamp: CantonTimestamp): (Boolean, Future[Unit]) = {
    val newPromise = Promise[Unit]()
    val (isNew, promise) = sequencerPruningPromises
      .putIfAbsent(timestamp, newPromise)
      .fold((true, newPromise))(oldPromise => (false, oldPromise))
    (isNew, promise.future)
  }

  private def resolveSequencerPruning(timestamp: CantonTimestamp): Unit =
    sequencerPruningPromises.remove(timestamp) foreach { promise => promise.success(()) }

  /** Important: currently both the disable member and the prune functionality on the block
    * sequencer are purely local operations that do not affect other block sequencers that share the
    * same source of events.
    */
  override def prune(requestedTimestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PruningError, String] = {

    val (isNewRequest, pruningF) = waitForPruningToComplete(requestedTimestamp)
    val supervisedPruningF = futureSupervisor.supervised(
      description = s"Waiting for local pruning operation at $requestedTimestamp to complete",
      logLevel = Level.INFO,
    )(pruningF)

    if (isNewRequest)
      for {
        status <- EitherT.right[PruningError](this.pruningStatus)
        _ <- condUnitET[FutureUnlessShutdown](
          requestedTimestamp <= status.safePruningTimestamp,
          UnsafePruningPoint(requestedTimestamp, status.safePruningTimestamp): PruningError,
        )
        msg <- EitherT(
          pruningQueue
            .executeUS(
              for {
                eventsMsg <- store.prune(requestedTimestamp)
                dbsMsgEither <- super[DatabaseSequencer].prune(requestedTimestamp).value
                // The sequencer store saves its lower bound before it deletes anything, so it goes
                // first: if pruning the traffic then fails or is interrupted, reads at or below the
                // bound are rejected. The other way round, rows could be deleted without the
                // bound recording it.
                msgEither <- dbsMsgEither.traverse { dbsMsg =>
                  blockRateLimitManager
                    .prune(requestedTimestamp)
                    .map(trafficMsg =>
                      s"${eventsMsg.replace("0 events and ", "")}\n$dbsMsg\n$trafficMsg"
                    )
                }
              } yield msgEither,
              s"pruning sequencer at $requestedTimestamp",
            )
            .transformOnShutdown(
              Right(s"pruning at $requestedTimestamp canceled because we're shutting down")
            )
        )
        _ = resolveSequencerPruning(requestedTimestamp)
        _ <- EitherT.right(supervisedPruningF).mapK(FutureUnlessShutdown.outcomeK)
      } yield msg
    else
      EitherT.right(
        FutureUnlessShutdown
          .outcomeF(supervisedPruningF)
          .map(_ =>
            s"Pruning at $requestedTimestamp is already happening due to an earlier request"
          )
      )
  }

  override def findPruningTimestamp(index: PositiveInt)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PruningSupportError, Option[CantonTimestamp]] =
    EitherT.leftT[FutureUnlessShutdown, Option[CantonTimestamp]](PruningError.NotSupported)

  override def reportMaxEventAgeMetric(
      oldestEventTimestamp: Option[CantonTimestamp]
  ): Either[PruningSupportError, Unit] = Either.left(PruningError.NotSupported)

  override protected def healthInternal(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SequencerHealthStatus] =
    for {
      ledgerStatus <- FutureUnlessShutdown.outcomeF(blockOrderer.health)
      isStorageActive = storage.isActive
      _ = logger.trace(s"Storage active: ${storage.isActive}")
    } yield {
      if (!ledgerStatus.isActive) SequencerHealthStatus(isActive = false, ledgerStatus.description)
      else
        SequencerHealthStatus(
          isStorageActive,
          if (isStorageActive) None else Some("Can't connect to database"),
        )
    }

  override protected def closeAsync(): Seq[AsyncOrSyncCloseable] = {
    import TraceContext.Implicits.Empty.*
    logger.debug(s"$name sequencer shutting down")
    Seq[AsyncOrSyncCloseable](
      SyncCloseable("lsu-traffic-initialized", lsuTrafficInitialized.shutdown_()),
      SyncCloseable("pruningQueue", pruningQueue.close()),
      SyncCloseable("stateManager.close()", stateManager.close()),
      // The kill switch ensures that we don't process the remaining contents of the queue buffer
      AsyncCloseable(
        "killSwitchF(_.shutdown())",
        killSwitchF.map(_.shutdown()),
        timeouts.shutdownProcessing,
      ),
      SyncCloseable(
        "DatabaseSequencer.onClose()",
        super[DatabaseSequencer].onClosed(),
      ),
      AsyncCloseable("done", done, timeouts.shutdownProcessing), // Close the consumer first
      SyncCloseable("blockOrderer.close()", blockOrderer.close()),
      SyncCloseable("cryptoApi.close()", cryptoApi.close()),
      SyncCloseable("circuitBreaker.close()", circuitBreaker.close()),
      SyncCloseable("throughputCap.close()", throughputCap.close()),
    )
  }

  /** Compute traffic states for the specified members at the provided timestamp.
    * @param requestedMembers
    *   members for which to compute traffic states
    * @param selector
    *   timestamp selector determining at what time the traffic states will be computed
    */
  private def trafficStatesForMembers(
      requestedMembers: Set[Member],
      selector: TimestampSelector,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[Member, Either[String, TrafficState]]] =
    if (requestedMembers.isEmpty) {
      // getStates interprets an empty list of members as "return all members"
      // so we handle it here.
      FutureUnlessShutdown.pure(Map.empty)
    } else {
      val timestampOE: Either[String, Option[CantonTimestamp]] = selector match {
        case ExactTimestamp(timestamp) => Right(Some(timestamp))
        case LastUpdatePerMember => Right(None)
        // For the latest safe timestamp, we use the last timestamp of the latest processed block.
        // Even though it may be more recent than the TrafficConsumed timestamp of individual members,
        // we are sure that nothing has been consumed since then, because by the time we update getHeadState.block.lastTs
        // all traffic has been consumed for that block. This means we can use this timestamp to compute an updated
        // base traffic that will be correct. More precisely, we take the immediate successor such that we include
        // all the changes of that last block.
        case LatestSafe =>
          stateManager.getPersistenceHeadState.block.lastTs.safeImmediateSuccessor.map(successor =>
            Some(
              successor
                /*
                  Just after LSU (before any block is sequenced), we allow querying traffic state at upgrade time.
                  This is safe to do because we know we are past upgrade time and traffic is initialized.
                 */
                .max(lsuSequencingBounds.fold(CantonTimestamp.MinValue)(_.upgradeTime))
            )
          )
        case LatestApproximate =>
          stateManager.getPersistenceHeadState.block.lastTs.safeImmediateSuccessor
            .map(successor => Some(clock.now.max(successor)))
      }
      timestampOE match {
        case Left(err) =>
          ErrorUtil.invalidStateAsyncShutdown(
            s"Cannot determine the timestamp for traffic states with selector $selector: $err"
          )
        case Right(timestampO) =>
          logger.info(s"Using $timestampO to fetch traffic state with selector $selector")

          blockRateLimitManager.getStates(
            requestedMembers,
            timestampO,
            stateManager.getPersistenceHeadState.block.latestSequencerEventTimestamp.orElse(
              lsuSequencingBounds.map(_.upgradeTime)
            ),
            // TODO(#18401) set warnIfApproximate to true and check that we don't get warnings
            // Warn on approximate topology or traffic purchased when getting exact traffic states only (so when selector is not LatestApproximate)
            // selector != LatestApproximate

            // Also don't warn until the sequencer has at least received one event
            // This used to check the ephemeral state for headCounter(sequencerId).exists(_ > Genesis),
            // but because the ephemeral state for the block sequencer didn't actually contain
            // any sequencer counter data anymore, this condition was always false, which made the overall expression
            // for warnIfApproximate false
            warnIfApproximate = false,
          )
      }
    }

  override def setTrafficPurchased(
      member: Member,
      serial: PositiveInt,
      totalTrafficPurchased: NonNegativeLong,
      sequencerClient: SequencerClientSend,
      synchronizerTimeTracker: SynchronizerTimeTracker,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Unit] =
    for {
      latestBalanceO <- EitherT.right(blockRateLimitManager.lastKnownBalanceFor(member))
      maxSerialO = latestBalanceO.map(_.serial)
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        maxSerialO.forall(_ < serial),
        TrafficControlErrors.TrafficControlSerialTooLow.Error(
          s"The provided serial value $serial is too low. Latest serial used by this member is $maxSerialO"
        ),
      )
      registeredMemberO <- EitherT.liftF(dbSequencerStore.lookupMember(member))
      // Traffic can only be pre-purchased for a member that is not yet registered from PV37 onwards:
      // below that, an `Onboarding` member cannot be represented in the v30 sequencer snapshot and would
      // be silently turned into a disabled member when onboarding a new sequencer.
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        registeredMemberO.isDefined || TrafficPurchasedManager.isPrePurchaseSupported(
          protocolVersion
        ),
        TrafficControlErrors.TrafficPurchasedRequestAsyncSendFailed
          .Error(
            s"""Traffic was purchased for a member that is not registered on the synchronizer, " +
               |which is only supported from protocol version 37 onwards.""".stripMargin
          ): TrafficControlError,
      )
      isActive = registeredMemberO.exists(_.status === MemberLifeCycleStatus.Active)
      _ <- trafficPurchasedSubmissionHandler.sendTrafficPurchasedRequest(
        member,
        isActive,
        serial,
        totalTrafficPurchased,
        sequencerClient,
        synchronizerTimeTracker,
        cryptoApi,
      )
    } yield ()

  override def trafficStatus(
      requestedMembers: Seq[Member],
      selector: TimestampSelector,
      includeOnboardingMembers: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, SequencerTrafficStatus] =
    for {
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        lsuTrafficInitialized.futureUS.isCompleted,
        TrafficControlErrors.LsuTrafficNotInitialized.Error(),
      )
      trafficState <- selector match {
        case ExactTimestamp(timestamp) =>
          trafficStatesExactlyAt(timestamp, requestedMembers.toSet, includeOnboardingMembers)
        case _ =>
          latestTrafficStates(requestedMembers.toSet, selector, includeOnboardingMembers)
      }
    } yield SequencerTrafficStatus(trafficState)

  @nowarn("cat=deprecation")
  private def latestTrafficStates(
      requested: Set[Member],
      selector: TimestampSelector,
      includeOnboardingMembers: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Map[Member, Either[String, TrafficState]]] =
    for {
      topologySnapshot <- EitherT.right[TrafficControlError](cryptoApi.currentSnapshotApproximation)
      known <- EitherT.right[TrafficControlError](topologySnapshot.ipsSnapshot.knownMembers())
      // Members that traffic was purchased for ahead of their registration are not known in
      // topology yet. They are only looked up on request, and not when all requested members are
      // known, so that polling the state of known members does not query the database.
      onboarding <- EitherT.right[TrafficControlError](
        if (includeOnboardingMembers && !(requested.nonEmpty && requested.subsetOf(known)))
          dbSequencerStore.onboardingMembersAt(topologySnapshot.ipsSnapshot.timestamp)
        else FutureUnlessShutdown.pure(Set.empty[Member])
      )
      eligible = known ++ onboarding
      // If requestedMembers is not set get the traffic states of all eligible members
      members = if (requested.isEmpty) eligible else requested.intersect(eligible)
      states <- EitherT.right[TrafficControlError](trafficStatesForMembers(members, selector))
    } yield states

  /** The traffic state of the members at exactly the given timestamp, read from the stores rather
    * than from the latest in-memory state. Members are those registered (or onboarding) at the
    * timestamp, including disabled ones. A member that is no longer in the topology at the
    * timestamp, e.g. because its synchronizer trust certificate was revoked, is reported as it
    * stood when it last consumed traffic, without extrapolating its base traffic. A member that
    * never consumed is shown with its full base traffic. Sequencers are never returned as they are
    * not subject to traffic.
    *
    * A consumption at `timestamp` is included, whereas a purchase sequenced at `timestamp` only
    * takes effect right after it, so it is not.
    *
    * Fails if the timestamp is beyond what the sequencer has sequenced, at or below the sequencer's
    * pruning lower bound, or before the upgrade time on an LSU successor. A prune saves the lower
    * bound before it deletes any traffic, so the bound is also checked after the reads: a prune
    * that ran meanwhile, failed or was interrupted midway, on any node, keeps rejecting reads.
    * @param requested
    *   members to return, all of them if empty
    */
  private def trafficStatesExactlyAt(
      timestamp: CantonTimestamp,
      requested: Set[Member],
      includeOnboardingMembers: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TrafficControlError,
    Map[Member, Either[String, TrafficState]],
  ] =
    for {
      lastEventTimestampO <- lastSequencerEventTimestampForTrafficRead(timestamp)
      _ <- checkTrafficNotPruned(timestamp)
      snapshot <- awaitTrafficReadSnapshot(timestamp, lastEventTimestampO)
      states <- readTrafficStatesAt(
        timestamp,
        requested,
        includeOnboardingMembers,
        lastEventTimestampO,
        snapshot,
      )
      // Check again after reading, because a prune could have happened in the meantime.
      _ <- checkTrafficNotPruned(timestamp)
    } yield states.map { case (member, state) => member -> Right(state) }

  private def lastSequencerEventTimestampForTrafficRead(
      timestamp: CantonTimestamp
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    TrafficControlError,
    Option[CantonTimestamp],
  ] = {
    val upgradeTimeO = lsuSequencingBounds.map(_.upgradeTime)
    for {
      // Traffic is persisted before the block completion is written, so the head block tells up to
      // which timestamp the traffic stores are complete. The last sequencer event timestamp is taken
      // from the same block so that both are consistent.
      headO <- EitherT.right[TrafficControlError](store.readHeadBlockInfo())
      // On an LSU successor the traffic is initialized at the upgrade time, even while the head
      // block is still before it
      sequencedUntil = (headO.map(_.lastTs).toList ++ upgradeTimeO.toList).maxOption
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        sequencedUntil.exists(_ >= timestamp),
        TrafficControlErrors.RequestedTimestampInTheFuture.Error(timestamp): TrafficControlError,
      )
    } yield headO.flatMap(_.latestSequencerEventTimestamp).orElse(upgradeTimeO)
  }

  private def checkTrafficNotPruned(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Unit] =
    for {
      lowerBoundO <- EitherT.right[TrafficControlError](dbSequencerStore.fetchLowerBound())
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        lowerBoundO.forall { case (lowerBound, _) => timestamp > lowerBound } &&
          lsuSequencingBounds.forall(timestamp >= _.upgradeTime),
        TrafficControlErrors.RequestedTimestampPruned.Error(timestamp): TrafficControlError,
      )
    } yield ()

  private def awaitTrafficReadSnapshot(
      timestamp: CantonTimestamp,
      lastEventTimestampO: Option[CantonTimestamp],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, TopologySnapshot] =
    EitherT.right {
      for {
        snapshot <-
          SyncCryptoClient.getSnapshotForTimestamp(cryptoApi, timestamp, lastEventTimestampO)
        _ <- lastEventTimestampO.fold(FutureUnlessShutdown.unit)(
          blockRateLimitManager.trafficPurchasedManager.awaitUpdatesUntil
        )
      } yield snapshot.ipsSnapshot
    }

  private def readTrafficStatesAt(
      timestamp: CantonTimestamp,
      requested: Set[Member],
      includeOnboardingMembers: Boolean,
      lastEventTimestampO: Option[CantonTimestamp],
      snapshot: TopologySnapshot,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficControlError, Map[Member, TrafficState]] =
    EitherT {
      for {
        trafficParametersO <- snapshot.trafficControlParameters(protocolVersion)
        // A targeted request only looks at the members it asks for, without all acknowledgements
        status <-
          if (requested.isEmpty) dbSequencerStore.status(timestamp)
          else dbSequencerStore.statusOfMembers(timestamp, requested)
        eligible = status.registeredMembers ++
          (if (includeOnboardingMembers) status.unregisteredMembers else Set())
        // Sequencers are not subject to traffic
        members = (if (requested.isEmpty) eligible else requested.intersect(eligible)).filter {
          case SequencerId(_) => false
          case _ => true
        }
        membersKnownInTopology <- snapshot.areMembersKnown(members)
        traffic <-
          if (requested.isEmpty)
            readAllTrafficAt(timestamp, members).map(_.asRight[TrafficControlError])
          else readTrafficForMembersAt(timestamp, members, lastEventTimestampO)
      } yield traffic.map { records =>
        records.map { case MemberTraffic(member, consumedO, purchasedO) =>
          val consumed =
            consumedO.getOrElse(TrafficConsumed.init(member, CantonTimestamp.MinValue))
          val consumedAtTimestamp =
            if (
              BlockSequencer.shouldExtrapolateBaseTraffic(
                consumedO,
                membersKnownInTopology.contains(member),
                timestamp,
              )
            )
              trafficParametersO.fold(consumed)(consumed.updateTimestamp(timestamp, _, logger))
            else consumed
          member -> consumedAtTimestamp.toTrafficState(purchasedO)
        }.toMap
      }
    }

  private def readAllTrafficAt(
      timestamp: CantonTimestamp,
      members: Set[Member],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Seq[MemberTraffic]] =
    if (members.isEmpty) FutureUnlessShutdown.pure(Seq.empty)
    else
      for {
        consumed <- blockRateLimitManager.trafficConsumedStore
          .lookupLatestBeforeInclusive(timestamp)
          .map(_.map(tc => tc.member -> tc).toMap)
        // Purchases take effect strictly after their sequencing timestamp. The caller's final
        // pruning check rejects purchases that were pruned while reading.
        purchased <- timestamp.safeImmediatePredecessor.toOption
          .fold(FutureUnlessShutdown.pure(Map.empty[Member, TrafficPurchased])) { bound =>
            blockRateLimitManager.trafficPurchasedManager.store
              .lookupLatestBeforeInclusive(bound)
              .map(_.map(tp => tp.member -> tp).toMap)
          }
      } yield members.toList.map(member =>
        MemberTraffic(member, consumed.get(member), purchased.get(member))
      )

  private def readTrafficForMembersAt(
      timestamp: CantonTimestamp,
      members: Set[Member],
      lastEventTimestampO: Option[CantonTimestamp],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[TrafficControlError, Seq[MemberTraffic]]] =
    MonadUtil
      .parTraverseWithLimit(parameters.batchingConfig.parallelism)(members.toList) { member =>
        for {
          consumedO <- EitherT.right[TrafficControlError](
            blockRateLimitManager.trafficConsumedStore
              .lookupLatestBeforeInclusiveForMember(member, timestamp)
          )
          purchasedO <- blockRateLimitManager.trafficPurchasedManager
            .getTrafficPurchasedAt(member, timestamp, lastEventTimestampO)
            .leftMap { case TrafficPurchasedManager.TrafficPurchasedAlreadyPruned(_, _) =>
              TrafficControlErrors.RequestedTimestampPruned.Error(
                timestamp
              ): TrafficControlError
            }
        } yield MemberTraffic(member, consumedO, purchasedO)
      }
      .value

  override def getTrafficStateAt(member: Member, timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerRateLimitError.TrafficNotFound, Option[
    TrafficState
  ]] = for {
    _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
      lsuTrafficInitialized.futureUS.isCompleted,
      SequencerRateLimitError.TrafficNotFound(
        member
      ),
    )
    latestSequencerEventTimestamp =
      stateManager.getPersistenceHeadState.block.latestSequencerEventTimestamp.orElse(
        lsuSequencingBounds.map(_.upgradeTime)
      )
    result <- blockRateLimitManager.getTrafficStateForMemberAt(
      member,
      // In a disaster recovery PN may request an earlier timestamp than the first available
      // on the recovery synchronizer (at upgradeTime)
      timestamp.max(lsuSequencingBounds.map(_.upgradeTime).getOrElse(CantonTimestamp.MinValue)),
      latestSequencerEventTimestamp,
    )
  } yield result

  override def sequencingTime(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    blockOrderer.sequencingTime

  override private[canton] def orderer: Some[BlockOrderer] = Some(blockOrderer)

  override private[sequencer] def backgroundWriterHealth: Option[HealthComponent] = Some(
    stateManager.asyncWriterHealth
  )

  override private[sequencer] def updateLsuSuccessor(
      successor: SynchronizerSuccessor,
      announcementEffectiveTime: EffectiveTime,
      isReplace: Boolean,
  )(implicit traceContext: TraceContext): Unit = {
    if (isReplace) {
      // no contact to successor yet
      metrics.setLsuContactSuccessorStatus(0, successor.psid)

      announcedLsu.set(
        Some(AnnouncedLsu(successor, announcementEffectiveTime, loggerFactory))
      )
    } else {
      metrics.setLsuContactSuccessorStatus(-1, successor.psid)
      announcedLsu.set(None)
    }

    super.updateLsuSuccessor(successor, announcementEffectiveTime, isReplace = isReplace)
  }

  override def handleLsuSequencerConnectionSuccessor(
      successor: TopologyTransaction[TopologyChangeOp, LsuSequencerConnectionSuccessor]
  )(implicit
      traceContext: TraceContext
  ): Unit = {
    /*
    Attempt to contact the sequencer successor. The goal is to detect mistakes in the announcement early.
    Will retry until one of the following is true:

    - success
    - LSU is cancelled
    - LSU is replaced
    - sequencer announcement is subsumed by another one (with higher serial)
     */

    val successorPsid = successor.mapping.successorPsid

    /* Transforms the response of the service.
     * @return
     *   A Left if another attempt should be done, a Right if no further attempt should be done.
     */
    def handleResponse(
        response: Either[SequencerConnectClient.Error, SynchronizerClientBootstrapInfo]
    ): Either[String, Unit] = response match {
      case Left(error) =>
        val abortReasonO = announcedLsu.get() match {
          case Some(currentlyAnnouncedLsuSuccessor)
              if currentlyAnnouncedLsuSuccessor.successor.psid =!= successorPsid =>
            Some(
              s"successor changed from $successorPsid to ${currentlyAnnouncedLsuSuccessor.successor.psid}"
            )

          case None => Some("no lsu ongoing")

          case _ =>
            val l = latestLsuSequencerConnectionSuccessorSerial.get()

            Option.when(l > successor.serial.unwrap)(
              s"sequencer successor announcement with serial ${successor.serial.unwrap} is subsumed by the one with serial $l"
            )
        }

        abortReasonO match {
          case None => // continue
            error.message.asLeft[Unit]

          case Some(abortReason) =>
            logger.info(
              s"Abort contacting sequencer successor on ${successorPsid.suffix}. Reason: $abortReason."
            )
            metrics.setLsuContactSuccessorStatus(-1, successorPsid)
            ().asRight[String]
        }

      case Right(bootstrapInfo) =>
        if (bootstrapInfo.psid.opaque =!= successorPsid) {
          logger.warn(
            s"Error when contacting successor: expecting psid to be $successorPsid but found ${bootstrapInfo.psid}"
          )
        } else if (bootstrapInfo.sequencerId =!= successor.mapping.sequencerId) {
          logger.warn(
            s"Error when contacting successor: expecting sequencer id to be ${successor.mapping.sequencerId} but found ${bootstrapInfo.sequencerId}"
          )
        } else {
          logger.info(
            s"Successfully contacted sequencer successor on ${successorPsid.suffix}."
          )
          metrics.setLsuContactSuccessorStatus(1, successorPsid)
        }

        // Always return a right to stop retries (on successor or fatal errors)
        ().asRight[String]
    }

    def performContact(): FutureUnlessShutdown[Either[String, Unit]] =
      new GrpcSequencerConnectClient(
        sequencerId,
        sequencerConnection = successor.mapping.connection
          .into[GrpcSequencerConnection]
          .withFieldConst(_.sequencerId, Some(sequencerId))
          .withFieldConst(_.sequencerAlias, SequencerAlias.tryCreate("successor"))
          .transform,
        synchronizerIdentifier = successorPsid.toProtoPrimitive,
        timeouts,
        ClientChannelParams.Default,
        loggerFactory,
      ).getSynchronizerClientBootstrapInfo().value.map(handleResponse)

    if (successor.mapping.sequencerId === sequencerId) {
      latestLsuSequencerConnectionSuccessorSerial.updateAndGet(_.max(successor.serial.unwrap))

      successor.operation match {
        case TopologyChangeOp.Replace =>
          logger.info(
            s"Starting attempts to contact sequencer successor on ${successorPsid.suffix} using ${successor.mapping.connection}."
          )

          val retryPolicy: Backoff = Backoff.fromConfig(
            logger = logger,
            hasSynchronizeWithClosing = this,
            config = parameters.lsuConfig.contactSuccessorRetry,
            operationName = s"contact-successor-${successorPsid.suffix}",
            retryLogLevel = Some(Level.INFO),
          )

          FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
            retryPolicy.unlessShutdown(performContact(), retryable = AllExceptionRetryPolicy),
            s"contact-successor-${successorPsid.suffix}",
          )

        case TopologyChangeOp.Remove =>
          metrics.setLsuContactSuccessorStatus(-1, successorPsid)
      }
    } else ()
  }

  override def getLsuTrafficControlState(trafficTsOverride: Option[CantonTimestamp] = None)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CantonBaseError, LsuTrafficState] =
    for {
      ts <- trafficTsOverride match {
        case Some(trafficTsOverride) =>
          EitherT.pure[FutureUnlessShutdown, CantonBaseError](trafficTsOverride)
        case None =>
          // Read upgrade time from LSU
          EitherT
            .fromOption[FutureUnlessShutdown](
              announcedLsu.get().map(_.successor.upgradeTime),
              SequencerError.NoLsuAnnounced
                .Error(cryptoApi.psid, cryptoApi.topologyKnownUntilTimestamp),
            )
            .leftWiden[CantonBaseError]
      }

      trafficStates <- getLsuTrafficControlStateInternal(ts)
    } yield {
      LsuTrafficState(trafficStates)(
        LsuTrafficState.protocolVersionRepresentativeFor(protocolVersion)
      )
    }

  private def getLsuTrafficControlStateInternal(ts: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CantonBaseError, Map[Member, TrafficState]] = {
    logger.info(s"Computing LSU traffic state at $ts")
    for {
      // - Traffic control is enabled
      _ <- EitherT(
        cryptoApi.ips.currentSnapshotApproximation
          .flatMap(_.trafficControlParameters(protocolVersion))
          .map(_.toRight[CantonBaseError](TrafficControlDisabled.Error()))
      )

      // - Basic time check against the wall clock
      _ <- {
        val now = clock.now
        EitherTUtil.condUnitET[FutureUnlessShutdown](
          now >= ts,
          SequencerError.NotAtUpgradeTimeOrBeyond.Error(ts, Some(now)),
        )
      }

      // - Check that sequencer has reached the upgrade time
      latestPersistedBlockTimeO <- EitherT.right[LsuSequencerError](
        // - Traffic states have been persisted (the block completion is written last, after traffic)
        // TODO(##29986): When traffic accounting is made async, we need a different way to determine that
        //  it has become consistent (accounting reached the upgrade time)
        store.readHeadBlockInfo().map(_.map(_.lastTs))
      )
      latestSequencerEventTimestamp =
        stateManager.getPersistenceHeadState.block.latestSequencerEventTimestamp
          .orElse(lsuSequencingBounds.map(_.upgradeTime))
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        latestPersistedBlockTimeO.exists(_ >= ts),
        SequencerError.NotAtUpgradeTimeOrBeyond.Error(
          ts,
          latestPersistedBlockTimeO,
        ),
      )
      // We use the topology snapshot at upgrade time to await the processing of member registrations,
      // so that traffic state doesn't miss any members.
      // Technically this should not be necessary due to the topology freeze around LSU.
      snapshot <- EitherT.right[LsuSequencerError](
        SyncCryptoClient.getSnapshotForTimestamp(
          cryptoApi,
          ts,
          latestSequencerEventTimestamp,
        )
      )
      // Traffic purchased for a member that is not registered yet registers that member when it is
      // processed, so we also await the processing of the traffic purchased entries.
      _ <- EitherT.right[LsuSequencerError](
        latestSequencerEventTimestamp.fold(FutureUnlessShutdown.unit)(
          blockRateLimitManager.trafficPurchasedManager.awaitUpdatesUntil
        )
      )
      // - All checks passed
      // - Get all members present at the upgrade time, with their status at that time
      status <- EitherT.right[LsuSequencerError](dbSequencerStore.status(ts))
      // Registered members are only kept if they are still known in the topology.
      knownRegisteredMembers <- EitherT.right[LsuSequencerError](
        snapshot.ipsSnapshot.areMembersKnown(status.registeredMembers)
      )
      // Members for which traffic was purchased before their registration are not part of the
      // topology yet, so they are all kept. This does not depend on whether the member has been
      // disabled, as that is local to this sequencer whereas the traffic purchased is not.
      allKnownMembers = knownRegisteredMembers ++ status.unregisteredMembers
      // - Get traffic states at the upgrade time for all members
      consumedRecordsPerMember <- EitherT.right[LsuSequencerError](
        ts.safeImmediatePredecessor
          .map(before =>
            blockRateLimitManager.trafficConsumedStore.lookupLatestBeforeInclusive(before)
          )
          // nothing lies before `MinValue`
          .getOrElse(FutureUnlessShutdown.pure(Seq.empty))
          .map(_.map(tc => tc.member -> tc).toMap)
      )
      // TODO(#29997): This doesn't scale to millions of traffic accounts, need a batch method or a different approach
      trafficStates <-
        MonadUtil
          .parTraverseWithLimit(parameters.batchingConfig.parallelism)(allKnownMembers.toList) {
            member =>
              val trafficConsumedO = consumedRecordsPerMember.get(member)
              val trafficPurchasedET =
                blockRateLimitManager.trafficPurchasedManager.getTrafficPurchasedAt(
                  member,
                  ts,
                  latestSequencerEventTimestamp.orElse(lsuSequencingBounds.map(_.upgradeTime)),
                )
              trafficPurchasedET.map { trafficPurchasedO =>
                member -> trafficConsumedO
                  .getOrElse(TrafficConsumed.init(member, CantonTimestamp.MinValue))
                  .toTrafficState(trafficPurchasedO)
              }
          }
          .leftMap(error =>
            SequencerError.LsuTrafficNotFound.Error(
              s"Failed to get traffic states for all members at upgrade time: $error"
            ): CantonBaseError
          )
          .map(_.toMap)
      _ = {
        if (logger.underlying.isDebugEnabled) {
          logger.debug("Traffic states at LSU time for all members:")
          trafficStates.foreach { case (member, trafficState) =>
            logger.debug(s"\t- $member: $trafficState")
          }
        }
      }
    } yield trafficStates
  }

  private val runningSetLsuTraffic =
    new AtomicReference[
      Option[(LsuTrafficState, PromiseUnlessShutdown[Either[CantonBaseError, Unit]])]
    ](None)
  override def setLsuTrafficControlState(
      state: LsuTrafficState
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, CantonBaseError, Unit] = {
    val promise = PromiseUnlessShutdown.unsupervised[Either[CantonBaseError, Unit]]()
    val currentPromiseO = runningSetLsuTraffic.compareAndExchange(None, Some(state -> promise))
    currentPromiseO match {
      case Some((otherState, otherPromise)) =>
        if (otherState === state) {
          EitherT(otherPromise.futureUS)
        } else {
          EitherT.leftT[FutureUnlessShutdown, Unit](
            InvalidTrafficState.Error(
              "A concurrent call to setLsuTrafficControlState with a different state is not supported."
            )
          )
        }
      case None =>
        val resultET: EitherT[FutureUnlessShutdown, CantonBaseError, Unit] = for {
          // - Check that there's an LSU predecessor
          upgradeTime <- EitherT
            .fromOption[FutureUnlessShutdown](
              lsuSequencingBounds.map(_.upgradeTime),
              MissingSynchronizerPredecessor.Error(cryptoApi.psid, sequencerId),
            )
            .leftWiden[CantonBaseError]
          _ <- EitherT(
            cryptoApi.ips.currentSnapshotApproximation
              .flatMap(
                _.trafficControlParameters(protocolVersion)
              )
              .map(_.toRight(TrafficControlDisabled.Error()))
          )
          // Check if the initialization has already been completed
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            !lsuTrafficInitialized.futureUS.isCompleted,
            LsuTrafficAlreadyInitialized.Error(cryptoApi.psid),
          )
          // - Check that the node has not progressed beyond the upgrade time
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            stateManager.getPersistenceHeadState.block.lastTs <= upgradeTime,
            SequencerPastUpgradeTime.Error(
              cryptoApi.psid,
              stateManager.getPersistenceHeadState.block.lastTs,
              upgradeTime,
            ),
          )

          // Check that all members registered via topology are present in the provided traffic state
          allMembers <- EitherT.right[LsuSequencerError](
            dbSequencerStore.allRegisteredMembers(registeredAtBeforeInclusive = upgradeTime)
          )
          missingMembers = allMembers.diff(state.membersTraffic.keySet)
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            // We expect all members mentioned in topology to have a traffic record.
            // The provided state may contain more members: those that are not registered yet.
            missingMembers.isEmpty,
            InvalidTrafficState.Error(
              s"The provided traffic states must contain traffic state for all members known in topology at the upgrade time $upgradeTime, missing members: $missingMembers"
            ),
          )

          // - Clean up the stores
          _ = logger.debug(s"Clearing existing LSU traffic control state")
          _ <- EitherT.right(blockRateLimitManager.trafficConsumedStore.truncate())
          _ <- EitherT.right(trafficPurchasedStore.truncate())

          // - Set the traffic states for all members provided in 'state'
          _ = logger.debug(s"Setting LSU traffic consumed")
          membersTraffic = state.membersTraffic.toList.sortBy { case (_, state) => state.timestamp }
          _ <- EitherT.right(
            blockRateLimitManager.trafficConsumedStore.store(
              // Traffic consumed can only be stored for registered members. The other members of the
              // provided state had traffic purchased for them on the predecessor before their
              // registration: only their traffic purchased is transferred below, which registers
              // them as onboarding members.
              membersTraffic.collect {
                case (member, trafficState) if allMembers.contains(member) =>
                  val trafficConsumed = trafficState.toTrafficConsumed(member)
                  logger.debug(
                    s"Setting LSU traffic consumed for member $member to $trafficConsumed"
                  )
                  trafficConsumed
              }
            )
          )
          _ <- EitherT.right(
            MonadUtil.parTraverseWithLimit_(parameters.batchingConfig.parallelism)(
              membersTraffic.flatMap { case (member, trafficState) =>
                trafficState.toTrafficPurchased(member).toList
              }
            ) { trafficPurchasedRecord =>
              logger.debug(
                s"Setting LSU traffic purchased for member ${trafficPurchasedRecord.member} to $trafficPurchasedRecord"
              )
              blockRateLimitManager.trafficPurchasedManager.addTrafficPurchased(
                trafficPurchasedRecord
              )
            }
          )
          // The method below normally deletes the data > the passed argument for crash recovery purposes.
          // With CantonTimestamp.MaxValue this will only reset the TrafficConsumedManager's cache.
          _ <- EitherT.right(blockRateLimitManager.resetStateTo(CantonTimestamp.MaxValue))
          _ <- EitherT.right(trafficPurchasedStore.setInitialTimestamp(upgradeTime))
        } yield {
          blockRateLimitManager.trafficPurchasedManager.tick(upgradeTime)
          logger.info(s"LSU traffic control state has been initialized")
          lsuTrafficInitialized.success(UnlessShutdown.unit)
          ()
        }
        resultET.value.onComplete { result =>
          runningSetLsuTraffic.set(None)
          promise.complete(result)
        }
        resultET
    }
  }

  override def getThroughputCap(
      name: String
  ): Option[BlockSequencerConfig.ThroughputCapByMessageTypeConfig] =
    throughputCap.getCap(name)

  override def listThroughputCaps
      : Map[String, BlockSequencerConfig.ThroughputCapByMessageTypeConfig] =
    throughputCap.getCaps

  override def setThroughputCap(
      name: String,
      config: Option[BlockSequencerConfig.ThroughputCapByMessageTypeConfig],
  )(implicit traceContext: TraceContext): Unit = throughputCap.replaceCap(name, config)

  override def performLsuSequencingTest(mediatorGroupRecipient: MediatorGroupRecipient)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, CantonBaseError, Unit] = {

    def sign[A <: HasCryptographicEvidence](
        syncCryptoApi: SynchronizerSnapshotSyncCryptoApi,
        hashPurpose: HashPurpose,
        request: A,
    ): EitherT[FutureUnlessShutdown, ErrorCode.Wrap, SignedContent[A]] =
      RequestSigner(cryptoApi, loggerFactory)
        .signRequest(
          request = request,
          hashPurpose = hashPurpose,
          snapshot = syncCryptoApi,
          signingTimestampOverrides = None,
        )
        .leftMap { err =>
          val message = s"Error signing submission request $err"
          logger.error(message)
          SendAsyncClientError.ErrorCode
            .Wrap(SendAsyncClientError.RequestFailed(message))
        }

    for {
      syncCryptoApi <- EitherT.liftF(cryptoApi.currentSnapshotApproximation)

      _ <- OptionT(syncCryptoApi.ipsSnapshot.mediatorGroup(mediatorGroupRecipient.group)).toRight(
        SendAsyncClientError.ErrorCode
          .Wrap(
            SendAsyncClientError.RequestInvalid(
              s"Mediator group ${mediatorGroupRecipient.group} does not exist at timestamp ${syncCryptoApi.ipsSnapshot.timestamp}"
            )
          )
      )

      content = LsuSequencingTestMessageContent.create(
        psid = cryptoApi.psid,
        sender = sequencerId,
        protocolVersion = protocolVersion,
      )
      signedContent <- sign(syncCryptoApi, HashPurpose.LsuSequencingTestMessageContent, content)

      batch = Batch.of(
        protocolVersion,
        (
          LsuSequencingTestMessage(signedContent.content, signedContent.signature, protocolVersion),
          Recipients.cc(mediatorGroupRecipient),
        ),
      )
      messageId = MessageId(
        String73.tryCreate(
          s"lsu-${UUID.randomUUID()}",
          Some("lsu-sequencing-test"),
        )
      )

      submissionRequest <- SubmissionRequest
        .create(
          sequencerId,
          messageId,
          Batch.closeEnvelopes(batch),
          maxSequencingTime = CantonTimestamp.MaxValue,
          aggregationRule = None,
          submissionCost = None, // sequencer is the sender
          SubmissionRequest.protocolVersionRepresentativeFor(protocolVersion),
        )
        .leftMap(err =>
          SendAsyncClientError.ErrorCode
            .Wrap(SendAsyncClientError.RequestInvalid(s"Unable to get submission request: $err"))
        )
        .toEitherT[FutureUnlessShutdown]

      signedSubmissionRequest <- sign(
        syncCryptoApi,
        HashPurpose.SubmissionRequestSignature,
        submissionRequest,
      )

      _ = logger.info(
        s"Creation of LsuSequencingTestMessage with mediator group $mediatorGroupRecipient and message id $messageId succeeded"
      )

      _ <- sendAsyncSignedInternal(signedSubmissionRequest, skipLsuChecks = true)
    } yield ()
  }
}

object BlockSequencer {
  private final case class MemberTraffic(
      member: Member,
      consumedO: Option[TrafficConsumed],
      purchasedO: Option[TrafficPurchased],
  )

  private[block] def shouldExtrapolateBaseTraffic(
      consumedO: Option[TrafficConsumed],
      memberKnownInTopology: Boolean,
      timestamp: CantonTimestamp,
  ): Boolean =
    consumedO match {
      // A member without consumption gets its full base traffic, even if not yet in topology.
      case None => timestamp > CantonTimestamp.MinValue
      case Some(consumed) if memberKnownInTopology => timestamp > consumed.sequencingTimestamp
      // Once a member leaves topology, its existing base traffic no longer accumulates.
      case Some(_) => false
    }
}
