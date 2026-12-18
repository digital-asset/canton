// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.mediator

import cats.data.EitherT
import cats.implicits.toFoldableOps
import cats.syntax.bifunctor.*
import cats.syntax.eq.*
import cats.syntax.functorFilter.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerSuccessor}
import com.digitalasset.canton.error.MediatorError
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.MetricsHelper
import com.digitalasset.canton.protocol.messages.{
  ProtocolMessage,
  RootHashMessage,
  SerializedRootHashMessagePayload,
}
import com.digitalasset.canton.protocol.{DynamicSynchronizerParametersWithValidity, RequestId}
import com.digitalasset.canton.sequencing.*
import com.digitalasset.canton.sequencing.client.RichSequencerClient
import com.digitalasset.canton.sequencing.handlers.DiscardIgnoredEvents
import com.digitalasset.canton.sequencing.protocol.{
  Batch,
  ClosedEnvelope,
  Deliver,
  DeliverError,
  OpenEnvelope,
  SequencedEvent,
}
import com.digitalasset.canton.store.CursorPrehead.SequencerCounterCursorPrehead
import com.digitalasset.canton.store.SequencedEventStore.OrdinarySequencedEvent
import com.digitalasset.canton.store.{SequencedEventStore, SequencerCounterTrackerStore}
import com.digitalasset.canton.synchronizer.LsuSequencingTestMessageHandler
import com.digitalasset.canton.synchronizer.mediator.Mediator.PruningError
import com.digitalasset.canton.synchronizer.mediator.store.MediatorState
import com.digitalasset.canton.synchronizer.metrics.MediatorMetrics
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker, TimeAwaiter}
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.processing.TopologyTransactionProcessor
import com.digitalasset.canton.topology.{
  MediatorId,
  PhysicalSynchronizerId,
  SynchronizerOutboxHandle,
  SynchronizerTopologyManager,
  TopologyManagerStatus,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.EitherUtil.RichEither
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{
  EitherTUtil,
  ErrorUtil,
  FutureUnlessShutdownUtil,
  FutureUtil,
  MonadUtil,
}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import io.opentelemetry.api.trace.Tracer

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.nowarn
import scala.concurrent.ExecutionContext

/** Responsible for events processing. Reads mediator confirmation requests and confirmation
  * responses from a sequencer and produces ConfirmationResultMessages. For scaling /
  * high-availability, several instances need to be created.
  *
  * ==Crash Recovery==
  *
  * The mediator is crash-fault tolerant: if it crashes before finalizing a request, crash recovery
  * replays that request from the sequenced event store. This is achieved by chaining a
  * [[com.digitalasset.canton.lifecycle.PromiseUnlessShutdown]] (`finalizedPromise`) into the
  * confirmation request event's async processing result. The clean sequencer counter only advances
  * once this promise completes, which happens only after the finalized response is persisted to the
  * DB ([[com.digitalasset.canton.synchronizer.mediator.store.MediatorState.storeFinalized]]).
  *
  * Out-of-order finalization is handled by
  * [[com.digitalasset.canton.sequencing.handlers.CleanSequencerCounterTracker]]'s Peano queue: the
  * clean prehead only advances to the oldest unfinished event's predecessor, regardless of which
  * later events complete first.
  *
  * '''Known limitation''': There is a narrow crash window between persisting the finalized response
  * and confirming the verdict was sequenced. If the mediator crashes after `storeFinalized` but
  * before the verdict send completes, on restart the verdict may not be re-sent (response event
  * replays against an already-finalized DB entry, which no-ops). Impact: participants timeout and
  * treat the transaction as rejected.
  */
private[mediator] class Mediator(
    val mediatorId: MediatorId,
    @VisibleForTesting
    val sequencerClient: RichSequencerClient,
    val topologyClient: SynchronizerTopologyClientWithInit,
    private[canton] val syncCrypto: SynchronizerCryptoClient,
    topologyTransactionProcessor: TopologyTransactionProcessor,
    val topologyManager: SynchronizerTopologyManager,
    val topologyManagerStatus: TopologyManagerStatus,
    val synchronizerOutboxHandle: SynchronizerOutboxHandle,
    val timeTracker: SynchronizerTimeTracker,
    val state: MediatorState,
    private[canton] val sequencerCounterTrackerStore: SequencerCounterTrackerStore,
    sequencedEventStore: SequencedEventStore,
    parameters: MediatorNodeParameters,
    clock: Clock,
    val metrics: MediatorMetrics,
    protected val loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
)(implicit ec: ExecutionContext, tracer: Tracer)
    extends NamedLogging
    with FlagCloseableAsync
    with HasCloseContext {

  val lsuSuccessorAfterUpgradeTime: Mediator.LsuSuccessorLookup =
    new Mediator.LsuSuccessorLookup {
      def getKnownSuccessor(
          at: CantonTimestamp
      )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[SynchronizerSuccessor]] =
        for {
          snapshot <- syncCrypto.ips.awaitSnapshot(at)
          lsuO <- snapshot.announcedLsu()

        } yield lsuO.map { case (successor, _) => successor }

    }

  def psid: PhysicalSynchronizerId = sequencerClient.psid
  def protocolVersion: ProtocolVersion = sequencerClient.protocolVersion

  override protected def timeouts: ProcessingTimeout = parameters.processingTimeouts

  /** In-memory cache of the latest clean prehead timestamp. Seeded from the persisted prehead on
    * startup, then kept in sync by [[onCleanSequencerCounterHandler]]. Allows the [[TimeAwaiter]]
    * to read the current watermark without any DB lookup.
    */
  @VisibleForTesting
  private[canton] val cleanPreheadTimestamp: AtomicReference[CantonTimestamp] =
    new AtomicReference(CantonTimestamp.MinValue)

  /** Watermark for the inspection service: safe to query verdicts with request time <= this value.
    * Driven by the clean sequencer counter prehead, which advances only after every finalized
    * response for requests up to that point has been persisted to the DB (via finalizedPromise).
    */
  private val recordOrderTimeAwaiter: TimeAwaiter = new TimeAwaiter(
    getCurrentKnownTime = () => cleanPreheadTimestamp.get(),
    timeouts = parameters.processingTimeouts,
    loggerFactory = loggerFactory,
  )

  /** Return the current watermark until which verdicts are safe to be served on the API
    */
  def getCurrentWatermark: CantonTimestamp = recordOrderTimeAwaiter.getCurrentKnownTime()

  /** Wait for the watermark to reach the provided timestamp. If it's already reached, returns a
    * None, otherwise, a future that will complete when the watermark reaches the timestamp.
    */
  def awaitWatermark(timestamp: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): Option[FutureUnlessShutdown[Unit]] = recordOrderTimeAwaiter.awaitKnownTimestamp(timestamp)

  private val delayLogger =
    new DelayLogger(
      clock,
      logger,
      parameters.delayLoggingThreshold,
      metrics.sequencerClient.handler.sequencingTimeMetrics,
    )

  private val verdictSender =
    VerdictSender(
      sequencerClient,
      syncCrypto,
      mediatorId,
      parameters.verdictSenderParameters,
      clock,
      loggerFactory,
    )

  private val processor = new ConfirmationRequestAndResponseProcessor(
    mediatorId,
    verdictSender,
    syncCrypto,
    timeTracker,
    state,
    loggerFactory,
    timeouts,
    parameters.batchingConfig,
    futureSupervisor,
  )

  private val deduplicator = MediatorEventDeduplicator.create(
    state,
    verdictSender,
    syncCrypto.ips,
    protocolVersion,
    metrics,
    loggerFactory,
  )

  private val lsuTestSequencingMessageHandler =
    new LsuSequencingTestMessageHandler(metrics, syncCrypto, loggerFactory)

  private val eventsProcessor = new MediatorEventsProcessor(
    topologyTransactionProcessor.createHandler(psid),
    lsuTestSequencingMessageHandler,
    processor,
    deduplicator,
    loggerFactory,
  )

  val stateInspection: MediatorStateInspection = new MediatorStateInspection(state)

  /** Starts the mediator. NOTE: Must only be called at most once on a mediator instance. */
  private[mediator] def start()(implicit
      initializationTraceContext: TraceContext
  ): FutureUnlessShutdown[Unit] = synchronizeWithClosing("start") {
    for {
      preheadO <- sequencerCounterTrackerStore.preheadSequencerCounter
      _ = preheadO.map(_.timestamp).foreach(cleanPreheadTimestamp.set)
      nextTs <- preheadO.fold(FutureUnlessShutdown.pure(CantonTimestamp.MinValue))(prehead =>
        ErrorUtil.invalidStateOnLeftAsyncShutdown(prehead.timestamp.safeImmediateSuccessor)(
          "Cannot determine the time after the prehead"
        )
      )
      _ <- state.deduplicationStore.initialize(nextTs)
      _ <-
        sequencerClient.subscribeTracking(
          sequencerCounterTrackerStore,
          DiscardIgnoredEvents(loggerFactory)(handler),
          timeTracker,
          onCleanHandler = onCleanSequencerCounterHandler,
        )

    } yield ()
  }

  private def onCleanSequencerCounterHandler(
      newTracedPrehead: Traced[SequencerCounterCursorPrehead]
  ): Unit = newTracedPrehead.withTraceContext { implicit traceContext => newPrehead =>
    // Update the in memory clean pre-head
    val newCleanPreheadTimestamp = cleanPreheadTimestamp.updateAndGet {
      /* From the perspective of this handler, it can be called with out-of-order pre-head timestamps
       * due to concurrent future execution, so take the max out of both new and current.
       * See [[com.digitalasset.canton.sequencing.handlers.CleanSequencerCounterTracker]]
       */
      _.max(newPrehead.timestamp)
    }

    logger.debug(
      s"Advanced cached clean prehead timestamp for verdicts watermark to $newCleanPreheadTimestamp (received newPrehead was ${newPrehead.timestamp})"
    )

    // We only need to run this if the prehead was in fact updated to a newer timestamp
    if (newCleanPreheadTimestamp === newPrehead.timestamp) {
      // Advance the in-memory watermark and unblock any inspection service streams waiting on it.
      recordOrderTimeAwaiter.notifyAwaitedFutures(newPrehead.timestamp)
      FutureUtil.doNotAwait(
        synchronizeWithClosing("prune mediator deduplication store")(
          state.deduplicationStore.prune(newPrehead.timestamp)
        ).onShutdown(logger.info("Not pruning the mediator deduplication store due to shutdown")),
        "pruning the mediator deduplication store failed",
      )
    }
  }

  /** Prune all unnecessary data from the mediator state and sequenced events store. Will validate
    * the provided timestamp is before the prehead position of the sequenced events store, meaning
    * that all events up until this point have completed processing and can be safely removed.
    */
  @nowarn("cat=deprecation")
  def prune(
      timestamp: CantonTimestamp
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, PruningError, Unit] =
    for {
      preHeadCounterO <- EitherT
        .right(sequencerCounterTrackerStore.preheadSequencerCounter)
      preHeadTsO = preHeadCounterO.map(_.timestamp)
      cleanTimestamp <- EitherT
        .fromOption[FutureUnlessShutdown](preHeadTsO, PruningError.NoDataAvailableForPruning)
        .leftWiden[PruningError]

      _ <- EitherT
        .cond[FutureUnlessShutdown](
          timestamp <= cleanTimestamp,
          (),
          PruningError.CannotPruneAtTimestamp(timestamp, cleanTimestamp),
        )

      synchronizerParametersChanges <- EitherT
        .right(
          topologyClient
            .awaitSnapshot(timestamp)
            .flatMap(snapshot => snapshot.listDynamicSynchronizerParametersChanges())
        )

      _ <- NonEmpty.from(synchronizerParametersChanges) match {
        case Some(synchronizerParametersChangesNes) =>
          prune(
            pruneAt = timestamp,
            cleanTimestamp = cleanTimestamp,
            synchronizerParametersChanges = synchronizerParametersChangesNes,
          )

        case None =>
          logger.info(
            s"No synchronizer parameters found for pruning at $timestamp. This is likely due to $timestamp being before synchronizer bootstrapping. Will not prune."
          )
          EitherT.pure[FutureUnlessShutdown, PruningError](())
      }

    } yield ()

  private def prune(
      pruneAt: CantonTimestamp,
      cleanTimestamp: CantonTimestamp,
      synchronizerParametersChanges: NonEmpty[Seq[DynamicSynchronizerParametersWithValidity]],
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, PruningError, Unit] = {
    val latestSafePruningTs = Mediator.latestSafePruningTsBefore(
      synchronizerParametersChanges,
      cleanTimestamp,
    )

    for {
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        pruneAt <= latestSafePruningTs,
        PruningError.CannotPruneAtTimestamp(pruneAt, latestSafePruningTs),
      )

      _ = logger.debug(show"Pruning finalized responses up to [$pruneAt]")
      _ <- EitherT.right(state.prune(pruneAt))
      _ = logger.debug(show"Pruning sequenced event up to [$pruneAt]")
      _ <- EitherT.right(sequencedEventStore.prune(pruneAt))

      // After pruning successfully, update the "max-event-age" metric
      // looking up the oldest event (in case prunedAt precedes any events and nothing was pruned).
      oldestEventTimestampO <- EitherT.right(
        stateInspection.findPruningTimestamp(NonNegativeInt.zero)
      )
      _ = MetricsHelper.updateAgeInHoursGauge(clock, metrics.maxEventAge, oldestEventTimestampO)

    } yield ()
  }

  private def handler: UnthrottledApplicationHandler[OrdinaryEnvelopeBox, ClosedEnvelope] =
    new UnthrottledApplicationHandler[OrdinaryEnvelopeBox, ClosedEnvelope] {

      override def name: String = s"mediator-$mediatorId"

      override def subscriptionStartsAt(
          start: SubscriptionStart
      )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
        topologyTransactionProcessor.subscriptionStartsAt(start)

      private def sendMalformedRejection(
          rootHashMessages: Seq[OpenEnvelope[RootHashMessage[SerializedRootHashMessagePayload]]],
          timestamp: CantonTimestamp,
          verdict: MediatorVerdict.MediatorReject,
      )(implicit tc: TraceContext): FutureUnlessShutdown[Unit] = {
        val requestId = RequestId(timestamp)
        for {
          snapshot <- syncCrypto.awaitSnapshot(timestamp)
          synchronizerParameters <- snapshot.ipsSnapshot
            .findDynamicSynchronizerParameters()
            .flatMap(_.toFutureUS(new RuntimeException(_)))

          decisionTime <- synchronizerParameters.decisionTimeForF(timestamp)
          _ <- verdictSender.sendReject(
            requestId,
            None,
            rootHashMessages,
            verdict.toVerdict(protocolVersion),
            decisionTime,
          )
        } yield ()
      }

      override def apply(
          tracedEvents: Traced[Seq[OrdinarySequencedEvent[Batch[ClosedEnvelope]]]]
      ): HandlerResult =
        tracedEvents.withTraceContext { implicit traceContext => events =>
          // update the delay logger using the latest event we've been handed
          events.lastOption.foreach(e => delayLogger.checkForDelay(e))

          val tracedOpenEventsWithRejectionsF = events.map { closedSignedEvent =>
            val closedEvent = closedSignedEvent.signedEvent.content

            val (openEvent, openingErrors) = SequencedEvent.openEnvelopes(closedEvent)(
              protocolVersion,
              syncCrypto.crypto.pureCrypto,
              topologyClient.getSynchronizerLimits,
            )

            val rejectionsF =
              MonadUtil.parTraverseWithLimit_(parameters.batchingConfig.parallelism)(
                openingErrors
              ) { error =>
                val cause =
                  s"Received an envelope at ${closedEvent.timestamp} that cannot be opened. Discarding envelope... Reason: $error"
                val alarm = MediatorError.MalformedMessage.Reject(cause)
                alarm.report()

                val openEnvelopes = openEvent match {
                  case d: Deliver[Batch[OpenEnvelope[ProtocolMessage]] @unchecked] =>
                    d.batch.envelopes
                  case _: DeliverError => Seq.empty
                }
                val rootHashMessages = openEnvelopes.mapFilter(
                  ProtocolMessage.select[RootHashMessage[SerializedRootHashMessagePayload]]
                )

                if (rootHashMessages.nonEmpty) {
                  // In this case, we assume it is a Mediator Confirmation Request message
                  sendMalformedRejection(
                    rootHashMessages,
                    closedEvent.timestamp,
                    MediatorVerdict.MediatorReject(alarm),
                  )
                } else FutureUnlessShutdown.unit
              }

            (
              WithCounter(
                closedSignedEvent.counter,
                Traced(openEvent)(closedSignedEvent.traceContext),
              ),
              rejectionsF,
            )
          }

          val (tracedOpenEvents, rejectionsF) = tracedOpenEventsWithRejectionsF.unzip
          logger.debug(s"Processing ${tracedOpenEvents.size} events for the mediator")

          val result = FutureUnlessShutdownUtil.logOnFailureUnlessShutdown(
            eventsProcessor.handle(tracedOpenEvents),
            "Failed to handle Mediator events",
            closeContext = Some(closeContext),
          )

          rejectionsF.sequence_.flatMap { case () => result }
        }
    }

  override def closeAsync(): Seq[SyncCloseable] =
    Seq(
      SyncCloseable(
        "mediator",
        LifeCycle.close(
          topologyManager,
          topologyTransactionProcessor,
          syncCrypto,
          timeTracker,
          processor,
          sequencerClient,
          topologyClient,
          sequencedEventStore,
          sequencerCounterTrackerStore,
          recordOrderTimeAwaiter,
          state,
        )(logger),
      )
    )
}

private[mediator] object Mediator {

  trait LsuSuccessorLookup {

    /** Returns the known successor to the current physical synchronizer id.
      */
    def getKnownSuccessor(
        at: CantonTimestamp
    )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[SynchronizerSuccessor]]
  }

  sealed trait PruningError {
    def message: String
  }
  object PruningError {

    /** The mediator has not yet processed enough data for any to be available for pruning */
    case object NoDataAvailableForPruning extends PruningError {
      lazy val message: String = "There is no mediator data available for pruning"
    }

    /** The mediator can prune some data but data for the requested timestamp cannot yet be removed
      */
    final case class CannotPruneAtTimestamp(
        requestedTimestamp: CantonTimestamp,
        earliestPruningTimestamp: CantonTimestamp,
    ) extends PruningError {
      override def message: String =
        show"Requested pruning timestamp [$requestedTimestamp] is later than the earliest available pruning timestamp [$earliestPruningTimestamp]"
    }
  }

  /** Returns the latest safe pruning timestamp on behalf of requests governed by the provided
    * synchronizer parameters and relative to the clean timestamp and the timeout determined by the
    * "confirmationResponseTimeout" synchronizer parameter.
    *
    * If no requests can be pending anymore (or "yet" in the case of future parameters), return the
    * most "permissive" safe pruning timestamp consisting of the clean timestamp.
    */
  private[mediator] def latestSafePruningTsForSynchronizerParameters(
      synchronizerParameters: DynamicSynchronizerParametersWithValidity,
      cleanTs: CantonTimestamp,
  ): CantonTimestamp = {
    lazy val timeout = synchronizerParameters.parameters.confirmationResponseTimeout
    // `validFrom` is the lower cap also when `cleanTs - timeout` lies before the timestamp range
    lazy val cappedSafePruningTs = cleanTs
      .safeSubtract(timeout)
      .fold(_ => synchronizerParameters.validFrom, synchronizerParameters.validFrom.max)

    if (cleanTs <= synchronizerParameters.validFrom) // If these parameters apply only to the future
      cleanTs
    else {
      synchronizerParameters.validUntil match {
        case None => cappedSafePruningTs
        case Some(validUntil) =>
          // cleanTs falls within the validity period of the synchronizer parameters
          if (cleanTs <= validUntil) cappedSafePruningTs
          // requests governed by the synchronizer parameters have all been processed completely
          // (a bound beyond the timestamp range is never reached)
          else if (validUntil.safeAdd(timeout).exists(_ <= cleanTs)) cleanTs
          // some pending requests governed by the synchronizer parameters could still time out
          else cappedSafePruningTs
      }
    }
  }

  /** Returns the latest safe pruning ts which is <= cleanTs */
  private[mediator] def latestSafePruningTsBefore(
      allSynchronizerParametersChanges: NonEmpty[Seq[DynamicSynchronizerParametersWithValidity]],
      cleanTs: CantonTimestamp,
  ): CantonTimestamp = allSynchronizerParametersChanges
    .map(latestSafePruningTsForSynchronizerParameters(_, cleanTs))
    .min1
}
