// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.Eval
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.{
  CacheConfigWithTimeout,
  ProcessingTimeout,
  SessionEncryptionKeyCacheConfig,
}
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerPredecessor}
import com.digitalasset.canton.ledger.participant.state.SynchronizerIndex
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, PromiseUnlessShutdownFactory}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.admin.party.{
  FreezingToOnboardingScheduler,
  OnboardingClearanceScheduler,
}
import com.digitalasset.canton.participant.commitment.AcsCommitmentSenderImpl
import com.digitalasset.canton.participant.event.RecordOrderPublisher
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ConnectedSynchronizerMetrics
import com.digitalasset.canton.participant.protocol.*
import com.digitalasset.canton.participant.store.{
  ContractStore,
  ParticipantNodeEphemeralState,
  RequestJournalStore,
  StoredSynchronizerConnectionConfig,
  SyncPersistentState,
}
import com.digitalasset.canton.participant.sync.SynchronizerConnectionsManager.PerformLsuHandler
import com.digitalasset.canton.participant.synchronizer.SynchronizerHandle
import com.digitalasset.canton.participant.util.TimeOfChange
import com.digitalasset.canton.store.*
import com.digitalasset.canton.store.SequencedEventStore.ByTimestamp
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.{RepairCounter, RequestCounter, SequencerCounter}
import org.apache.pekko.stream.Materializer

import scala.concurrent.ExecutionContext

trait SyncEphemeralStateFactory {
  def createFromPersistent(
      persistentState: SyncPersistentState,
      synchronizerHandle: SynchronizerHandle,
      synchronizerCrypto: SynchronizerCryptoClient,
      ledgerApiIndexer: Eval[LedgerApiIndexer],
      contractStore: Eval[ContractStore],
      participantNodeEphemeralState: ParticipantNodeEphemeralState,
      promiseUSFactory: PromiseUnlessShutdownFactory,
      metrics: ConnectedSynchronizerMetrics,
      sessionKeyCacheConfig: SessionEncryptionKeyCacheConfig,
      transparencyCheckCacheConfig: CacheConfigWithTimeout,
      synchronizerConnectionConfig: StoredSynchronizerConnectionConfig,
      onboardingClearanceScheduler: OnboardingClearanceScheduler,
      freezingToOnboardingScheduler: FreezingToOnboardingScheduler,
      participantId: ParticipantId,
      synchronizerLoggerFactory: NamedLoggerFactory,
      performLsu: PerformLsuHandler,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SyncEphemeralState]
}

class SyncEphemeralStateFactoryImpl(
    parameters: ParticipantNodeParameters,
    exitOnFatalFailures: Boolean,
    timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
    clock: Clock,
)(implicit ec: ExecutionContext, mat: Materializer)
    extends SyncEphemeralStateFactory
    with NamedLogging {

  override def createFromPersistent(
      persistentState: SyncPersistentState,
      synchronizerHandle: SynchronizerHandle,
      synchronizerCrypto: SynchronizerCryptoClient,
      ledgerApiIndexer: Eval[LedgerApiIndexer],
      contractStore: Eval[ContractStore],
      participantNodeEphemeralState: ParticipantNodeEphemeralState,
      promiseUSFactory: PromiseUnlessShutdownFactory,
      metrics: ConnectedSynchronizerMetrics,
      sessionKeyCacheConfig: SessionEncryptionKeyCacheConfig,
      transparencyCheckCacheConfig: CacheConfigWithTimeout,
      synchronizerConnectionConfig: StoredSynchronizerConnectionConfig,
      onboardingClearanceScheduler: OnboardingClearanceScheduler,
      freezingToOnboardingScheduler: FreezingToOnboardingScheduler,
      participantId: ParticipantId,
      synchronizerLoggerFactory: NamedLoggerFactory,
      performLsu: PerformLsuHandler,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SyncEphemeralState] =
    for {
      _ <- ledgerApiIndexer.value.ensureNoProcessingForSynchronizer(
        persistentState.synchronizerIdx.synchronizerId
      )
      synchronizerPredecessor = synchronizerConnectionConfig.predecessor
      synchronizerIndex = ledgerApiIndexer.value.ledgerApiStore
        .cleanSynchronizerIndex(persistentState.synchronizerIdx.synchronizerId)
      _ = logger.info(
        s"Computing starting points for ${persistentState.psid} with $synchronizerIndex and predecessor $synchronizerPredecessor"
      )
      startingPoints <- SyncEphemeralStateFactory.startingPoints(
        persistentState.requestJournalStore,
        persistentState.sequencedEventStore,
        synchronizerIndex,
        synchronizerPredecessor,
      )

      acsCommitmentSender = new AcsCommitmentSenderImpl(
        persistentState.acsDigestStore,
        synchronizerCrypto,
        synchronizerHandle.sequencerClient,
        persistentState.acsCommitmentSenderWatermarkStore,
        clock,
        ledgerApiIndexer.map(_.ledgerApiStore.stringInterning),
        metrics.commitments.sender,
        persistentState.psid,
        participantId,
        parameters.acsCommitments.sender,
        timeouts,
        synchronizerLoggerFactory,
      )

      _ <- SyncEphemeralStateFactory.cleanupPersistentState(persistentState, synchronizerIndex)

      /*
        The approximate timestamp is set to the sequenced time of the most recently stored topology transaction.
        Hence, if we use the approximate snapshot after a restart that happens just after processing the LSU
        announcement, then the LSU announcement would be missing from the snapshot. Moreover, in that scenario,
        the node does not process the LSU announcement again.
        Taking the head snapshot ensures that LSU announcement is not missed.
       */
      synchronizerSuccessorO <- synchronizerCrypto.ips.headSnapshot.announcedLsu()
      _ = logger.info(
        s"Initializing the record order publisher with successor $synchronizerSuccessorO"
      )

      recordOrderPublisher = RecordOrderPublisher(
        persistentState.psid,
        synchronizerSuccessorO.map { case (successor, _) => successor },
        initSc = startingPoints.processing.nextSequencerCounter,
        initTimestamp = startingPoints.processing.currentRecordTime,
        ledgerApiIndexer.value,
        metrics.recordOrderPublisher,
        exitOnFatalFailures = exitOnFatalFailures,
        timeouts,
        synchronizerLoggerFactory,
        futureSupervisor,
        clock,
        performLsu,
      )

      // the time tracker, note, must be shutdown in synchronizer as it is using the sequencer client to
      // request time proofs.
      timeTracker = SynchronizerTimeTracker(
        synchronizerConnectionConfig.config.timeTracker,
        clock,
        synchronizerHandle.sequencerClient,
        timeouts,
        synchronizerLoggerFactory,
      )
      _ = synchronizerHandle.topologyClient.setSynchronizerTimeTracker(timeTracker)

      inFlightSubmissionSynchronizerTracker <-
        participantNodeEphemeralState.inFlightSubmissionTracker
          .inFlightSubmissionSynchronizerTracker(
            synchronizerId = persistentState.psid.logical,
            recordOrderPublisher = recordOrderPublisher,
            timeTracker = timeTracker,
            metrics = metrics,
          )
    } yield {
      logger.debug("Created SyncEphemeralState")
      new SyncEphemeralState(
        participantId,
        recordOrderPublisher,
        timeTracker,
        inFlightSubmissionSynchronizerTracker,
        acsCommitmentSender,
        onboardingClearanceScheduler,
        freezingToOnboardingScheduler,
        persistentState,
        ledgerApiIndexer.value,
        contractStore.value,
        promiseUSFactory,
        startingPoints,
        metrics,
        exitOnFatalFailures = exitOnFatalFailures,
        sessionKeyCacheConfig,
        transparencyCheckCacheConfig,
        timeouts,
        synchronizerLoggerFactory,
        futureSupervisor,
        clock,
      )
    }
}

object SyncEphemeralStateFactory {

  /** Returns the starting points for replaying of clean requests and for processing messages.
    * Replaying of clean requests reconstructs the ephemeral state at the point where processing
    * resumes.
    *
    * Processing resumes at the next request after the clean synchronizer Index stored together with
    * the LedgerEnd by the indexer. If no such next request is known, this is immediately after the
    * clean head synchronizer Index's request's timestamp or
    * [[com.digitalasset.canton.participant.protocol.MessageProcessingStartingPoint.default]] if
    * there is no clean synchronizer Index.
    *
    * The starting point for replaying of clean requests starts with the first request (by request
    * counter) whose commit time is after the starting point for processing messages. If there is no
    * such request, the starting point for replaying is the same as the one for processing messages.
    */
  /* Invariants underlying this method:
   *
   * Every request in the request journal has a timestamp for which there exists a corresponding sequenced event
   * unless the timestamp is CantonTimestamp.MinValue.
   * For non-repair requests, this is the sequenced event that contains this request.
   * For repair requests, it can be any sequenced event;
   * if this event happens to be a request, then the repair request has a higher request counter than
   * the request in the sequenced event.
   *
   * We're processing all other types of events (ACS commitments, topology transactions)
   * before we assign the next request counter.
   */
  def startingPoints(
      requestJournalStore: RequestJournalStore,
      sequencedEventStore: SequencedEventStore,
      synchronizerIndexO: Option[SynchronizerIndex],
      synchronizerPredecessor: Option[SynchronizerPredecessor],
  )(implicit
      ec: ExecutionContext,
      loggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[ProcessingStartingPoints] =
    (synchronizerPredecessor, synchronizerIndexO) match {
      case (Some(synchronizerPredecessor), Some(synchronizerIndex)) =>
        if (synchronizerIndex.recordTime > synchronizerPredecessor.upgradeTime) {
          loggingContext.info(
            s"Computing starting points with synchronizer index after upgrade time"
          )
          startingPointsInternal(requestJournalStore, sequencedEventStore, synchronizerIndexO)

        } else {
          /*
         The goal of this comment is to explain what we don't have clean replay.

          A clean replay would mean that the interleaving would have happened as follows:

          ┌──────────────────────────────────────────────────────────────────────┐
          │                                                                      │
          │                                                                      ▼
        request                synchronizer          request                  verdict
         rc=0                      idx                rc=1                     sc=30
         sc=10                                        sc=20
       ──────────────────────────────────────────────────────────────────────────────►

          Since in this branch of the conditional we have synchronizerIndex <= upgradeTime,
          it would mean that request time of request with rc=0 would be <= upgradeTime, which is
          impossible (all sequencing time on the synchronizer are strictly bigger than upgrade time.
           */

          ErrorUtil
            .invalidStateOnLeftAsyncShutdown(
              synchronizerPredecessor.upgradeTime.safeImmediateSuccessor
            )(
              "Cannot determine the record time after the upgrade time"
            )
            .map { recordTimeAfterUpgrade =>
              loggingContext.info("Using LSU genesis starting points")
              val messageProcessingStartingPoint = MessageProcessingStartingPoint(
                nextRequestCounter = RequestCounter.Genesis,
                nextSequencerCounter = SequencerCounter.Genesis,
                lastSequencerTimestamp = synchronizerPredecessor.upgradeTime,
                currentRecordTime = recordTimeAfterUpgrade,
                nextRepairCounter = nextRepairCounter(synchronizerIndexO),
              )

              val noCleanReplay = messageProcessingStartingPoint.toMessageCleanReplayStartingPoint

              val startingPoints = ProcessingStartingPoints.tryCreate(
                noCleanReplay,
                messageProcessingStartingPoint,
              )

              startingPoints
            }
        }

      case _ =>
        startingPointsInternal(requestJournalStore, sequencedEventStore, synchronizerIndexO)
    }

  /** See scaladoc of [[startingPoints]] above for the generic documentation and invariants. Should
    * be used only when this is not a "genesis startup post LSU".
    */
  private def startingPointsInternal(
      requestJournalStore: RequestJournalStore,
      sequencedEventStore: SequencedEventStore,
      synchronizerIndexO: Option[SynchronizerIndex],
  )(implicit
      ec: ExecutionContext,
      loggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[ProcessingStartingPoints] = {
    implicit val traceContext: TraceContext = loggingContext.traceContext

    for {
      requestCounterO <- synchronizerIndexO
        .flatTraverse(si =>
          requestJournalStore.lastRequestTimeWithRequestTimestampBeforeOrAt(si.recordTime)
        )

      sequencerCounterO <- sequencerCounterFromSynchronizerIndex(
        sequencedEventStore,
        synchronizerIndexO,
      )

      messageProcessingStartingPoint = MessageProcessingStartingPoint(
        nextRequestCounter = requestCounterO.map(_.rc + 1).getOrElse(RequestCounter.Genesis),
        nextSequencerCounter = sequencerCounterO
          .map(_ + 1)
          .getOrElse(SequencerCounter.Genesis),
        lastSequencerTimestamp = lastSequencerTimestamp(synchronizerIndexO),
        currentRecordTime = currentRecordTime(synchronizerIndexO),
        nextRepairCounter = nextRepairCounter(synchronizerIndexO),
      )

      replayOpt <- requestJournalStore
        .firstRequestWithCommitTimeAfter(
          // We need to follow the repair requests which might come between sequencer timestamps hence we
          // use here messageProcessingStartingPoint.currentRecordTime.
          // MessageProcessingStartingPoint.currentRecordTime is always before the next sequencer timestamp.
          messageProcessingStartingPoint.currentRecordTime
        )
      cleanReplayStartingPoint <- replayOpt
        .filter(_.rc < messageProcessingStartingPoint.nextRequestCounter)
        .map(replay =>
          // This request cannot be a repair request on an empty synchronizer because a repair request on the empty synchronizer
          // commits at CantonTimestamp.MinValue, i.e., its commit time cannot be after the prenext timestamp.
          sequencedEventStore
            .find(ByTimestamp(replay.requestTimestamp))
            .foldF(
              err =>
                ErrorUtil.internalError(
                  new IllegalStateException(
                    s"No sequenced event found for request ${replay.rc}: ${err.criterion}."
                  )
                ),
              event =>
                ErrorUtil
                  .invalidStateOnLeftAsyncShutdown(
                    replay.requestTimestamp.safeImmediatePredecessor
                  )(
                    s"Cannot determine the time before request ${replay.rc}"
                  )
                  .map(prenextTimestamp =>
                    MessageCleanReplayStartingPoint(
                      nextRequestCounter = replay.rc,
                      nextSequencerCounter = event.counter,
                      prenextTimestamp = prenextTimestamp,
                    )
                  ),
            )
        )
        .getOrElse(
          FutureUnlessShutdown.pure(
            // No need to replay clean requests
            // because no requests to be reprocessed were in flight at the processing starting point.
            messageProcessingStartingPoint.toMessageCleanReplayStartingPoint
          )
        )
      startingPoints = ProcessingStartingPoints.tryCreate(
        cleanReplayStartingPoint,
        messageProcessingStartingPoint,
      )
    } yield {
      loggingContext.info(show"Computed starting points: $startingPoints")
      startingPoints
    }
  }

  private def sequencerCounterFromSynchronizerIndex(
      sequencedEventStore: SequencedEventStore,
      synchronizerIndexO: Option[SynchronizerIndex],
  )(implicit
      ec: ExecutionContext,
      loggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Option[SequencerCounter]] = {
    implicit val traceContext: TraceContext = loggingContext.traceContext
    synchronizerIndexO
      .flatMap(_.sequencerIndex)
      .traverse(sequencerIndex =>
        sequencedEventStore
          .find(ByTimestamp(sequencerIndex))
          .value
          .map(
            _.getOrElse(
              ErrorUtil.invalidState(
                s"SequencerIndex with timestamp $sequencerIndex is not found in sequenced event store"
              )
            ).counter
          )
      )
  }

  private def lastSequencerTimestampO(
      synchronizerIndexO: Option[SynchronizerIndex]
  ): Option[CantonTimestamp] =
    synchronizerIndexO
      .flatMap(_.sequencerIndex)

  def lastSequencerTimestamp(synchronizerIndexO: Option[SynchronizerIndex]): CantonTimestamp =
    lastSequencerTimestampO(synchronizerIndexO)
      .getOrElse(CantonTimestamp.MinValue)

  def currentRecordTime(synchronizerIndexO: Option[SynchronizerIndex]): CantonTimestamp =
    synchronizerIndexO
      .map(_.recordTime)
      .getOrElse(CantonTimestamp.MinValue)

  def currentTimeOfChange(synchronizerIndexO: Option[SynchronizerIndex]): TimeOfChange =
    synchronizerIndexO
      .map { si =>
        val recordTime = si.recordTime
        val repairCounterO = si.repairIndex
          .filter(ri => ri.timestamp === recordTime)
          .map(_.counter)
        TimeOfChange(recordTime, repairCounterO)
      }
      .getOrElse(TimeOfChange(CantonTimestamp.MinValue))

  def nextRepairCounter(synchronizerIndexO: Option[SynchronizerIndex]): RepairCounter =
    synchronizerIndexO
      .flatMap(si =>
        si.repairIndex.collect {
          // Filter out repairs that are not at the record time, as the repair counter
          // is relative to its associated timestamp and restarts are genesis on new timestamps.
          case ri if ri.timestamp === si.recordTime => ri.counter + 1
        }
      )
      .getOrElse(RepairCounter.Genesis)

  def cleanupPersistentState(
      persistentState: SyncPersistentState,
      synchronizerIndexO: Option[SynchronizerIndex],
  )(implicit
      ec: ExecutionContext,
      loggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[Unit] = {
    implicit val traceContext: TraceContext = loggingContext.traceContext
    val logger = loggingContext.logger
    val nextTimeOfChange = TimeOfChange(
      ts = currentRecordTime(synchronizerIndexO),
      counterO = Some(nextRepairCounter(synchronizerIndexO)),
    )

    for {
      nextSequencerTimestamp <- lastSequencerTimestampO(synchronizerIndexO).fold(
        FutureUnlessShutdown.pure(CantonTimestamp.MinValue)
      )(last =>
        ErrorUtil.invalidStateOnLeftAsyncShutdown(last.safeImmediateSuccessor)(
          "Cannot determine the next sequencer timestamp"
        )
      )
      _ = logger.info(
        s"Cleaning up persistent state since sequencer timestamp $nextSequencerTimestamp and ACS watermark $nextTimeOfChange"
      )
      _ <- persistentState.requestJournalStore.deleteSinceRequestTimestamp(
        // The nextSequencerTimestamp is a lower bound (smaller or equal than to) for the requestTimestamp for the nextSequencerCounter
        nextSequencerTimestamp
      )
      _ = logger.debug("Deleting contract activeness changes")
      _ <- persistentState.activeContractStore.deleteSince(nextTimeOfChange)
      _ = logger.debug("Deleting reassignment completions")
      _ <- persistentState.reassignmentStore.deleteCompletionsSince(nextSequencerTimestamp)
      _ = logger.debug("Deleting registered fresh requests")
      _ <- persistentState.submissionTrackerStore.deleteSince(nextSequencerTimestamp)
      _ <- persistentState.partyReplicationIndexingStoreIfOnPREnabled.traverse {
        partyReplicationIndexingStore =>
          logger.debug("Deleting party replication indexing activation changes")
          partyReplicationIndexingStore.deleteSince(nextTimeOfChange.timestamp)
      }
    } yield ()
  }
}
