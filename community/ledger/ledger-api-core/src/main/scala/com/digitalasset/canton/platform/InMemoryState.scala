// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform

import com.daml.ledger.resources.ResourceOwner
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.platform.apiserver.services.admin.PartyAllocation
import com.digitalasset.canton.platform.apiserver.services.tracking.{
  InFlight,
  StreamTracker,
  SubmissionTracker,
}
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.platform.store.backend.ParameterStorageBackend.AchsState
import com.digitalasset.canton.platform.store.cache.{
  AchsStateCache,
  ContractStateCaches,
  InMemoryFanoutBuffer,
  MutableLedgerEndCache,
  OffsetCheckpointCache,
}
import com.digitalasset.canton.platform.store.interning.UpdatingStringInterning
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.daml.lf.data.Ref
import io.opentelemetry.api.trace.Tracer

import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future}

/** Wrapper and life-cycle manager for the in-memory Ledger API state. */
class InMemoryState(
    val participantId: Ref.ParticipantId,
    val ledgerEndCache: MutableLedgerEndCache,
    val contractStateCaches: ContractStateCaches,
    val offsetCheckpointCache: OffsetCheckpointCache,
    val achsStateCache: AchsStateCache,
    val inMemoryFanoutBuffer: InMemoryFanoutBuffer,
    val stringInterning: UpdatingStringInterning,
    val dispatcherState: DispatcherState,
    val transactionSubmissionTracker: SubmissionTracker,
    val reassignmentSubmissionTracker: SubmissionTracker,
    val partyAllocationTracker: PartyAllocation.Tracker,
    val commandProgressTracker: CommandProgressTracker,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends NamedLogging {

  final def initialized: Boolean = dispatcherState.isRunning

  val cachesUpdatedUpto: AtomicReference[Option[Offset]] =
    new AtomicReference[Option[Offset]](None)

  /** (Re-)initializes the participant in-memory state to a specific ledger end.
    *
    * NOTE: This method is not thread-safe. Calling it concurrently leads to undefined behavior.
    */
  final def initializeTo(
      ledgerEndO: Option[LedgerEnd],
      achsState: AchsState,
  )(implicit traceContext: TraceContext): Future[Unit] = {
    def resetInMemoryState(): Future[Unit] =
      for {
        // First stop the active dispatcher (if exists) to ensure
        // termination of existing Ledger API subscriptions and to also ensure
        // that new Ledger API subscriptions racing with `initializeTo`
        // do not observe an inconsistent state.
        _ <- dispatcherState.stopDispatcher()
        // Reset the Ledger API caches to the latest ledger end
        _ <- Future {
          contractStateCaches.reset(ledgerEndO)
          cachesUpdatedUpto.set(ledgerEndO.map(_.lastOffset))
          inMemoryFanoutBuffer.flush()
          ledgerEndCache.set(ledgerEndO)
          achsStateCache.set(achsState)
          transactionSubmissionTracker.close()
          reassignmentSubmissionTracker.close()
        }
        // Start a new Ledger API offset dispatcher
        _ = dispatcherState.startDispatcher(ledgerEndO.map(_.lastOffset))
      } yield ()

    def inMemoryStateIsUptodate: Boolean =
      ledgerEndCache() == ledgerEndO &&
        dispatcherState.getDispatcher.getHead() == ledgerEndO.map(_.lastOffset) &&
        cachesUpdatedUpto.get() == ledgerEndO.map(_.lastOffset) &&
        achsStateCache.get() == achsState

    def ledgerEndComparisonLog: String =
      s"inMemoryLedgerEnd:$ledgerEndCache persistedLedgerEnd:$ledgerEndO dispatcher-head:${dispatcherState.getDispatcher
          .getHead()} cachesAreUpdateUpto:${cachesUpdatedUpto.get()} achsState:${achsStateCache
          .get()} persistedAchsState:$achsState"

    if (!dispatcherState.isRunning) {
      logger.info(s"Initializing participant in-memory state to ledger end: $ledgerEndO")
      resetInMemoryState()
    } else if (!inMemoryStateIsUptodate) {
      logger.info(
        s"Participant in-memory state/persisted ledger end mismatch: resetting in-memory state. $ledgerEndComparisonLog"
      )
      resetInMemoryState()
    } else if (cachesUpdatedUpto.get().isEmpty) {
      // with empty ledger we cannot detect a broken cache state, so we reset the caches to be safe
      logger.info(
        s"Participant in-memory state/persisted ledger end possible mismatch: resetting in-memory state to be safe. $ledgerEndComparisonLog"
      )
      resetInMemoryState()
    } else {
      logger.info(
        s"Participant in-memory state is up-to-date, continue without reset. $ledgerEndComparisonLog"
      )
      Future.unit
    }
  }
}

object InMemoryState {
  def owner(
      participantId: Ref.ParticipantId,
      commandProgressTracker: CommandProgressTracker,
      apiStreamShutdownTimeout: Duration,
      bufferedStreamsPageSize: Int,
      maxContractStateCacheSize: Long,
      maxContractKeyStateCacheSize: Long,
      invalidateContractStateCacheOnArchivalWriteBack: Boolean,
      maxTransactionsInMemoryFanOutBufferSize: Int,
      maxCommandsInFlight: Int,
      metrics: LedgerApiServerMetrics,
      executionContext: ExecutionContext,
      tracer: Tracer,
      loggerFactory: NamedLoggerFactory,
  )(
      mutableLedgerEndCache: MutableLedgerEndCache,
      stringInterning: UpdatingStringInterning,
  )(implicit
      traceContext: TraceContext,
      scheduler: ScheduledExecutorService,
  ): ResourceOwner[InMemoryState] = {
    val initialLedgerEnd = LedgerEnd.beforeBegin

    for {
      dispatcherState <- DispatcherState.owner(apiStreamShutdownTimeout, loggerFactory)
      transactionSubmissionTracker <- SubmissionTracker.owner(
        maxCommandsInFlight,
        metrics,
        tracer,
        loggerFactory,
      )
      reassignmentSubmissionTracker <- SubmissionTracker.owner(
        maxCommandsInFlight,
        metrics,
        tracer,
        loggerFactory,
      )
      partyAllocationTracker <- StreamTracker
        .owner(
          "party-added",
          (item: PartyAllocation.Completed) => Some(item.submissionId),
          InFlight.Unlimited,
          loggerFactory,
        )
    } yield new InMemoryState(
      participantId = participantId,
      ledgerEndCache = mutableLedgerEndCache,
      achsStateCache = new AchsStateCache(loggerFactory),
      dispatcherState = dispatcherState,
      contractStateCaches = ContractStateCaches.build(
        initialLedgerEnd.map(_.lastEventSeqId).getOrElse(0L),
        maxContractStateCacheSize,
        maxContractKeyStateCacheSize,
        invalidateContractStateCacheOnArchivalWriteBack,
        metrics,
        loggerFactory,
      )(executionContext),
      offsetCheckpointCache = new OffsetCheckpointCache,
      inMemoryFanoutBuffer = new InMemoryFanoutBuffer(
        maxBufferSize = maxTransactionsInMemoryFanOutBufferSize,
        metrics = metrics,
        maxBufferedChunkSize = bufferedStreamsPageSize,
        loggerFactory = loggerFactory,
      ),
      stringInterning = stringInterning,
      transactionSubmissionTracker = transactionSubmissionTracker,
      reassignmentSubmissionTracker = reassignmentSubmissionTracker,
      partyAllocationTracker = partyAllocationTracker,
      commandProgressTracker = commandProgressTracker,
      loggerFactory = loggerFactory,
    )(executionContext)
  }
}
