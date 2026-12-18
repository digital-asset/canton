// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.indexer.parallel

import com.daml.logging.entries.LoggingEntries
import com.daml.metrics.Timed
import com.daml.metrics.api.MetricsContext
import com.daml.metrics.api.MetricsContext.withMetricLabels
import com.daml.scalautil.Statement.discard
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.Update.{
  CommitRepair,
  ContractInfo,
  ParticipantEventUpdate,
  ReassignmentAccepted,
  ReceivedAcsCommitment,
  TopologyTransactionEffective,
  TransactionAccepted,
}
import com.digitalasset.canton.ledger.participant.state.{
  ParticipantEvent,
  Reassignment,
  SynchronizerIndex,
  SynchronizerUpdate,
  Update,
}
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.metrics.IndexerMetrics.Labels
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.participant.store.PersistedContractInstance
import com.digitalasset.canton.platform.InMemoryState
import com.digitalasset.canton.platform.index.InMemoryStateUpdater
import com.digitalasset.canton.platform.indexer.IndexerConfig.AchsConfig
import com.digitalasset.canton.platform.indexer.ha.Handle
import com.digitalasset.canton.platform.indexer.parallel.AchsMaintenancePipe.AchsWorkDistance
import com.digitalasset.canton.platform.indexer.parallel.AsyncSupport.*
import com.digitalasset.canton.platform.store.LedgerApiContractStore
import com.digitalasset.canton.platform.store.backend.*
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.DbLockMeta
import com.digitalasset.canton.platform.store.cache.LedgerEndCache
import com.digitalasset.canton.platform.store.dao.DbDispatcher
import com.digitalasset.canton.platform.store.dao.events.{
  CompressionStrategy,
  ContractStateEvent,
  LfValueTranslation,
}
import com.digitalasset.canton.platform.store.interning.StringInternalizingBuilderForIndexing
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.{Spanning, TraceContext}
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.PekkoUtil.syntax.*
import com.digitalasset.canton.util.PekkoUtil.{Commit, FutureQueue, PekkoSourceQueueToFutureQueue}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.value.Value.ContractId
import com.digitalasset.nonempty.NonEmpty
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.stream.{KillSwitch, Materializer, OverflowStrategy}
import org.apache.pekko.{Done, NotUsed}

import java.sql.Connection
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.math.Ordered.orderingToOrdered
import scala.util.chaining.*

private[platform] final case class ParallelIndexerSubscription[Batch](
    ingestionStorageBackend: IngestionStorageBackend[Batch],
    parameterStorageBackend: ParameterStorageBackend,
    contractStorageBackend: ContractStorageBackend,
    eventStorageBackend: EventStorageBackend,
    participantId: Ref.ParticipantId,
    translation: LfValueTranslation,
    compressionStrategy: CompressionStrategy,
    maxInputBufferSize: Int,
    inputMappingParallelism: Int,
    dbPrepareParallelism: Int,
    ingestionParallelism: Int,
    submissionBatchSize: Int,
    ingestingMaxBatchSize: Int,
    ingestingMinBatchSize: Int,
    maxOutputBatchedBufferSize: Int,
    maxTailerBatchSize: Int,
    postProcessingParallelism: Int,
    parContractReadRowLock: DbLockMeta,
    achsConfig: Option[AchsConfig],
    metrics: LedgerApiServerMetrics,
    inMemoryStateUpdaterFlow: InMemoryStateUpdater.UpdaterFlow,
    inMemoryState: InMemoryState,
    reassignmentOffsetPersistence: ReassignmentOffsetPersistence,
    postProcessor: (Vector[PostPublishData], TraceContext) => Future[Unit],
    sequentialPostProcessor: Update => Unit,
    contractStore: LedgerApiContractStore,
    disableMonotonicityChecks: Boolean,
    tracer: Tracer,
    executionContext: ExecutionContext,
    loggerFactory: NamedLoggerFactory,
) extends NamedLogging
    with Spanning {
  import ParallelIndexerSubscription.*

  private def mapInSpan(
      mapper: StringInternalizingBuilderForIndexing => Offset => Update => Iterator[DbDto]
  )(
      builder: StringInternalizingBuilderForIndexing
  )(offset: Offset)(update: Update): Iterator[DbDto] =
    withSpan("Indexer.mapInput")(_ => _ => mapper(builder)(offset)(update))(
      update.traceContext,
      tracer,
    )

  def apply(
      inputMapperExecutor: Executor,
      batcherExecutor: Executor,
      dbDispatcher: DbDispatcher,
      materializer: Materializer,
      initialLedgerEnd: Option[LedgerEnd],
      initialAchsWork: AchsWorkDistance,
      commit: Commit,
      clock: Clock,
      repairMode: Boolean,
  )(implicit
      traceContext: TraceContext
  ): (Handle, Future[Done] => FutureQueue[(Long, Update)]) = {
    import MetricsContext.Implicits.empty
    // disable ACHS in repair mode, initialization of the parallel indexer should be responsible to maintain the ACHS after repair
    val achsConfigEffective = Option.when(!repairMode)(achsConfig).flatten
    val aggregatedLedgerEndForRepair: AtomicReference[Option[LedgerEnd]] =
      // the LedgerEnd necessarily will be updated as successful repair has at least a CommitRepair Update, which carries the LedgerEnd forward
      new AtomicReference(None)
    val persistedLedgerEndCache = ParallelIndexerSubscription.persistedLedgerEndCache(
      repairMode = repairMode,
      aggregatedLedgerEndForRepair = aggregatedLedgerEndForRepair,
      ledgerEndCache = inMemoryState.ledgerEndCache,
    )
    val storeLedgerEndF = storeLedgerEndUpdate(
      parameterStorageBackend.updateLedgerEnd,
      dbDispatcher,
      metrics,
      logger,
    )
    val storePostProcessingEndF = storePostProcessingEnd(
      offset => parameterStorageBackend.updatePostProcessingEnd(Some(offset)),
      dbDispatcher,
      metrics,
      logger,
    )
    val resolveInternalContractIdsF = (tc: TraceContext) =>
      (contractIds: Iterable[ContractId]) =>
        contractStore
          .lookupBatchedInternalIdsNonReadThrough(contractIds)(tc)

    val (sourceQueue, completionFuture) = Source
      .queue[(Long, Update)](
        bufferSize = maxInputBufferSize,
        overflowStrategy = OverflowStrategy.backpressure,
        maxConcurrentOffers = 1, // This queue is fed by the RecoveringQueue which is sequential
      )
      .takeWhile(
        // The queue is only consumed until the first CommitRepair:
        //   - in case Repair Mode, it is invalid to use this queue after committed,
        //   - in case normal indexing, CommitRepair is invalid.
        // The queue and stream processing completes after the CommitRepair.
        !_._2.isInstanceOf[CommitRepair],
        // the stream also must hold the CommitRepair event itself
        inclusive = true,
      )
      .map { case (longOffset, update) => Offset.tryFromLong(longOffset) -> update }
      .via(
        if (disableMonotonicityChecks)
          Flow.apply
        else
          monotonicityValidator(
            initialLedgerEnd = initialLedgerEnd
          )(logger)
      )
      .via(
        BatchingParallelIngestionPipe(
          submissionBatchSize = submissionBatchSize,
          inputMappingParallelism = inputMappingParallelism,
          contractReInsertion = reInsertContracts(
            ledgerApiContractStore = contractStore,
            executionContext = executionContext,
            logger = logger,
          ),
          persistedLedgerEnd = () => persistedLedgerEndCache(),
          inputMapper = inputMapperExecutor.execute(
            inputMapper(
              metrics = metrics,
              toDbDto = mapInSpan(
                UpdateToDbDto(
                  translation = translation,
                  compressionStrategy = compressionStrategy,
                  metrics = metrics,
                )
              ),
              eventMetricsUpdater = EventMetricsUpdater(metrics.indexer.meteredEventsMeter),
              newStringInterningBuilder =
                () => inMemoryState.stringInterning.internalizingBuilderForIndexing,
              logger = logger,
            )
          ) andThen (_.flatMap { batch =>
            batch.stringInterningBuilder
              .resolve(batch.updateBatch.batchTraceContext)
              .map(_ => batch)(executionContext)
          }(executionContext)),
          seqMapperZero = seqMapperZero(
            initialLedgerEnd,
            inMemoryState.stringInterning.internalizingBuilderForIndexing,
          ),
          seqMapper = seqMapper(
            metrics = metrics,
            clock = clock,
            logger = logger,
            activeContracts = mutable.LinkedHashMap.empty,
            recentRawStrings = mutable.LinkedHashMap.empty,
            executionContext = executionContext,
          ),
          dbPrepareParallelism = dbPrepareParallelism,
          dbPrepare = dbPrepare(
            lastActivations = contractStorageBackend.lastActivations,
            ledgerEndCache = persistedLedgerEndCache,
            dbDispatcher = dbDispatcher,
            resolveInternalContractIds = resolveInternalContractIdsF,
            logger = logger,
            metrics = metrics,
            executionContext = executionContext,
          ),
          ingestionParallelism = ingestionParallelism,
          ingestionMaxBatchSize = ingestingMaxBatchSize,
          ingestionMinBatchSize = ingestingMinBatchSize,
          batcher = batcherExecutor.execute(
            batcher(ingestionStorageBackend.batch)
          ),
          batcherCostFn =
            (item: (Option[DbDto], Option[UpdateBatch])) => if (item._1.isDefined) 1L else 0L,
          ingester = ingester(
            ingestFunction = ingestionStorageBackend.insertBatch,
            lockUsedContracts = internalContractIds =>
              implicit connection =>
                implicit traceContext =>
                  eventStorageBackend.readLockInternalContractIds(
                    internalContractIds = internalContractIds,
                    dbLockMeta = parContractReadRowLock,
                  ),
            evictContractsFromCache = contractStore.contractsPruned,
            reassignmentOffsetPersistence = reassignmentOffsetPersistence,
            zeroDbBatch = ingestionStorageBackend.batch(Vector.empty),
            dbDispatcher = dbDispatcher,
            logger = logger,
            metrics = metrics,
            executionContext = executionContext,
          ),
          tailConflateFlow = Flow
            .apply[DbBatch[Batch]]
            .batch(maxTailerBatchSize.toLong, Vector(_))(_ :+ _),
          ingestTail = ingestTail(
            repairMode = repairMode,
            aggregatedLedgerEndForRepair = aggregatedLedgerEndForRepair,
            storeLedgerEndF = storeLedgerEndF,
            executionContext = executionContext,
          ),
        )
      )
      .mapConcat(identity)
      .async
      .map(sequentialPostProcess(sequentialPostProcessor))
      .mapAsync(postProcessingParallelism)(
        postProcess(
          postProcessor,
          executionContext,
        )
      )
      .via(
        if (repairMode) {
          // no need to aggregate the postProcessingEnd for repair: this will be done implicitly by aggregating the ledger end
          Flow.apply
        } else {
          Flow.apply.mapAsync(1)(batch =>
            storePostProcessingEndF(batch.ledgerEnd.lastOffset)
              .map(_ => batch)(executionContext)
          )
        }
      )
      .buffered(
        counter = metrics.indexer.outputBatchedBufferLength,
        size = maxOutputBatchedBufferSize,
      )
      .via(inMemoryStateUpdaterFlow(repairMode))
      .via(
        if (repairMode) {
          Flow.apply.mapAsync(1)(
            commitRepair(
              storeLedgerEndF,
              storePostProcessingEndF,
              ledgerEndUpdate =>
                InMemoryStateUpdater.updateLedgerEnd(
                  inMemoryState = inMemoryState,
                  ledgerEndUpdate = ledgerEndUpdate,
                  logger,
                ),
              aggregatedLedgerEndForRepair,
              executionContext,
              logger,
            )
          )
        } else {
          Flow.apply
        }
      )
      .map { (batch: UpdateBatch) =>
        batch.offsetsUpdates.lastOption.foreach { case (offset, _) =>
          commit(offset.unwrap)
        }
        batch
      }
      .via(
        achsConfigEffective match {
          case Some(achsCfg) =>
            Flow[UpdateBatch]
              .buffered(
                counter = metrics.indexer.achsBufferLength,
                size = achsCfg.bufferSize,
              )
              .via(
                AchsMaintenancePipe(
                  parameterStorageBackend = parameterStorageBackend,
                  eventStorageBackend = eventStorageBackend,
                  dbDispatcher = dbDispatcher,
                  achsStateCache = inMemoryState.achsStateCache,
                  toAchsWorkDistance = (batch: UpdateBatch) =>
                    AchsWorkDistance(populate = batch.eventCount, remove = batch.eventCount),
                  initialWork = initialAchsWork,
                  populationParallelism = achsCfg.populationParallelism.unwrap,
                  removalParallelism = achsCfg.removalParallelism.unwrap,
                  aggregationThreshold = achsCfg.aggregationThreshold,
                  metrics = metrics.indexer.achsProcessing.maintenance,
                  executionContext = executionContext,
                  logger = logger,
                  fullDrain = false,
                )
              )
              .map(_ => ())
          // ACHS not configured or repair mode
          case _ => Flow.apply.map(_ => ())
        }
      )
      .toMat(Sink.ignore)(Keep.both)
      .run()(materializer)
    (
      Handle(
        completed = completionFuture.map(_ => ())(directExecutionContext),
        killSwitch = new KillSwitch {
          override def shutdown(): Unit = sourceQueue.complete()
          override def abort(ex: Throwable): Unit = sourceQueue.fail(ex)
        },
      ),
      sourceDone =>
        new PekkoSourceQueueToFutureQueue(
          sourceQueue = sourceQueue,
          sourceDone = sourceDone,
        ),
    )
  }
}

object ParallelIndexerSubscription {

  /** ProcessingBatch wraps around a T-typed batch, enriching it with processing relevant
    * information.
    *
    * @param ledgerEnd
    *   The LedgerEnd for the batch. Needed for tail ingestion.
    * @param batch
    *   The batch of variable type.
    * @param missingDeactivatedActivations
    *   The set of deactivations need to be looked up at dbPrepare stage. It is optional as this is
    *   where the lookup-results are stored as well.
    */
  final case class ProcessingBatch(
      batch: Vector[DbDto],
      updateBatch: UpdateBatch,
      missingDeactivatedActivations: Vector[SynCon],
      ledgerEndBeforeInputMapping: Option[LedgerEnd],
      stringInterningBuilder: StringInternalizingBuilderForIndexing,
  )

  /** @param ledgerEnd
    *   * The LedgerEnd for the batch. Needed for tail ingestion. * @param offsetsUpdates * The
    *   Updates with Offsets, the source of the batch.
    * @param batchSize
    *   Size of the batch measured in number of updates. Needed for metrics population.
    * @param offsetsUpdates
    *   The Updates with Offsets, the source of the batch.
    * @param batchTraceContext
    *   The TraceContext constructed for the whole batch.
    * @param eventCount
    *   The number of events (event sequential id delta) in this batch. Used by ACHS maintenance to
    *   compute work distances.
    * @param contractStateEvents
    *   The contract state events (activations and deactivations) derived from the batch.
    */
  final case class UpdateBatch(
      ledgerEnd: LedgerEnd,
      batchSize: Int,
      offsetsUpdates: Vector[(Offset, Update)],
      eventCount: Long,
      batchTraceContext: TraceContext,
      contractStateEvents: Vector[ContractStateEvent],
  )

  final case class TailBatch(
      ledgerEnd: LedgerEnd,
      batchTraceContext: TraceContext,
      completedBatches: Vector[UpdateBatch],
  )

  final case class DbBatch[+T](
      completedBatches: Vector[UpdateBatch],
      content: T,
      usedInternalContractIds: Set[Long],
      batchSize: Int,
  )

  final case class SynCon(
      synchronizerId: SynchronizerId,
      contractId: ContractId,
  )

  final case class ActivationRef(
      eventSeqId: Long,
      internalContractId: Long,
  )

  final implicit class RichDeactivate(val dbDto: DbDto.EventDeactivate) extends AnyVal {
    def withActivationRef(activationRefO: Option[ActivationRef]): DbDto.EventDeactivate =
      dbDto.copy(
        deactivated_event_sequential_id = activationRefO.map(_.eventSeqId),
        internal_contract_id = activationRefO.map(_.internalContractId),
      )

    def synCon: SynCon =
      SynCon(
        synchronizerId = dbDto.synchronizer_id,
        contractId = dbDto.contract_id,
      )
  }

  final implicit class RichActivate(val dbDto: DbDto.EventActivate) extends AnyVal {
    def synCon: SynCon =
      SynCon(
        synchronizerId = dbDto.synchronizer_id,
        contractId = dbDto.notPersistedContractId,
      )

    def activationRef: ActivationRef =
      ActivationRef(
        eventSeqId = dbDto.event_sequential_id,
        internalContractId = dbDto.internal_contract_id,
      )
  }

  val ZeroLedgerEnd: LedgerEnd = LedgerEnd(
    lastOffset = Offset.MaxValue, // it will not be used, will be overridden
    lastEventSeqId =
      0L, // this is a property of interest in the zero element, we start the sequential ids at 1L
    lastStringInterningId =
      0, // this is a property of interest in the zero element, we start the string interning ids at 1
    lastPublicationTime =
      CantonTimestamp.MinValue, // this is a property of interest in the zero element: sets the lower bound for publication time, we start at MinValue
    synchronizerIndices = Map(),
  )

  /** The Ledger End up to which all events are persisted. In repair mode, we use
    * aggregatedLedgerEndForRepair.
    */
  def persistedLedgerEndCache(
      repairMode: Boolean,
      aggregatedLedgerEndForRepair: AtomicReference[Option[LedgerEnd]],
      ledgerEndCache: LedgerEndCache,
  ): LedgerEndCache =
    if (repairMode) () => aggregatedLedgerEndForRepair.get().orElse(ledgerEndCache())
    else ledgerEndCache

  def monotonicityValidator(
      initialLedgerEnd: Option[LedgerEnd]
  )(implicit logger: TracedLogger): Flow[(Offset, Update), (Offset, Update), NotUsed] = {
    val stateRef = new AtomicReference(
      initialLedgerEnd.map(_.synchronizerIndices).getOrElse(Map.empty)
    )
    val lastOffset = new AtomicReference(initialLedgerEnd.map(_.lastOffset))

    def checkAndUpdateOffset(offset: Offset)(implicit traceContext: TraceContext): Unit = {
      assertMonotonicityCondition(
        lastOffset.get() < Some(offset),
        s"Monotonic Offset violation detected from ${lastOffset.get().getOrElse("participant begin")} to $offset",
      )
      lastOffset.set(Some(offset))
    }

    def checkAndUpdateSynchronizerIndex(offset: Offset)(
        synchronizerId: SynchronizerId,
        synchronizerIndex: SynchronizerIndex,
    )(implicit traceContext: TraceContext): Unit = {
      val prevSynchronizerIndex = stateRef
        .get()
        .get(synchronizerId)
      checkSynchronizerIndex(prevSynchronizerIndex, synchronizerIndex, offset, synchronizerId)
      stateRef.set(
        stateRef
          .get()
          .updated(
            synchronizerId,
            prevSynchronizerIndex.map(_ max synchronizerIndex).getOrElse(synchronizerIndex),
          )
      )
    }

    Flow[(Offset, Update)].map { case (offset, update) =>
      implicit val traceContext: TraceContext = update.traceContext
      checkAndUpdateOffset(offset)
      update match {
        case synchronizerUpdate: SynchronizerUpdate =>
          checkAndUpdateSynchronizerIndex(offset)(
            synchronizerId = synchronizerUpdate.synchronizerId,
            synchronizerIndex = synchronizerUpdate.synchronizerIndex,
          )
        case _ => ()
      }
      (offset, update)
    }
  }

  private def checkSynchronizerIndex(
      prevSynchronizerIndex: Option[SynchronizerIndex],
      synchronizerIndex: SynchronizerIndex,
      offset: Offset,
      synchronizerId: SynchronizerId,
  )(implicit traceContext: TraceContext, tracedLogger: TracedLogger): Unit =
    prevSynchronizerIndex match {
      case None => ()

      case Some(prevIndex) =>
        assertMonotonicityCondition(
          prevIndex.recordTime <= synchronizerIndex.recordTime,
          s"Monotonicity violation detected: record time decreases from ${prevIndex.recordTime} to ${synchronizerIndex.recordTime} at offset $offset and synchronizer $synchronizerId",
        )
        prevIndex.sequencerIndex.zip(synchronizerIndex.sequencerIndex).foreach {
          case (prevSeqIndex, currSeqIndex) =>
            assertMonotonicityCondition(
              prevSeqIndex < currSeqIndex,
              s"Monotonicity violation detected: sequencer timestamp did not increase from $prevSeqIndex to $currSeqIndex at offset $offset and synchronizer $synchronizerId",
            )
        }
        prevIndex.repairIndex.zip(synchronizerIndex.repairIndex).foreach {
          case (prevRepairIndex, currRepairIndex) =>
            assertMonotonicityCondition(
              prevRepairIndex < currRepairIndex,
              s"Monotonicity violation detected: repair index did not increase from $prevRepairIndex to $currRepairIndex at offset $offset and synchronizer $synchronizerId",
            )
        }
    }

  private def assertMonotonicityCondition(
      condition: Boolean,
      errorMessage: => String,
  )(implicit traceContext: TraceContext, tracedLogger: TracedLogger): Unit =
    if (!condition)
      ErrorUtil.invalidState(errorMessage)(ErrorLoggingContext.fromTracedLogger(tracedLogger))

  private def extractPersistedContracts(
      updates: Iterable[(Offset, Update)]
  ): Map[ContractId, PersistedContractInstance] =
    updates.view.flatMap {
      case (_, tx: Update.TransactionAccepted) =>
        tx.contractInfos.view.map { case (cid, contractInfo) =>
          cid -> contractInfo.persistedContractInstance
        }

      case (_, reassignment: Update.ReassignmentAccepted) =>
        reassignment.reassignment.reassignments.view.collect { case assign: Reassignment.Assign =>
          assign.persistedContractInstance.inst.contractId -> assign.persistedContractInstance
        }
      case (_, participantEventUpdate: Update.ParticipantEventUpdate) =>
        participantEventUpdate.events.view.collect { case added: ParticipantEvent.Added =>
          added.contractInstance.inst.contractId -> added.contractInstance
        }
      case (_, _) => Nil
    }.toMap

  def reInsertContracts(
      ledgerApiContractStore: LedgerApiContractStore,
      executionContext: ExecutionContext,
      logger: TracedLogger,
  )(implicit
      traceContext: TraceContext
  ): Iterable[(Offset, Update)] => Future[Iterable[(Offset, Update)]] = { updates =>
    implicit val ec: ExecutionContext = executionContext
    def fixContractInfo(newInternalContractId: Long): ContractInfo => ContractInfo =
      old =>
        old.copy(
          persistedContractInstance = old.persistedContractInstance.copy(
            internalContractId = newInternalContractId
          )
        )
    def fixContractInfos(
        overrides: Map[ContractId, Long]
    ): Map[ContractId, ContractInfo] => Map[ContractId, ContractInfo] =
      _.map { case (cid, info) =>
        overrides.get(cid) match {
          case Some(newInternalContractId) =>
            cid -> fixContractInfo(newInternalContractId)(info)
          case None =>
            cid -> info
        }
      }
    def fixAssign(newInternalContractId: Long): Reassignment.Assign => Reassignment.Assign =
      old =>
        old.copy(
          persistedContractInstance = old.persistedContractInstance.copy(
            internalContractId = newInternalContractId
          )
        )
    def fixReassignments(
        overrides: Map[ContractId, Long]
    ): Reassignment.Batch => Reassignment.Batch = { old =>
      val reassignments: NonEmpty[Seq[Reassignment]] = old.reassignments.map {
        case assign: Reassignment.Assign =>
          overrides.get(assign.persistedContractInstance.inst.contractId) match {
            case Some(newInternalContractId) => fixAssign(newInternalContractId)(assign)
            case None => assign
          }
        case unassign: Reassignment.Unassign => unassign
      }
      Reassignment.Batch(reassignments)
    }

    def fixParticipantEvents(
        overrides: Map[ContractId, Long]
    ): Seq[ParticipantEvent] => Seq[ParticipantEvent] = { old =>
      old.map {
        case added: ParticipantEvent.Added =>
          overrides.get(added.contractInstance.inst.contractId) match {
            case Some(newInternalContractId) =>
              added.copy(
                contractInstance = added.contractInstance.copy(
                  internalContractId = newInternalContractId
                )
              )
            case None => added
          }
        case removed: ParticipantEvent.Removed => removed
      }
    }

    def fixUpdate(overrides: Map[ContractId, Long]): Update => Update = {
      case u: Update.SequencedTransactionAccepted =>
        u.copy(
          contractInfos = fixContractInfos(overrides)(u.contractInfos)
        )
      case u: Update.SequencedReassignmentAccepted =>
        u.copy(
          reassignment = fixReassignments(overrides)(u.reassignment)
        )
      case u: Update.RepairReassignmentAccepted =>
        u.copy(
          reassignment = fixReassignments(overrides)(u.reassignment)
        )
      case u: Update.CommandRejected => u
      case u: Update.CommitRepair => u
      case u: Update.EmptyAcsPublicationRequired => u
      case u: Update.LsuTimeReached => u
      case u: Update.SequencerIndexMoved => u
      case u: Update.TopologyTransactionEffective => u
      case u: Update.ReceivedAcsCommitment => u
      case u: Update.OnlinePartyReplicationParticipantEventUpdate =>
        u.copy(events = fixParticipantEvents(overrides)(u.events))
      case u: Update.RepairParticipantEventUpdate =>
        u.copy(events = fixParticipantEvents(overrides)(u.events))
    }

    for {
      contracts <- Future(extractPersistedContracts(updates))
      foundInternalContractIds <- ledgerApiContractStore.lookupBatchedInternalIdsNonReadThrough(
        contracts.keySet
      )
      changedInternalContractIds = contracts.keysIterator.flatMap { cid =>
        for {
          foundInternalId <- foundInternalContractIds.get(cid)
          originalInternalContractId <- contracts.get(cid).map(_.internalContractId)
          if foundInternalId != originalInternalContractId
        } yield cid -> foundInternalId
      }.toMap
      missingContracts = contracts.filterNot { case (cid, _) =>
        foundInternalContractIds.contains(cid)
      }
      storedContracts <- ledgerApiContractStore.storeContracts(
        missingContracts.valuesIterator.map(_.asContractInstance).toVector
      )
      _ = {
        // sanity check
        if (storedContracts.keySet != missingContracts.keySet) {
          ErrorUtil.invalidState(
            s"Programming error: stored and missing contracts are not the same."
          )(ErrorLoggingContext.fromTracedLogger(logger))
        }
      }
      allInternalContractIdOverrides = storedContracts ++ changedInternalContractIds
    } yield {
      if (allInternalContractIdOverrides.isEmpty) {
        updates
      } else {
        if (storedContracts.nonEmpty) {
          logger.info(s"Needed to re-insert ${storedContracts.size} contracts during indexing.")
        }
        if (changedInternalContractIds.nonEmpty) {
          logger.info(
            s"There were ${changedInternalContractIds.size} contracts pruned and reinserted during indexing."
          )
        }
        updates.map { case (offset, update) =>
          offset -> fixUpdate(allInternalContractIdOverrides)(update)
        }
      }
    }
  }

  def inputMapper(
      metrics: LedgerApiServerMetrics,
      toDbDto: StringInternalizingBuilderForIndexing => Offset => Update => Iterator[DbDto],
      eventMetricsUpdater: Iterable[(Offset, Update)] => Unit,
      newStringInterningBuilder: () => StringInternalizingBuilderForIndexing,
      logger: TracedLogger,
  ): ((Iterable[(Offset, Update)], Option[LedgerEnd])) => ProcessingBatch = {
    case (input, ledgerEndBeforeInputMapping) =>
      metrics.indexer.inputMapping.batchSize.update(input.size)(MetricsContext.Empty)
      val stringInterningBuilder = newStringInterningBuilder()

      val batch = input.iterator.flatMap { case (offset, update) =>
        val sequencedLogMessage = update match {
          case sequenced: SynchronizerUpdate =>
            s"recordTime=${sequenced.recordTime} synchronizerId=${sequenced.synchronizerId.toLengthLimitedString}"
          case _ => ""
        }
        val updateIdOpt = update match {
          case u: TransactionAccepted => Some(u.updateId)
          case u: ReassignmentAccepted => Some(u.updateId)
          case u: ParticipantEventUpdate => Some(u.updateId)
          case u: TopologyTransactionEffective => Some(u.updateId)
          case u: ReceivedAcsCommitment => Some(u.updateId)
          case _ => None
        }
        val updateIdString = updateIdOpt.map(updateId => s"updateId=${updateId.toHexString}")
        val logMessage =
          s"Phase 7: Storing at offset=${offset.unwrap} ${update.getClass.getSimpleName} $sequencedLogMessage $updateIdString"
        update match {
          case _: Update.TransactionAccepted | _: Update.ReassignmentAccepted |
              _: Update.ParticipantEventUpdate =>
            logger.info(logMessage)(update.traceContext)
          case _ =>
            logger.debug(logMessage)(update.traceContext)
        }
        toDbDto(stringInterningBuilder)(offset)(update)
      }.toVector
      batch.foreach(_.provideStrings())
      eventMetricsUpdater(input)

      @SuppressWarnings(Array("org.wartremover.warts.IterableOps"))
      val last = input.last

      val synchIdxUpdates: Map[SynchronizerId, SynchronizerIndex] = ledgerEndSynchronizerIndexFrom(
        input
          .collect { case (_, u: SynchronizerUpdate) => (u.synchronizerId, u.synchronizerIndex) }
      )

      ProcessingBatch(
        batch = batch,
        updateBatch = UpdateBatch(
          ledgerEnd = ZeroLedgerEnd.copy(
            lastOffset = last._1,
            synchronizerIndices = synchIdxUpdates,
          ),
          batchSize = input.size,
          offsetsUpdates = input.toVector,
          eventCount = 0L, // will be filled later
          batchTraceContext = TraceContext.ofBatch("indexer_update_batch")(
            input.iterator.map(_._2)
          )(logger),
          contractStateEvents = Vector.empty, // will be filled later
        ),
        missingDeactivatedActivations = Vector.empty, // will be filled later
        stringInterningBuilder = stringInterningBuilder,
        ledgerEndBeforeInputMapping = ledgerEndBeforeInputMapping,
      )
  }

  def seqMapperZero(
      initialLedgerEndO: Option[LedgerEnd],
      zeroStringInterningBuilder: StringInternalizingBuilderForIndexing,
  ): ProcessingBatch =
    ProcessingBatch(
      batch = Vector.empty,
      updateBatch = UpdateBatch(
        ledgerEnd = initialLedgerEndO.getOrElse(ZeroLedgerEnd),
        batchSize = 0,
        offsetsUpdates = Vector.empty,
        eventCount = 0L, // will be populated later
        batchTraceContext = TraceContext.empty, // will be populated later
        contractStateEvents = Vector.empty, // will be populated later
      ),
      missingDeactivatedActivations = Vector.empty, // will be populated later
      stringInterningBuilder = zeroStringInterningBuilder, // will be populated later
      ledgerEndBeforeInputMapping = None, // will be populated later
    )

  def seqMapper(
      metrics: LedgerApiServerMetrics,
      clock: Clock,
      logger: TracedLogger,
      activeContracts: mutable.LinkedHashMap[SynCon, ActivationRef],
      recentRawStrings: mutable.LinkedHashMap[String, Int],
      executionContext: ExecutionContext,
  )(
      previous: ProcessingBatch,
      current: ProcessingBatch,
  ): Future[ProcessingBatch] =
    Timed.future(
      metrics.indexer.seqMapping.duration,
      Future {
        val publicationTime = {
          val now = clock.monotonicTime()
          val next = Ordering[CantonTimestamp].max(
            now,
            previous.updateBatch.ledgerEnd.lastPublicationTime,
          )
          if (now < next) {
            logger.info(
              s"Local participant clock at $now is before a previous publication time $next. Has the clock been reset, e.g., during participant failover?"
            )(current.updateBatch.batchTraceContext)
          }
          next
        }

        val (newInternedRawStrings, newLastStringInterningId) =
          current.stringInterningBuilder.internNewRawStringsForIndexing(recentRawStrings)
        val stringInterningDbDtos = newInternedRawStrings.map(DbDto.StringInterningDto.from)
        newInternedRawStrings.foreach { case (id, rawString) =>
          recentRawStrings.addOne((rawString, id))
        }

        val missingDeactivatedActivationsBuilder =
          mutable.ArrayBuffer[SynCon]()

        def setActivation(dbDto: DbDto.EventActivate): Unit = {
          val synCon = dbDto.synCon
          val activationRef = dbDto.activationRef
          if (activeContracts.contains(synCon)) {
            logger.warn(
              s"Double activation at eventSeqId: ${activationRef.eventSeqId}. Previous at ${activeContracts.get(synCon).map(_.eventSeqId)} This should not happen"
            )(current.updateBatch.batchTraceContext)
            activeContracts.remove(synCon).discard // we will add a new now
          }
          activeContracts.addOne(synCon -> activationRef)
        }
        def tryToGetDeactivated(
            dbDto: DbDto.EventDeactivate
        ): Option[ActivationRef] = {
          val synCon = dbDto.synCon
          activeContracts.get(synCon) match {
            case Some(activationRef) =>
              activeContracts.remove(synCon).discard
              Some(activationRef)
            case None =>
              missingDeactivatedActivationsBuilder.addOne(synCon)
              None
          }
        }

        @SuppressWarnings(Array("org.wartremover.warts.Var"))
        var eventSeqId = previous.updateBatch.ledgerEnd.lastEventSeqId
        @SuppressWarnings(Array("org.wartremover.warts.Var"))
        var lastTransactionMetaEventSeqId = eventSeqId
        val newDbDtos = current.batch.map {
          case dbDto: DbDto.EventActivate =>
            eventSeqId += 1
            // activation
            val result = dbDto.copy(event_sequential_id = eventSeqId)
            setActivation(result)
            result

          case dbDto: DbDto.EventDeactivate =>
            eventSeqId += 1
            // deactivation
            dbDto
              .copy(event_sequential_id = eventSeqId)
              .withActivationRef(tryToGetDeactivated(dbDto))

          case dbDto: DbDto.EventVariousWitnessed =>
            eventSeqId += 1
            dbDto.copy(event_sequential_id = eventSeqId)

          case dbDto: DbDto.EventPartyToParticipant =>
            eventSeqId += 1
            dbDto.copy(event_sequential_id = eventSeqId)

          case dbDto: DbDto.GenericTopologyEvent =>
            eventSeqId += 1
            dbDto.copy(event_sequential_id = eventSeqId)

          // we do not increase the event_seq_id here, because all the DbDto-s must have the same eventSeqId as the preceding Event
          case dbDto: DbDto.IdFilterDbDto =>
            dbDto.withEventSequentialId(eventSeqId)

          case dbDto: DbDto.TransactionMeta =>
            dbDto
              .copy(
                event_sequential_id_first = lastTransactionMetaEventSeqId + 1,
                event_sequential_id_last = eventSeqId,
                publication_time = publicationTime.underlying.micros,
              )
              .tap(_ => lastTransactionMetaEventSeqId = eventSeqId)

          case dbDto: DbDto.CommandCompletion =>
            dbDto.copy(publication_time = publicationTime.underlying.micros)

          case dbDto: DbDto.AcsCommitment =>
            eventSeqId += 1
            dbDto.copy(event_sequential_id = eventSeqId)

          case unChanged: DbDto.StringInterningDto => unChanged
          case unChanged: DbDto.SequencerIndexMoved => unChanged
        }

        // prune active contracts and recent strings so, that only remain which are not visible on DB for processing this batch
        current.ledgerEndBeforeInputMapping.foreach { ledgerEnd =>
          // TODO(#37258) define tolerance to keep the active contracts cache longer
          mutableDropWhile(activeContracts)(_.eventSeqId <= ledgerEnd.lastEventSeqId)
          mutableDropWhile(recentRawStrings)(_ <= ledgerEnd.lastStringInterningId)
        }

        current.copy(
          batch = newDbDtos ++ stringInterningDbDtos,
          updateBatch = current.updateBatch.copy(
            ledgerEnd = current.updateBatch.ledgerEnd.copy(
              lastEventSeqId = eventSeqId,
              lastStringInterningId = newLastStringInterningId,
              lastPublicationTime = publicationTime,
            ),
            eventCount = eventSeqId - previous.updateBatch.ledgerEnd.lastEventSeqId,
            contractStateEvents = Vector.empty, // built later
          ),
          missingDeactivatedActivations = missingDeactivatedActivationsBuilder.toVector,
        )
      }(executionContext),
    )

  @SuppressWarnings(Array("org.wartremover.warts.While"))
  def mutableDropWhile[T, U](
      linkedHashMap: mutable.LinkedHashMap[T, U]
  )(predicate: U => Boolean): Unit =
    while (
      linkedHashMap.headOption match {
        case Some((key, value)) if predicate(value) =>
          linkedHashMap.remove(key).discard
          true

        case _ => false
      }
    ) {}

  def dbPrepare(
      lastActivations: (Iterable[(SynchronizerId, Long)], Long) => Connection => Map[
        (SynchronizerId, Long),
        Long,
      ],
      ledgerEndCache: LedgerEndCache,
      dbDispatcher: DbDispatcher,
      resolveInternalContractIds: TraceContext => Iterable[ContractId] => Future[
        Map[ContractId, Long]
      ],
      executionContext: ExecutionContext,
      metrics: LedgerApiServerMetrics,
      logger: TracedLogger,
  ): ProcessingBatch => Future[Vector[(Option[DbDto], Option[UpdateBatch])]] = { batch =>
    val missingContracts = batch.missingDeactivatedActivations.map(_.contractId)
    implicit val ec: ExecutionContext = executionContext
    (if (missingContracts.isEmpty)
       Future.successful((Map.empty[ContractId, Long], Map.empty[(SynchronizerId, Long), Long]))
     else {
       implicit val loggingContextWithTrace: LoggingContextWithTrace =
         new LoggingContextWithTrace(LoggingEntries.empty, batch.updateBatch.batchTraceContext)
       for {
         resolvedInternalContractIds <- resolveInternalContractIds(
           batch.updateBatch.batchTraceContext
         )(
           missingContracts
         )
         missingActivationsWithInternalContractIds =
           batch.missingDeactivatedActivations.view
             .flatMap(mda =>
               resolvedInternalContractIds.get(mda.contractId) match {
                 case Some(internalContractId) =>
                   Some(mda.synchronizerId -> internalContractId)
                 case None =>
                   logger.warn(
                     s"internal_contract_id for contract ID:${mda.contractId} not found, deactivation reference cannot be computed"
                   )
                   None
               }
             )
             .toVector
         lastActivationsWithInternalContractIds <-
           (ledgerEndCache(), missingActivationsWithInternalContractIds) match {
             case (Some(ledgerEnd), missing) if missing.nonEmpty =>
               dbDispatcher.executeSql(metrics.index.db.lookupLastActivationsDbMetrics)(
                 lastActivations(missing, ledgerEnd.lastEventSeqId)
               )
             case _ =>
               Future.successful(Map.empty[(SynchronizerId, Long), Long])
           }
       } yield (resolvedInternalContractIds, lastActivationsWithInternalContractIds)
     }).map { case (resolvedInternalContractIds, lastActivationsWithInternalContractIds) =>
      val dtos = refillMissingDeactivatedActivations(
        metrics = metrics,
        logger = logger,
      )(resolvedInternalContractIds, lastActivationsWithInternalContractIds, batch)
      val updateBatch = batch.updateBatch.copy(
        contractStateEvents = buildContractStateEvents(dtos)
      )
      deconstruct(dtos, updateBatch)
    }
  }

  def deconstruct[A, B](batch: Vector[A], payload: B): Vector[(Option[A], Option[B])] =
    batch.lastOption
      .map(lastDbDto =>
        batch.view
          .dropRight(1)
          .map(dbDto => Some(dbDto) -> None)
          .appended(Some(lastDbDto) -> Some(payload))
          .toVector
      )
      .getOrElse(
        Vector(None -> Some(payload))
      )

  def refillMissingDeactivatedActivations(
      metrics: LedgerApiServerMetrics,
      logger: TracedLogger,
  )(
      resolvedInternalContractIds: Map[ContractId, Long],
      lastActivationsWithInternalContractIds: Map[(SynchronizerId, Long), Long],
      batch: ProcessingBatch,
  ): Vector[DbDto] = {
    val updatedMissingDeactivatedActivations =
      batch.missingDeactivatedActivations.view
        .map(mda =>
          mda ->
            resolvedInternalContractIds
              .get(mda.contractId)
              .flatMap(internalContractId =>
                lastActivationsWithInternalContractIds
                  .get(mda.synchronizerId -> internalContractId)
                  .map(lastActivationSequentialId =>
                    ActivationRef(
                      eventSeqId = lastActivationSequentialId,
                      internalContractId = internalContractId,
                    )
                  )
              )
        )
        .toMap
    def fillDeactivationRefFor(dbDto: DbDto.EventDeactivate): DbDto.EventDeactivate = {
      val synCon = dbDto.synCon
      def marker = s"deactivated event with type:${PersistentEventType.fromInt(
          dbDto.event_type
        )} offset:${dbDto.event_offset} nodeId:${dbDto.node_id} for synchronizerId:${dbDto.synchronizer_id} contractId:${dbDto.contract_id}"
      updatedMissingDeactivatedActivations.get(synCon) match {
        case None =>
          ErrorUtil.invalidState(
            s"Programming error: deactivation reference is missing for $marker, but lookup was not even initiated."
          )(ErrorLoggingContext.fromTracedLogger(logger)(batch.updateBatch.batchTraceContext))

        case Some(None) =>
          logger.warn(
            s"Activation is missing for a deactivation for $marker."
          )(batch.updateBatch.batchTraceContext)
          dbDto.withActivationRef(None)

        case Some(Some(deactivationReference)) =>
          dbDto.withActivationRef(Some(deactivationReference))
      }
    }

    val dbDtosWithDeactivationReferences = batch.batch.map {
      case deactivate: DbDto.EventDeactivate
          if deactivate.deactivated_event_sequential_id.isEmpty =>
        fillDeactivationRefFor(deactivate)

      case noChange => noChange
    }
    dbDtosWithDeactivationReferences.foreach {
      case deactivate: DbDto.EventDeactivate =>
        deactivate.deactivated_event_sequential_id.foreach { deactivated_event_sequential_id =>
          val distance = deactivate.event_sequential_id - deactivated_event_sequential_id
          metrics.indexer.deactivationDistances.update(distance)
        }
      case _ => ()
    }
    dbDtosWithDeactivationReferences
  }

  def batcher[Batch](
      batch: Vector[DbDto] => Batch
  )(inBatch: Iterable[(Option[DbDto], Option[UpdateBatch])]): DbBatch[Batch] = {
    val dbDtos = inBatch.view.flatMap(_._1)
    DbBatch(
      completedBatches = inBatch.view.flatMap(_._2).toVector,
      content = batch(dbDtos.toVector),
      usedInternalContractIds = dbDtos
        .collect {
          case event: DbDto.EventActivate => Some(event.internal_contract_id)
          case event: DbDto.EventVariousWitnessed => event.internal_contract_id
        }
        .flatten
        .toSet,
      batchSize = dbDtos.size,
    )
  }

  private def buildContractStateEvents(
      dbDtos: Vector[DbDto]
  ): Vector[ContractStateEvent] =
    dbDtos.flatMap {
      case activate: DbDto.EventActivate =>
        Some(
          ContractStateEvent.Activated(
            contractId = activate.notPersistedContractId,
            globalKey = activate.notPersistedContractKey,
            eventSequentialId = activate.event_sequential_id,
            isInitial = activate.event_type == PersistentEventType.Create.asInt,
          )
        )
      case deactivate: DbDto.EventDeactivate =>
        deactivate.deactivated_event_sequential_id.map { deactivatedEventSequentialId =>
          ContractStateEvent.Deactivated(
            contractId = deactivate.contract_id,
            globalKey = deactivate.notPersistedContractKey,
            deactivatedEventSequentialId = deactivatedEventSequentialId,
            isFinal = deactivate.event_type == PersistentEventType.ConsumingExercise.asInt,
          )
        }
      case _ => None
    }

  def ingester[Batch](
      ingestFunction: (Connection, Batch) => Unit,
      lockUsedContracts: Set[Long] => Connection => TraceContext => Set[Long],
      evictContractsFromCache: Iterable[Long] => Unit,
      reassignmentOffsetPersistence: ReassignmentOffsetPersistence,
      zeroDbBatch: Batch,
      dbDispatcher: DbDispatcher,
      executionContext: ExecutionContext,
      metrics: LedgerApiServerMetrics,
      logger: TracedLogger,
  )(implicit traceContext: TraceContext): DbBatch[Batch] => Future[DbBatch[Batch]] = { batch =>
    LoggingContextWithTrace.withNewLoggingContext(
      "updateOffsets" -> batch.completedBatches.flatMap(_.offsetsUpdates.map(_._1))
    ) { implicit loggingContext =>
      reassignmentOffsetPersistence
        .persist(
          batch.completedBatches.view.flatMap(_.offsetsUpdates).toVector,
          logger,
        )(loggingContext.traceContext)
        .flatMap { _ =>
          dbDispatcher.executeSql(metrics.indexer.ingestion) { connection =>
            metrics.indexer.updates
              .inc(batch.completedBatches.view.map(_.batchSize).sum.toLong)(MetricsContext.Empty)
            val missingContracts =
              lockUsedContracts(batch.usedInternalContractIds)(connection)(
                loggingContext.traceContext
              )
            if (missingContracts.nonEmpty) {
              logger.info(
                s"Found ${missingContracts.size} missing contracts during indexing. Likely because pruning. Restarting indexer to recover the missing contracts."
              )(loggingContext.traceContext)
              metrics.indexer.indexerRestartDueToMissingReferencedContracts.inc()
              // As stale cache entries in contract store could cause crash looping, we evict the cached entries here again as a last resort.
              // It is OK to evict, as we just had evidence that these do not exist (and never will, as the internal contract IDs increase
              // strictly monotonically).
              evictContractsFromCache(missingContracts)
              throw new ReferencedContractNotFoundException()
            }
            ingestFunction(connection, batch.content)
            batch.copy(
              content = zeroDbBatch, // not used anymore
              usedInternalContractIds = Set.empty, // not used anymore
            )
          }(new LoggingContextWithTrace(LoggingEntries.empty, traceContext))
        }(executionContext)
    }
  }

  def ledgerEndSynchronizerIndexFrom(
      synchronizerIndexes: Iterable[(SynchronizerId, SynchronizerIndex)]
  ): Map[SynchronizerId, SynchronizerIndex] =
    synchronizerIndexes.groupMapReduce(_._1)(_._2)(_ max _)

  private def storeLedgerEndUpdate(
      storeTailFunction: LedgerEnd => Connection => Unit,
      dbDispatcher: DbDispatcher,
      metrics: LedgerApiServerMetrics,
      logger: TracedLogger,
  )(implicit
      traceContext: TraceContext
  ): LedgerEnd => Future[Unit] =
    ledgerEnd =>
      LoggingContextWithTrace.withNewLoggingContext("updateOffset" -> ledgerEnd.lastOffset) {
        implicit loggingContext =>
          def synchronizerIndexesLog: String = ledgerEnd.synchronizerIndices.toVector
            .sortBy(_._1.toProtoPrimitive)
            .map { case (synchronizerId, synchronizerIndex) =>
              s"${synchronizerId.toProtoPrimitive.take(20).mkString} -> $synchronizerIndex"
            }
            .mkString("synchronizer-indexes: [", ", ", "]")

          dbDispatcher.executeSql(metrics.indexer.tailIngestion) { connection =>
            storeTailFunction(ledgerEnd)(connection)
            metrics.indexer.ledgerEndSequentialId
              .updateValue(ledgerEnd.lastEventSeqId)
            ledgerEnd.synchronizerIndices.foreach { case (synchronizerId, synchronizerIndex) =>
              withMetricLabels(Labels.synchronizerId -> synchronizerId.toProtoPrimitive)(
                implicit mc =>
                  metrics.indexer.lastReceivedRecordTime.updateValue(
                    synchronizerIndex.recordTime.toEpochMilli
                  )
              )
            }
            logger.debug(
              s"Ledger end updated in IndexDB $synchronizerIndexesLog ${loggingContext
                  .serializeFiltered("updateOffset")}."
            )(loggingContext.traceContext)
          }
      }

  def ingestTail[Batch](
      repairMode: Boolean,
      aggregatedLedgerEndForRepair: AtomicReference[Option[LedgerEnd]],
      storeLedgerEndF: LedgerEnd => Future[Unit],
      executionContext: ExecutionContext,
  ): Vector[DbBatch[Batch]] => Future[Option[TailBatch]] = { (batches: Vector[DbBatch[Batch]]) =>
    implicit val ec = executionContext
    Future {
      val completedBatches = batches.flatMap(_.completedBatches)
      for {
        ledgerEnd <- completedBatches.lastOption.map(last =>
          completedBatches
            .map(_.ledgerEnd)
            .reduceOption(LedgerEnd.combineUpdates)
            .getOrElse(last.ledgerEnd)
        )
        batchTraceContext <- completedBatches.lastOption.map(_.batchTraceContext)
      } yield TailBatch(ledgerEnd, batchTraceContext, completedBatches)
    }.flatMap {
      case Some(tailBatch) =>
        if (repairMode) {
          aggregateLedgerEndForRepair(aggregatedLedgerEndForRepair)(tailBatch.ledgerEnd)
          Future.successful(Some(tailBatch))
        } else {
          storeLedgerEndF(tailBatch.ledgerEnd).map(_ => Some(tailBatch))
        }
      case None => Future.successful(None)
    }
  }

  def aggregateLedgerEndForRepair(
      aggregatedLedgerEnd: AtomicReference[
        Option[LedgerEnd]
      ]
  ): LedgerEnd => Unit = batchLedgerEnd =>
    discard(
      aggregatedLedgerEnd.updateAndGet(aggregated =>
        Some(LedgerEnd.update(aggregated, batchLedgerEnd))
      )
    )

  private[parallel] def postProcess(
      processor: (Vector[PostPublishData], TraceContext) => Future[Unit],
      executionContext: ExecutionContext,
  ): TailBatch => Future[UpdateBatch] = { tailBatch =>
    implicit val ec: ExecutionContext = executionContext
    for {
      postPublishData <- Future {
        tailBatch.completedBatches.flatMap(batch =>
          batch.offsetsUpdates.flatMap { case (offset, update) =>
            PostPublishData.from(
              update,
              offset,
              batch.ledgerEnd.lastPublicationTime,
            )
          }
        )
      }
      _ <- processor(postPublishData, tailBatch.batchTraceContext)
    } yield UpdateBatch(
      ledgerEnd = tailBatch.ledgerEnd,
      batchSize = tailBatch.completedBatches.view.map(_.batchSize).sum,
      offsetsUpdates = tailBatch.completedBatches.flatMap(_.offsetsUpdates),
      eventCount = tailBatch.completedBatches.view.map(_.eventCount).sum,
      batchTraceContext = tailBatch.batchTraceContext,
      contractStateEvents = tailBatch.completedBatches.flatMap(_.contractStateEvents),
    )

  }

  def sequentialPostProcess(
      sequentialPostProcessor: Update => Unit
  ): TailBatch => TailBatch = { tailBatch =>
    tailBatch.completedBatches.flatMap(_.offsetsUpdates).foreach { case (_, update) =>
      sequentialPostProcessor(update)
    }
    tailBatch
  }

  def storePostProcessingEnd(
      storePostProcessEndFunction: Offset => Connection => Unit,
      dbDispatcher: DbDispatcher,
      metrics: LedgerApiServerMetrics,
      logger: TracedLogger,
  )(implicit traceContext: TraceContext): Offset => Future[Unit] = offset =>
    LoggingContextWithTrace.withNewLoggingContext("updateOffset" -> offset) {
      implicit loggingContext =>
        dbDispatcher.executeSql(metrics.indexer.postProcessingEndIngestion) { connection =>
          storePostProcessEndFunction(offset)(connection)
          logger.debug(
            s"Post Processing end updated in IndexDB, ${loggingContext.serializeFiltered("updateOffset")}."
          )(loggingContext.traceContext)
        }
    }

  def commitRepair(
      storeLedgerEndUpdate: LedgerEnd => Future[Unit],
      storePostProcessingEnd: Offset => Future[Unit],
      updateInMemoryState: LedgerEnd => Unit,
      aggregatedLedgerEnd: AtomicReference[
        Option[LedgerEnd]
      ],
      executionContext: ExecutionContext,
      logger: TracedLogger,
  )(implicit
      traceContext: TraceContext
  ): UpdateBatch => Future[UpdateBatch] = { batch =>
    implicit val ec = executionContext
    batch.offsetsUpdates.lastOption match {
      case Some((_, commitRepair: CommitRepair)) =>
        aggregatedLedgerEnd.get() match {
          case Some(ledgerEnd) =>
            for {
              // this order is important to respect crash recovery rules
              _ <- storeLedgerEndUpdate(ledgerEnd)
              _ <- storePostProcessingEnd(ledgerEnd.lastOffset)
              _ = updateInMemoryState(ledgerEnd)
              _ = commitRepair.persisted.trySuccess(())
            } yield {
              logger.info("Repair committed, Ledger End stored and updated successfully.")
              batch
            }
          case None =>
            val message = "Unexpectedly the Repair committed did not update the Ledger End."
            logger.error(message)
            Future.failed(new IllegalStateException(message))
        }

      case Some(_) =>
        Future.successful(batch)

      case None =>
        val message = "Unexpectedly encountered a zero-sized batch in ingestTail"
        logger.error(message)
        Future.failed(new IllegalStateException(message))
    }
  }

  class ReferencedContractNotFoundException
      extends RuntimeException(
        "Restarting indexer due to attempt to store events relying on missing internal contract IDs."
      )
}

trait ReassignmentOffsetPersistence {

  /** Performs updates of the reassignment store based on the specified `updates`.
    */
  def persist(
      updates: Seq[(Offset, Update)],
      tracedLogger: TracedLogger,
  )(implicit traceContext: TraceContext): Future[Unit]
}

object NoOpReassignmentOffsetPersistence extends ReassignmentOffsetPersistence {
  override def persist(
      updates: Seq[(Offset, Update)],
      tracedLogger: TracedLogger,
  )(implicit traceContext: TraceContext): Future[Unit] = Future.unit
}
