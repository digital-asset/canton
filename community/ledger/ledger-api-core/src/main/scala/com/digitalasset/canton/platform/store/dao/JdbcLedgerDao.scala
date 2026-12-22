// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.daml.ledger.api.v2.state_service.GetHostedPartiesResponse
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.CantonRequireTypes.String185
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.health.{HealthStatus, ReportsHealth}
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.ledger.api.util.PageTokenUtils
import com.digitalasset.canton.ledger.error.LedgerApiErrors
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.ledger.participant.state.index.{
  IndexerHostedPartyFilter,
  IndexerKnownPartiesPage,
  IndexerPartyDetails,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.*
import com.digitalasset.canton.platform.config.{
  ActiveContractsServiceStreamsConfig,
  HostedPartiesStreamsConfig,
  UpdatesStreamsConfig,
}
import com.digitalasset.canton.platform.store.*
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.PruningContractsBlockedException
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.DbLockMeta
import com.digitalasset.canton.platform.store.backend.{ParameterStorageBackend, ReadStorageBackend}
import com.digitalasset.canton.platform.store.cache.{AchsStateCache, LedgerEndCache}
import com.digitalasset.canton.platform.store.dao.events.*
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.platform.store.utils.QueueBasedConcurrencyLimiter
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.daml.lf.data.Ref
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.actor.Scheduler
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.{NotUsed, pattern}

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

private[platform] class JdbcLedgerDao(
    dbDispatcher: DbDispatcher & ReportsHealth,
    queryExecutionContext: ExecutionContext,
    commandExecutionContext: ExecutionContext,
    metrics: LedgerApiServerMetrics,
    readStorageBackend: ReadStorageBackend,
    parameterStorageBackend: ParameterStorageBackend,
    ledgerEndCache: LedgerEndCache,
    completionsPageSize: Int,
    activeContractsServiceStreamsConfig: ActiveContractsServiceStreamsConfig,
    updatesStreamsConfig: UpdatesStreamsConfig,
    hostedPartiesStreamsConfig: HostedPartiesStreamsConfig,
    stringInterning: StringInterning,
    participantId: Ref.ParticipantId,
    globalMaxEventIdQueries: Int,
    globalMaxEventPayloadQueries: Int,
    tracer: Tracer,
    val loggerFactory: NamedLoggerFactory,
    incompleteOffsets: (
        Offset,
        Option[Set[Ref.Party]],
        TraceContext,
    ) => FutureUnlessShutdown[Vector[Offset]],
    contractLoader: ContractLoader,
    lfValueTranslation: LfValueTranslation,
    contractStore: LedgerApiContractStore,
    achsStateCache: AchsStateCache,
    contractPruningBatchSize: PositiveInt,
    contractPruningMaxRetries: Int,
    contractPruningDelayBeforeRetry: FiniteDuration,
    scheduler: Scheduler,
    pruningDbLockMeta: DbLockMeta,
    contractPruningDbLockMeta: DbLockMeta,
)(implicit ec: ExecutionContext)
    extends LedgerReadDao
    with NamedLogging {

  private val pruningInProgress: AtomicBoolean = new AtomicBoolean(false)

  override def isPruningInProgress: Boolean = pruningInProgress.get()

  override def currentHealth(): HealthStatus = dbDispatcher.currentHealth()

  override def lookupParticipantId()(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[ParticipantId]] =
    dbDispatcher
      .executeSql(metrics.index.db.getParticipantId)(
        parameterStorageBackend.ledgerIdentity(_).map(_.participantId)
      )

  override def getParties(
      parties: Seq[Party]
  )(implicit loggingContext: LoggingContextWithTrace): Future[List[IndexerPartyDetails]] =
    if (parties.isEmpty)
      Future.successful(List.empty)
    else
      dbDispatcher
        .executeSql(metrics.index.db.loadParties)(
          readStorageBackend.partyStorageBackend.parties(parties)
        )

  override def listKnownParties(
      fromExcl: Option[Party],
      filterParty: Option[String185],
      maxResults: Int,
      validAtEventSeqId: Option[Long],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[IndexerKnownPartiesPage] =
    // The first page pins the ledger end, so subsequent pages see the same topology state.
    validAtEventSeqId.orElse(ledgerEndCache().map(_.lastEventSeqId)) match {
      case None =>
        // Empty ledger: no topology events exist yet.
        Future.successful(IndexerKnownPartiesPage(parties = Nil, validAtEventSeqId = 0L))
      case Some(snapshotEventSeqId) =>
        queryValidRange.withEventSeqIdNotAfterLedgerEnd(
          eventSeqId = snapshotEventSeqId,
          errorLedgerEnd = latestEventSeqId =>
            s"Listing known parties at event sequential ID $snapshotEventSeqId is not possible, as it is beyond the ledger end event sequential ID $latestEventSeqId.",
        )(
          dbDispatcher.executeSql(metrics.index.db.loadAllParties) { connection =>
            IndexerKnownPartiesPage(
              parties = readStorageBackend.partyStorageBackend.knownParties(
                fromExcl = fromExcl,
                filterString = filterParty,
                maxResults = maxResults,
                validAtEventSeqId = snapshotEventSeqId,
              )(connection),
              validAtEventSeqId = snapshotEventSeqId,
            )
          }
        )
    }

  override def hostedParties(
      filter: IndexerHostedPartyFilter,
      validAt: Offset,
      fromExcl: Option[Party],
      limit: Option[Int],
      continuationChecksum: PageTokenUtils.Checksum,
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Source[GetHostedPartiesResponse, NotUsed] =
    hostedPartiesStreamReader.streamHostedParties(
      filter = filter,
      validAt = validAt,
      fromExcl = fromExcl,
      limit = limit,
      continuationChecksum = continuationChecksum,
    )

  private def ensurePruningIsNotInProgress[T](
      f: => Future[T]
  )(implicit loggingContext: LoggingContextWithTrace): Future[T] =
    if (!pruningInProgress.getAndSet(true)) {
      f.thereafter(_ => pruningInProgress.set(false))
    } else {
      Future.failed(
        RequestValidationErrors.ParticipantPruningInProgress
          .Reject()(errorLoggingContext(loggingContext.traceContext))
          .asGrpcError
      )
    }

  /** Prunes the events and command completions tables.
    *
    * @param pruneUpToInclusive
    *   Offset up to which to prune archived history inclusively.
    */
  override def prune(
      previousPruneUpToInclusive: Option[Offset],
      previousIncompleteReassignmentOffsets: Vector[Offset],
      pruneUpToInclusive: Offset,
      incompleteReassignmentOffsets: Vector[Offset],
  )(implicit loggingContext: LoggingContextWithTrace): Future[Unit] =
    // The pruning offset cache's disable/re-enable cycle requires that pruning requests
    // do not run concurrently.
    ensurePruningIsNotInProgress {
      logger.info(s"Pruning the Ledger API Server Index DB up to ${pruneUpToInclusive.unwrap}.")

      implicit val ec: ExecutionContext = commandExecutionContext

      val indexDbPruningF = if (previousPruneUpToInclusive.exists(_ >= pruneUpToInclusive)) {
        logger.info(
          s"Already at $previousPruneUpToInclusive, nothing to prune in Ledger API Server Index DB."
        )
        Future.unit
      } else {
        dbDispatcher
          .executeSql(metrics.index.db.pruneDbMetrics) { conn =>
            // verifying pruning is continuous
            val prunedUpToInDb = parameterStorageBackend.prunedUpToInclusive(conn)
            if (prunedUpToInDb != previousPruneUpToInclusive) {
              throw new IllegalStateException(
                s"Previous pruned up to ($previousPruneUpToInclusive) is different from the current pruning offset in DB ($prunedUpToInDb)"
              )
            }

            readStorageBackend.eventStorageBackend.pruneEvents(
              previousPruneUpToInclusive = previousPruneUpToInclusive,
              previousIncompleteReassignmentOffsets = previousIncompleteReassignmentOffsets,
              pruneUpToInclusive = pruneUpToInclusive,
              incompleteReassignmentOffsets = incompleteReassignmentOffsets,
              pruningDbLockMeta = pruningDbLockMeta,
              contractPruningDbLockMeta = contractPruningDbLockMeta,
            )(
              conn,
              loggingContext.traceContext,
            )

            readStorageBackend.completionStorageBackend.pruneCompletions(pruneUpToInclusive)(
              conn,
              loggingContext.traceContext,
            )
            parameterStorageBackend.updatePrunedUptoInclusive(
              pruneUpToInclusive
            )(conn)
            // Disable the cache before the transaction is committed to avoid fetching stale values.
            pruningOffsetService.disableCache()
          }
          .thereafter { _ =>
            pruningOffsetService.reEnableCache()
          }
          .flatMap(_ =>
            dbDispatcher.executeSql(metrics.index.db.vacuumAndReindexPruningTableDbMetrics) {
              implicit conn =>
                readStorageBackend.eventStorageBackend.vacuumAndReindexPruningTable()
            }
          )
          .thereafter {
            case Success(_) =>
              logger.info(
                s"Completed pruning of the ledger api server index db"
              )
            case Failure(ex) =>
              logger.warn("Pruning failed", ex)
          }
      }

      indexDbPruningF.flatMap(_ =>
        pattern
          .retry(
            attempt = () => pruneContracts(),
            shouldRetry = (_: Unit, t: Throwable) =>
              t match {
                case _: PruningContractsBlockedException => true
                case _ => false
              },
            attempts = contractPruningMaxRetries + 1,
            delayFunction = attempt => {
              // recording the retry count of this pruning operation
              metrics.services.pruning.contractPruningRetried
                .update(attempt.toLong)(MetricsContext.Empty)
              // fix delay between retries
              Some(contractPruningDelayBeforeRetry)
            },
          )(commandExecutionContext, scheduler)
          .transform {
            case Success(()) =>
              logger.info(s"Completed pruning of contracts")
              Success(())
            case Failure(_: PruningContractsBlockedException) =>
              metrics.services.pruning.contractPruningBlocked.inc()
              Failure(
                LedgerApiErrors.ParticipantContractPruningBlocked
                  .Reject(
                    retries = contractPruningMaxRetries,
                    delay = contractPruningDelayBeforeRetry,
                  )
                  .asGrpcError
              )
            case Failure(t) =>
              logger.warn("Pruning of contracts failed", t)
              Failure(t)
          }
      )
    }

  private def pruneContracts()(implicit loggingContext: LoggingContextWithTrace): Future[Unit] =
    dbDispatcher
      .executeSql(
        metrics.index.db.pruneContractsDbMetrics
      )(implicit conn =>
        readStorageBackend.eventStorageBackend.pruneContracts(
          contractPruningBatchSize = contractPruningBatchSize,
          contractPruningDbLockMeta = contractPruningDbLockMeta,
        )
      )
      .flatMap { case (prunedInternalContractIds, thereIsMoreToPrune) =>
        contractStore.contractsPruned(prunedInternalContractIds)
        if (thereIsMoreToPrune) {
          pruneContracts()
        } else {
          dbDispatcher.executeSql(
            metrics.index.db.vacuumAndReindexContractPruningTableDbMetrics
          )(implicit conn =>
            readStorageBackend.eventStorageBackend.vacuumAndReindexContractPruningTable()
          )
        }
      }

  override def indexDbPrunedUpTo(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[Option[Offset]] =
    pruningOffsetService.pruningOffset

  private val pruningOffsetService: PruningOffsetServiceImpl = new PruningOffsetServiceImpl(
    fetchFromDb = traceContext => {
      dbDispatcher.executeSql(metrics.index.db.fetchPruningOffsetsMetrics)(
        parameterStorageBackend.prunedUpToInclusive
      )(LoggingContextWithTrace(loggerFactory)(traceContext))
    },
    loggerFactory = loggerFactory,
  )

  private val queryValidRange = QueryValidRangeImpl(
    ledgerEndCache = ledgerEndCache,
    pruningOffsetService = pruningOffsetService,
    loggerFactory = loggerFactory,
  )

  private val globalIdQueriesLimiter = new QueueBasedConcurrencyLimiter(
    parallelism = globalMaxEventIdQueries,
    executionContext = queryExecutionContext,
  )

  private val globalPayloadQueriesLimiter = new QueueBasedConcurrencyLimiter(
    parallelism = globalMaxEventPayloadQueries,
    executionContext = queryExecutionContext,
  )

  private val acsReader = new ACSReader(
    config = activeContractsServiceStreamsConfig,
    globalIdQueriesLimiter = globalIdQueriesLimiter,
    globalPayloadQueriesLimiter = globalPayloadQueriesLimiter,
    dispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    lfValueTranslation = lfValueTranslation,
    contractStore = contractStore,
    achsStateCache = achsStateCache,
    incompleteOffsets = incompleteOffsets,
    metrics = metrics,
    tracer = tracer,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val hostedPartiesStreamReader = new HostedPartiesStreamReader(
    config = hostedPartiesStreamsConfig,
    globalIdQueriesLimiter = globalIdQueriesLimiter,
    globalPayloadQueriesLimiter = globalPayloadQueriesLimiter,
    dbDispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    partyStorageBackend = readStorageBackend.partyStorageBackend,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    stringInterning = stringInterning,
    participantId = participantId,
    metrics = metrics,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val topologyTransactionsStreamReader = new TopologyTransactionsStreamReader(
    globalIdQueriesLimiter = globalIdQueriesLimiter,
    globalPayloadQueriesLimiter = globalPayloadQueriesLimiter,
    dbDispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    metrics = metrics,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val acsCommitmentsStreamReader = new AcsCommitmentsStreamReader(
    globalIdQueriesLimiter = globalIdQueriesLimiter,
    globalPayloadQueriesLimiter = globalPayloadQueriesLimiter,
    dbDispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    metrics = metrics,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val updatesStreamReader = new UpdatesStreamReader(
    config = updatesStreamsConfig,
    globalIdQueriesLimiter = globalIdQueriesLimiter,
    globalPayloadQueriesLimiter = globalPayloadQueriesLimiter,
    dbDispatcher = dbDispatcher,
    queryValidRange = queryValidRange,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    lfValueTranslation = lfValueTranslation,
    contractStore = contractStore,
    metrics = metrics,
    tracer = tracer,
    topologyTransactionsStreamReader = topologyTransactionsStreamReader,
    acsCommitmentsStreamReader = acsCommitmentsStreamReader,
    pruningOffsetService = pruningOffsetService,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val topologyTransactionPointwiseReader = new TopologyTransactionPointwiseReader(
    dbDispatcher = dbDispatcher,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    metrics = metrics,
    lfValueTranslation = lfValueTranslation,
    queryValidRange = queryValidRange,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val transactionPointwiseReader = new TransactionOrReassignmentPointwiseReader(
    dbDispatcher = dbDispatcher,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    metrics = metrics,
    lfValueTranslation = lfValueTranslation,
    queryValidRange = queryValidRange,
    contractStore = contractStore,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  private val updatePointwiseReader = new UpdatePointwiseReader(
    dbDispatcher = dbDispatcher,
    eventStorageBackend = readStorageBackend.eventStorageBackend,
    parameterStorageBackend = parameterStorageBackend,
    metrics = metrics,
    transactionPointwiseReader = transactionPointwiseReader,
    topologyTransactionPointwiseReader = topologyTransactionPointwiseReader,
    loggerFactory = loggerFactory,
  )(queryExecutionContext)

  override val updateReader: UpdateReader =
    new UpdateReader(
      dispatcher = dbDispatcher,
      queryValidRange = queryValidRange,
      eventStorageBackend = readStorageBackend.eventStorageBackend,
      metrics = metrics,
      updatesStreamReader = updatesStreamReader,
      updatePointwiseReader = updatePointwiseReader,
      acsReader = acsReader,
    )(queryExecutionContext)

  override val contractsReader: ContractsReader =
    ContractsReader(
      contractLoader,
      dbDispatcher,
      metrics,
      readStorageBackend.contractStorageBackend,
      loggerFactory,
    )(commandExecutionContext)

  override def eventsReader: LedgerDaoEventsReader =
    new EventsReader(
      dbDispatcher = dbDispatcher,
      eventStorageBackend = readStorageBackend.eventStorageBackend,
      parameterStorageBackend = parameterStorageBackend,
      metrics = metrics,
      lfValueTranslation = lfValueTranslation,
      contractStore = contractStore,
      ledgerEndCache = ledgerEndCache,
      loggerFactory = loggerFactory,
    )(queryExecutionContext)

  override val completions: CommandCompletionsReader =
    new CommandCompletionsReader(
      dbDispatcher,
      readStorageBackend.completionStorageBackend,
      queryValidRange,
      metrics,
      pageSize = completionsPageSize,
      loggerFactory,
    )

}

private[platform] object JdbcLedgerDao {

  val acceptType = "accept"
  val rejectType = "reject"
}
