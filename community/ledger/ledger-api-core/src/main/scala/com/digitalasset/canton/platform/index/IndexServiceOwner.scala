// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.index

import com.daml.ledger.resources.{Resource, ResourceContext, ResourceOwner}
import com.daml.resources.ProgramResource.StartupException
import com.digitalasset.canton.data.Offset
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.ledger.error.IndexErrors.IndexDbException
import com.digitalasset.canton.ledger.participant.state.index.IndexService
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, HasSynchronizeWithClosing}
import com.digitalasset.canton.logging
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.InMemoryState
import com.digitalasset.canton.platform.apiserver.TimedIndexService
import com.digitalasset.canton.platform.config.{IndexServiceConfig, UpdateServiceConfig}
import com.digitalasset.canton.platform.index.IndexServiceOwner.GetPackagePreferenceForViewsUpgrading
import com.digitalasset.canton.platform.store.backend.common.MismatchException
import com.digitalasset.canton.platform.store.backend.common.QueryStrategy.DbLockMeta
import com.digitalasset.canton.platform.store.cache.*
import com.digitalasset.canton.platform.store.dao.events.{
  BufferedUpdateReader,
  ContractLoader,
  LfValueTranslation,
}
import com.digitalasset.canton.platform.store.dao.{
  BufferedCommandCompletionsReader,
  JdbcLedgerDao,
  LedgerReadDao,
}
import com.digitalasset.canton.platform.store.interning.StringInterning
import com.digitalasset.canton.platform.store.{DbSupport, LedgerApiContractStore}
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.retry
import com.digitalasset.daml.lf.data.Ref
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.actor.Scheduler
import org.apache.pekko.stream.Materializer

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, ExecutionContextExecutorService, Future}
import scala.util.control.NoStackTrace

final class IndexServiceOwner(
    config: IndexServiceConfig,
    dbSupport: DbSupport,
    metrics: LedgerApiServerMetrics,
    participantId: Ref.ParticipantId,
    inMemoryState: InMemoryState,
    tracer: Tracer,
    val loggerFactory: NamedLoggerFactory,
    incompleteOffsets: (
        Offset,
        Option[Set[Ref.Party]],
        TraceContext,
    ) => FutureUnlessShutdown[Vector[Offset]],
    contractLoader: ContractLoader,
    getPackageMetadataSnapshot: ErrorLoggingContext => PackageMetadata,
    getPackagePreference: GetPackagePreferenceForViewsUpgrading,
    lfValueTranslation: LfValueTranslation,
    queryExecutionContext: ExecutionContextExecutorService,
    commandExecutionContext: ExecutionContextExecutorService,
    participantContractStore: LedgerApiContractStore,
    materializer: Materializer,
    updateServiceConfig: UpdateServiceConfig,
    scheduler: Scheduler,
) extends ResourceOwner[IndexService]
    with NamedLogging {
  private val initializationRetryDelay = 100.millis
  private val initializationMaxRetries = 3000 // give up after 5min

  def acquire()(implicit context: ResourceContext): Resource[IndexService] = {
    val ledgerDao = createLedgerReadDao(
      participantId = participantId,
      ledgerEndCache = inMemoryState.ledgerEndCache,
      achsStateCache = inMemoryState.achsStateCache,
      stringInterning = inMemoryState.stringInterningView,
      contractLoader = contractLoader,
      lfValueTranslation = lfValueTranslation,
      queryExecutionContext = queryExecutionContext,
      commandExecutionContext = commandExecutionContext,
    )
    for {
      _ <- Resource.fromFuture(verifyParticipantId(ledgerDao))
      _ <- Resource.fromFuture(waitForInMemoryStateInitialization())

      contractStore = new MutableCacheBackedContractStore(
        ledgerDao.contractsReader,
        contractStateCaches = inMemoryState.contractStateCaches,
        loggerFactory = loggerFactory,
        contractStore = participantContractStore,
        ledgerEndCache = inMemoryState.ledgerEndCache,
        maxLookupLimit = config.maxLookupLimit,
      )(commandExecutionContext)

      bufferedTransactionsReader = BufferedUpdateReader(
        delegate = ledgerDao.updateReader,
        updatesBuffer = inMemoryState.inMemoryFanoutBuffer,
        lfValueTranslation = lfValueTranslation,
        metrics = metrics,
        eventProcessingParallelism = config.bufferedEventsProcessingParallelism,
        loggerFactory = loggerFactory,
      )(queryExecutionContext)

      acsChangesReader = new AcsChangesReader(
        updatesReader = bufferedTransactionsReader,
        dbDispatcher = dbSupport.dbDispatcher,
        eventStorageBackend = dbSupport.storageBackendFactory
          .readStorageBackend(
            participantId,
            inMemoryState.ledgerEndCache,
            inMemoryState.stringInterningView,
          )
          .eventStorageBackend,
        metrics = metrics,
      )(commandExecutionContext)

      bufferedCommandCompletionsReader = BufferedCommandCompletionsReader(
        inMemoryFanoutBuffer = inMemoryState.inMemoryFanoutBuffer,
        dbReader = ledgerDao.completions,
        metrics = metrics,
        loggerFactory = loggerFactory,
      )(queryExecutionContext)

      indexService = new IndexServiceImpl(
        participantId = participantId,
        ledgerDao = ledgerDao,
        updatesReader = bufferedTransactionsReader,
        acsChangesReader = acsChangesReader,
        commandCompletionsReader = bufferedCommandCompletionsReader,
        contractStore = contractStore,
        pruneBuffers = inMemoryState.inMemoryFanoutBuffer.prune,
        dispatcher = () => inMemoryState.dispatcherState.getDispatcher,
        fetchOffsetCheckpoint = () => inMemoryState.offsetCheckpointCache.getOffsetCheckpoint,
        getPackageMetadataSnapshot = getPackageMetadataSnapshot,
        metrics = metrics,
        loggerFactory = loggerFactory,
        idleStreamOffsetCheckpointTimeout = config.idleStreamOffsetCheckpointTimeout,
        getPreferredPackages = getPackagePreference,
        materializer = materializer,
        executionContext = commandExecutionContext,
        ledgerEndCache = inMemoryState.ledgerEndCache,
        updateServiceConfig = updateServiceConfig,
        maxRejectedCompletionsByHash = config.maxRejectedCompletionsByHash,
        acsFilteringParallelism = config.acsFilteringParallelism,
        lapiContractStore = participantContractStore,
      )
    } yield new TimedIndexService(indexService, metrics)
  }

  private def waitForInMemoryStateInitialization()(implicit
      executionContext: ExecutionContext
  ): Future[Unit] = {
    implicit val loggingContext: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContext.empty)
    implicit val success = retry.Success.always
    retry
      .Pause(
        logger = logger,
        operationName = "Participant in-memory state initialization",
        maxRetries = initializationMaxRetries,
        delay = initializationRetryDelay,
        hasSynchronizeWithClosing = HasSynchronizeWithClosing.NeverClosing,
      )
      .applyFut(
        if (inMemoryState.initialized) Future.unit else Future.failed(InMemoryStateNotInitialized),
        new retry.ExceptionRetryPolicy {
          override protected def determineExceptionErrorKind(
              exception: Throwable,
              logger: TracedLogger,
          )(implicit
              tc: TraceContext
          ): retry.ErrorKind = exception match {
            case InMemoryStateNotInitialized => retry.ErrorKind.NoSuccessErrorKind
            case _ => retry.ErrorKind.FatalErrorKind
          }
        },
      )
      .map(_ => ())
  }

  private def verifyParticipantId(
      ledgerDao: LedgerReadDao
  )(implicit
      executionContext: ExecutionContext
  ): Future[Unit] = {
    // If the index database is not yet fully initialized,
    // querying for the participant ID will throw different errors,
    // depending on the database, and how far the initialization is.
    case object VerifyParticipantIdRetryPolicy extends retry.ExceptionRetryPolicy {
      override protected def determineExceptionErrorKind(
          exception: Throwable,
          logger: TracedLogger,
      )(implicit
          tc: TraceContext
      ): retry.ErrorKind = exception match {
        case _: IndexDbException => retry.ErrorKind.NoSuccessErrorKind
        case _: ParticipantIdNotFoundException => retry.ErrorKind.NoSuccessErrorKind
        case _: MismatchException.ParticipantId => retry.ErrorKind.FatalErrorKind
        case _ => retry.ErrorKind.FatalErrorKind
      }
    }

    implicit val loggingContext: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContext.empty)
    implicit val success = retry.Success.always
    retry
      .Pause(
        logger = logger,
        operationName = "Verify participant ID",
        maxRetries = initializationMaxRetries,
        delay = initializationRetryDelay,
        hasSynchronizeWithClosing = HasSynchronizeWithClosing.NeverClosing,
      )
      .applyFut(
        ledgerDao
          .lookupParticipantId()
          .flatMap {
            case Some(ParticipantId(`participantId`)) =>
              logger.info(s"Found existing participant with ID: $participantId`")
              Future.unit
            case Some(foundParticipantId) =>
              Future.failed(
                new MismatchException.ParticipantId(
                  foundParticipantId,
                  ParticipantId(participantId),
                ) with StartupException
              )
            case None =>
              logger.info(
                s"Participant ID not found in the index database. Retrying again in $initializationRetryDelay."
              )
              Future.failed(new ParticipantIdNotFoundException())
          },
        VerifyParticipantIdRetryPolicy,
      )
      .map(_ => ())
  }

  private def createLedgerReadDao(
      participantId: Ref.ParticipantId,
      ledgerEndCache: LedgerEndCache,
      achsStateCache: AchsStateCache,
      stringInterning: StringInterning,
      contractLoader: ContractLoader,
      lfValueTranslation: LfValueTranslation,
      queryExecutionContext: ExecutionContextExecutorService,
      commandExecutionContext: ExecutionContextExecutorService,
  ): LedgerReadDao =
    new JdbcLedgerDao(
      dbDispatcher = dbSupport.dbDispatcher,
      queryExecutionContext = queryExecutionContext,
      commandExecutionContext = commandExecutionContext,
      metrics = metrics,
      readStorageBackend = dbSupport.storageBackendFactory
        .readStorageBackend(participantId, ledgerEndCache, stringInterning),
      parameterStorageBackend =
        dbSupport.storageBackendFactory.createParameterStorageBackend(stringInterning),
      ledgerEndCache = ledgerEndCache,
      completionsPageSize = config.completionsPageSize,
      activeContractsServiceStreamsConfig = config.activeContractsServiceStreams,
      updatesStreamsConfig = config.updatesStreams,
      hostedPartiesStreamsConfig = config.hostedPartiesStreams,
      stringInterning = stringInterning,
      participantId = participantId,
      globalMaxEventIdQueries = config.globalMaxEventIdQueries,
      globalMaxEventPayloadQueries = config.globalMaxEventPayloadQueries,
      tracer = tracer,
      loggerFactory = loggerFactory,
      incompleteOffsets = incompleteOffsets,
      contractLoader = contractLoader,
      lfValueTranslation = lfValueTranslation,
      contractStore = participantContractStore,
      achsStateCache = achsStateCache,
      contractPruningBatchSize = config.contractPruningBatchSize,
      contractPruningMaxRetries = config.contractPruningMaxRetries,
      contractPruningDelayBeforeRetry = config.contractPruningDelayBeforeRetry.underlying,
      contractPruningDbLockMeta = DbLockMeta(
        lockDescription = "exclusive table lock on contract pruning table",
        timeoutConfig = "index-service-config.contract-pruning-db-lock-timeout",
        timeoutMillis = config.contractPruningDbLockTimeout.underlying.toMillis.toInt,
        timer = metrics.index.db.acquireContractPruningLock,
      ),
      pruningDbLockMeta = DbLockMeta(
        lockDescription = "exclusive table lock on pruning table",
        timeoutConfig = "index-service-config.pruning-db-lock-timeout",
        timeoutMillis = config.pruningDbLockTimeout.underlying.toMillis.toInt,
        timer = metrics.index.db.acquirePruningLock,
      ),
      scheduler = scheduler,
    )(queryExecutionContext)

  private object InMemoryStateNotInitialized extends NoStackTrace
}

object IndexServiceOwner {

  trait GetPackagePreferenceForViewsUpgrading {

    /** @param packageName
      *   the package-name for which the preference is requested
      * @param candidatePackageIds
      *   the candidate package-ids restriction
      * @param candidatePackageIdsDescription
      *   a description of the candidate package-ids restriction
      * @param loggingContext
      *   the logging context for the request
      */
    def apply(
        packageName: Ref.PackageName,
        candidatePackageIds: Set[Ref.PackageId],
        candidatePackageIdsDescription: String,
        loggingContext: logging.LoggingContextWithTrace,
    ): FutureUnlessShutdown[Either[String, Ref.PackageId]]
  }
}
