// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.ledger.api

import com.daml.ledger.resources.ResourceOwner
import com.daml.logging.entries.LoggingEntries
import com.daml.metrics.DatabaseMetrics
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config.{ProcessingTimeout, QueryCostMonitoringConfig, StorageConfig}
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.participant.state.SynchronizerIndex
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory}
import com.digitalasset.canton.metrics.{DbStorageMetrics, LedgerApiServerMetrics}
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore.LastSynchronizerOffset
import com.digitalasset.canton.platform.config.{ServerRole, StringInterningConfig}
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.{
  RawParticipantAuthorization,
  SequentialIdBatch,
  SynchronizerOffset,
}
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.interning.{
  PersistenceBasedRawStringInterningReader,
  StringInterningImpl,
}
import com.digitalasset.canton.platform.store.{DbSupport, FlywayMigrations}
import com.digitalasset.canton.platform.{ResourceCloseable, ResourceOwnerFlagCloseableOps}
import com.digitalasset.canton.resource.{DbStorage, Storage}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{LedgerParticipantId, config}
import com.google.common.annotations.VisibleForTesting
import org.apache.pekko.stream.Materializer

import java.sql.Connection
import java.util.concurrent.ScheduledExecutorService
import scala.concurrent.{ExecutionContext, Future}

class LedgerApiStore(
    val ledgerApiDbSupport: DbSupport,
    val ledgerApiStorage: LedgerApiStorage,
    val ledgerEndCache: MutableLedgerEndCache,
    val stringInterning: StringInterningImpl,
    val metrics: LedgerApiServerMetrics,
    val loggerFactory: NamedLoggerFactory,
    val timeouts: ProcessingTimeout,
    val storageMetricsOpt: Option[DbStorageMetrics],
    val logQueryCostOpt: Option[QueryCostMonitoringConfig],
    val schedulerOpt: Option[ScheduledExecutorService],
) extends ResourceCloseable {
  private val integrityStorageBackend =
    ledgerApiDbSupport.storageBackendFactory.createIntegrityStorageBackend
  private val parameterStorageBackend =
    ledgerApiDbSupport.storageBackendFactory.createParameterStorageBackend(stringInterning)
  private val eventStorageBackend =
    ledgerApiDbSupport.storageBackendFactory.createEventStorageBackend(
      ledgerEndCache,
      stringInterning,
    )
  private def executeSql[T](databaseMetrics: DatabaseMetrics)(
      sql: Connection => T
  )(implicit traceContext: TraceContext): Future[T] =
    ledgerApiDbSupport.dbDispatcher.executeSql(databaseMetrics)(sql)(
      new LoggingContextWithTrace(LoggingEntries.empty, traceContext)
    )

  private def executeSqlUS[T](databaseMetrics: DatabaseMetrics)(
      sql: Connection => T
  )(implicit traceContext: TraceContext, ec: ExecutionContext): FutureUnlessShutdown[T] =
    FutureUnlessShutdown.outcomeF(
      ledgerApiDbSupport.dbDispatcher.executeSql(databaseMetrics)(sql)(
        new LoggingContextWithTrace(LoggingEntries.empty, traceContext)
      )
    )

  @VisibleForTesting
  def verifyIntegrity(failForEmptyDB: Boolean = true)(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Unit] =
    executeSqlUS(DatabaseMetrics.ForTesting("checkIntegrity"))(
      integrityStorageBackend.verifyIntegrity(failForEmptyDB, ledgerApiStorage.inMemoryCantonStore)
    )

  @VisibleForTesting
  def moveLedgerEndBackToScratch()(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Unit] =
    executeSqlUS(DatabaseMetrics.ForTesting("onlyForTestingMoveLedgerEndBackToScratch"))(
      integrityStorageBackend.moveLedgerEndBackToScratch()
    )

  @VisibleForTesting
  def numberOfAcceptedTransactionsFor(synchronizerId: SynchronizerId)(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Int] =
    executeSqlUS(DatabaseMetrics.ForTesting("numberOfAcceptedTransactionsFor"))(
      integrityStorageBackend.numberOfAcceptedTransactionsFor(synchronizerId)
    )

  /** The latest SynchronizerIndex for a synchronizerId until all events are processed fully and
    * published to the Ledger API DB and in memory state.
    *
    * Reads the in-memory cache, so it's only fresh if a live indexer is attached to keep it
    * updated. Use [[cleanSynchronizerIndexFromDb]] otherwise (in tests, lightweight helpers or
    * inspection code where the caller isn't backed by a live indexer keeping the cache up to date).
    */
  def cleanSynchronizerIndex(
      synchronizerId: SynchronizerId
  ): Option[SynchronizerIndex] =
    ledgerEndCache().flatMap(_.synchronizerIndices.get(synchronizerId))

  /** Like [[cleanSynchronizerIndex]], but reads fresh from the database instead of the cache. Use
    * this in tests/inspection classes if the caller isn't backed by a live indexer keeping the
    * cache up to date.
    */
  @VisibleForTesting
  def cleanSynchronizerIndexFromDb(
      synchronizerId: SynchronizerId
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerIndex]] =
    executeSqlUS(DatabaseMetrics.ForTesting("cleanSynchronizerIndexFromDb"))(
      parameterStorageBackend.ledgerEnd
    ).map(_.flatMap(_.synchronizerIndices.get(synchronizerId)))

  def ledgerEnd: Option[LedgerEnd] = ledgerEndCache()

  def topologyPartyEventBatch(eventSequentialIds: SequentialIdBatch)(implicit
      traceContext: TraceContext
  ): Future[Vector[RawParticipantAuthorization]] =
    executeSql(metrics.index.db.getTopologyEventOffsetPublishedOnRecordTime)(
      eventStorageBackend.topologyPartyEventBatch(eventSequentialIds)
    )

  def topologyEventOffsetPublishedOnRecordTime(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): Future[Option[Offset]] =
    executeSql(metrics.index.db.getTopologyEventOffsetPublishedOnRecordTime)(
      eventStorageBackend.topologyEventOffsetPublishedOnRecordTime(synchronizerId, recordTime)
    )

  def firstSynchronizerOffsetAfterOrAt(
      synchronizerId: SynchronizerId,
      afterOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.firstSynchronizerOffsetAfterOrAt)(
      eventStorageBackend.firstSynchronizerOffsetAfterOrAt(
        synchronizerId,
        afterOrAtRecordTimeInclusive.underlying,
      )
    )

  def lastSynchronizerOffsetBeforeOrAt(
      synchronizerId: SynchronizerId,
      beforeOrAtOffsetInclusive: Offset,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.lastSynchronizerOffsetBeforeOrAt)(
      eventStorageBackend.lastSynchronizerOffsetBeforeOrAt(
        Some(synchronizerId),
        beforeOrAtOffsetInclusive,
      )
    )

  def lastSynchronizerOffsetBeforeOrAt(
      beforeOrAtOffsetInclusive: Offset
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.lastSynchronizerOffsetBeforeOrAt)(
      eventStorageBackend.lastSynchronizerOffsetBeforeOrAt(None, beforeOrAtOffsetInclusive)
    )

  def synchronizerOffset(offset: Offset)(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.synchronizerOffset)(
      eventStorageBackend.synchronizerOffset(offset)
    )

  def firstSynchronizerOffsetAfterOrAtPublicationTime(
      afterOrAtPublicationTimeInclusive: CantonTimestamp
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.firstSynchronizerOffsetAfterOrAtPublicationTime)(
      eventStorageBackend.firstSynchronizerOffsetAfterOrAtPublicationTime(
        afterOrAtPublicationTimeInclusive.underlying
      )
    )

  def lastSynchronizerOffsetBeforeOrAtPublicationTime(
      beforeOrAtPublicationTimeInclusive: CantonTimestamp
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[SynchronizerOffset]] =
    executeSqlUS(metrics.index.db.lastSynchronizerOffsetBeforeOrAtPublicationTime)(
      eventStorageBackend.lastSynchronizerOffsetBeforeOrAtPublicationTime(
        beforeOrAtPublicationTimeInclusive.underlying
      )
    )

  def lastSynchronizerOffsetBeforeOrAtRecordTime(
      synchronizerId: SynchronizerId,
      beforeOrAtRecordTimeInclusive: CantonTimestamp,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[LastSynchronizerOffset]] =
    executeSqlUS(metrics.index.db.lastSynchronizerOffsetBeforeOrAtRecordTime)(connection =>
      for {
        ledgerEnd <- ledgerEndCache()
        synchronizerIndex <- ledgerEnd.synchronizerIndices.get(synchronizerId)
        lastSynchronizerOffset = eventStorageBackend.lastSynchronizerOffsetBeforeOrAtRecordTime(
          synchronizerId,
          beforeOrAtRecordTimeInclusive.underlying,
          ledgerEnd.lastOffset,
        )(connection)
      } yield LastSynchronizerOffset(
        ledgerEnd = ledgerEnd,
        synchronizerIndex = synchronizerIndex,
        lastSynchronizerOffset = lastSynchronizerOffset,
      )
    )

  def lastRecordTimeBeforeOrAtSynchronizerOffset(
      synchronizerId: SynchronizerId,
      beforeOrAtOffsetInclusive: Offset,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    executeSqlUS(metrics.index.db.lastRecordTimeBeforeOrAtSynchronizerOffset)(
      eventStorageBackend.lastRecordTimeBeforeOrAtSynchronizerOffset(
        synchronizerId,
        beforeOrAtOffsetInclusive,
      )
    )

  private[api] def initializeInMemoryState(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContext,
  ): FutureUnlessShutdown[Unit] =
    for {
      currentLedgerEnd <- executeSqlUS(metrics.index.db.getLedgerEnd)(
        parameterStorageBackend.ledgerEnd
      )
      _ <- FutureUnlessShutdown.outcomeF(
        stringInterning.update(currentLedgerEnd.map(_.lastStringInterningId))
      )
    } yield {
      ledgerEndCache.set(currentLedgerEnd)
    }
}

object LedgerApiStore {
  def initialize(
      storageConfig: StorageConfig,
      storage: Option[Storage],
      storageMetricsOpt: Option[DbStorageMetrics],
      logQueryCostOpt: Option[QueryCostMonitoringConfig],
      schedulerOpt: Option[ScheduledExecutorService],
      ledgerParticipantId: LedgerParticipantId,
      ledgerApiDatabaseConnectionTimeout: config.NonNegativeFiniteDuration,
      ledgerApiPostgresDataSourceConfig: PostgresDataSourceConfig,
      disableMergeAndHashJoins: Boolean,
      stringInterningConfig: StringInterningConfig,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      metrics: LedgerApiServerMetrics,
      onlyForTesting_DoNotInitializeInMemoryState: Boolean = false,
  )(implicit
      traceContext: TraceContext,
      executionContext: ExecutionContextIdlenessExecutorService,
      materializer: Materializer,
  ): FutureUnlessShutdown[LedgerApiStore] = {
    val initializationLogger = loggerFactory.getTracedLogger(LedgerApiStore.getClass)
    val ledgerApiStorage = LedgerApiStorage
      .fromStorageConfig(storageConfig, ledgerParticipantId)
      .fold(
        error => throw new IllegalStateException(s"Constructing LedgerApiStorage failed: $error"),
        identity,
      )
    val dbConfig = DbSupport.DbConfig(
      jdbcUrl = ledgerApiStorage.jdbcUrl,
      connectionPool = DbSupport.ConnectionPoolConfig(
        connectionPoolSize = storageConfig.numConnectionsLedgerApiServer.unwrap,
        connectionTimeout = ledgerApiDatabaseConnectionTimeout.underlying,
      ),
      postgres = ledgerApiPostgresDataSourceConfig,
    )
    val numLedgerApi = dbConfig.connectionPool.connectionPoolSize
    initializationLogger.info(s"Creating ledger API storage num-ledger-api: $numLedgerApi")

    for {
      _ <- storageConfig match {
        // ledger api server needs an H2 db to run in memory
        case _: StorageConfig.Memory =>
          FutureUnlessShutdown.outcomeF(
            new FlywayMigrations(
              ledgerApiStorage.jdbcUrl,
              loggerFactory,
            ).migrate()
          )
        case _ => FutureUnlessShutdown.unit
      }
      dbSupportOwner = (storageConfig, storage) match {
        case (_: com.digitalasset.canton.config.DbConfig.H2, Some(h2DbStorage: DbStorage)) =>
          ResourceOwner.forValue(() =>
            DbSupport.forH2DbStorage(
              h2DbStorage = h2DbStorage,
              metrics = metrics,
              loggerFactory = loggerFactory,
            )
          )
        case _ =>
          DbSupport.owner(
            serverRole = ServerRole.ApiServer,
            metrics = metrics,
            dbConfig = dbConfig,
            disableMergeAndHashJoins = disableMergeAndHashJoins,
            dbQueueMetricsOpt = storageMetricsOpt.map(_.ledgerApiServer),
            logQueryCostOpt = logQueryCostOpt,
            dbParametersConfigOpt = Some(storageConfig.parameters),
            schedulerOpt = schedulerOpt,
            loggerFactory = loggerFactory,
          )
      }
      ledgerApiStoreOwner = for {
        // Acquire first, so it is released last
        storage <- ResourceOwner.forCloseable(() => ledgerApiStorage)
        dbSupport <- dbSupportOwner
        dbDispatcher = dbSupport.dbDispatcher
        stringInterningStorageBackend =
          dbSupport.storageBackendFactory.createStringInterningStorageBackend

      } yield new LedgerApiStore(
        ledgerApiDbSupport = dbSupport,
        ledgerApiStorage = storage,
        ledgerEndCache = MutableLedgerEndCache(),
        stringInterning = new StringInterningImpl(
          stringInterningReader = new PersistenceBasedRawStringInterningReader(
            dbDispatcher = dbDispatcher,
            stringInterningStorageBackend = stringInterningStorageBackend,
            metrics = metrics,
            executionContext = executionContext,
            loggerFactory = loggerFactory,
          ),
          config = stringInterningConfig,
          loggerFactory = loggerFactory,
        ),
        metrics = metrics,
        loggerFactory = loggerFactory,
        timeouts = timeouts,
        storageMetricsOpt = storageMetricsOpt,
        logQueryCostOpt = logQueryCostOpt,
        schedulerOpt = schedulerOpt,
      )

      ledgerApiStore <- FutureUnlessShutdown.outcomeF(
        new ResourceOwnerFlagCloseableOps(ledgerApiStoreOwner).acquireFlagCloseable(
          "Ledger API DB Support"
        )
      )
      _ <-
        if (onlyForTesting_DoNotInitializeInMemoryState) FutureUnlessShutdown.unit
        else ledgerApiStore.initializeInMemoryState
    } yield ledgerApiStore
  }

  final case class LastSynchronizerOffset(
      ledgerEnd: LedgerEnd,
      synchronizerIndex: SynchronizerIndex,
      lastSynchronizerOffset: Option[SynchronizerOffset],
  )
}
