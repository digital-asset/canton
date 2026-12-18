// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.dao

import com.daml.ledger.resources.{Resource, ResourceContext, ResourceOwner}
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName}
import com.daml.resources.PureResource
import com.daml.testing.utils.PekkoBeforeAndAfterAll
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.ledger.api.ParticipantId
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LoggingContextWithTrace.withNewLoggingContext
import com.digitalasset.canton.logging.SuppressingLogger
import com.digitalasset.canton.metrics.{LedgerApiServerHistograms, LedgerApiServerMetrics}
import com.digitalasset.canton.participant.store.memory.InMemoryContractStore
import com.digitalasset.canton.platform.config.{
  ActiveContractsServiceStreamsConfig,
  HostedPartiesStreamsConfig,
  ServerRole,
  StringInterningConfig,
  UpdatesStreamsConfig,
}
import com.digitalasset.canton.platform.store.DbSupport.{ConnectionPoolConfig, DbConfig}
import com.digitalasset.canton.platform.store.backend.StorageBackendFactory
import com.digitalasset.canton.platform.store.cache.{AchsStateCache, MutableLedgerEndCache}
import com.digitalasset.canton.platform.store.dao.JdbcLedgerDaoBackend.TestParticipantId
import com.digitalasset.canton.platform.store.dao.events.{
  CompressionStrategy,
  ContractLoader,
  LfValueTranslation,
}
import com.digitalasset.canton.platform.store.interning.{
  PersistenceBasedRawStringInterningReader,
  StringInterningImpl,
}
import com.digitalasset.canton.platform.store.{
  DbSupport,
  DbType,
  FlywayMigrations,
  LedgerApiContractStoreImpl,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, HasExecutorService}
import com.digitalasset.daml.lf.archive.DamlLf.Archive
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.engine.{Engine, EngineConfig}
import com.digitalasset.daml.lf.language.LanguageVersion
import io.opentelemetry.api.OpenTelemetry
import org.scalatest.Suite

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}

object JdbcLedgerDaoBackend {

  private val TestParticipantIdRef =
    Ref.ParticipantId.assertFromString("test-participant")

  private val TestParticipantId: ParticipantId =
    ParticipantId(TestParticipantIdRef)

}

private[dao] trait JdbcLedgerDaoBackend
    extends PekkoBeforeAndAfterAll
    with BaseTest
    with HasExecutorService {
  self: Suite =>

  // AsyncFlatSpec is with serial execution context
  private implicit val ec: ExecutionContext = executorService

  protected def dbType: DbType

  protected def jdbcUrl: String

  protected def loadPackage: Ref.PackageId => Future[Option[Archive]]

  protected def daoOwner(
      eventsPageSize: Int,
      eventsProcessingParallelism: Int,
      acsIdPageSize: Int,
      acsIdFetchingParallelism: Int,
      acsContractFetchingParallelism: Int,
  ): ResourceOwner[LedgerDao] = {
    val loggerFactory: SuppressingLogger = SuppressingLogger(getClass)
    implicit val traceContext: TraceContext = TraceContext.empty
    val metrics =
      new LedgerApiServerMetrics(
        new LedgerApiServerHistograms(MetricName("test"))(new HistogramInventory()),
        NoOpMetricsFactory,
      )
    val dbType = DbType.jdbcType(jdbcUrl)
    val storageBackendFactory = StorageBackendFactory.of(
      dbType = dbType,
      disableMergeAndHashJoins = true,
      loggerFactory = loggerFactory,
    )
    val dbConfig = DbConfig(
      jdbcUrl,
      connectionPool = ConnectionPoolConfig(
        connectionPoolSize = 16,
        connectionTimeout = 30.seconds,
      ),
    )
    for {
      _ <- new ResourceOwner[Unit] {
        override def acquire()(implicit context: ResourceContext): Resource[Unit] =
          PureResource(
            new FlywayMigrations(dbConfig.jdbcUrl, loggerFactory = loggerFactory)(
              ec,
              traceContext,
            ).migrate()
          )
      }
      dbSupport <- DbSupport.owner(
        serverRole = ServerRole.Testing(getClass),
        metrics = metrics,
        dbConfig = dbConfig,
        disableMergeAndHashJoins = true,
        dbQueueMetricsOpt = None,
        logQueryCostOpt = None,
        dbParametersConfigOpt = None,
        schedulerOpt = None,
        loggerFactory = loggerFactory,
      )
      _ = stringInterning = Option(stringInterning).getOrElse(
        new StringInterningImpl(
          stringInterningReader = new PersistenceBasedRawStringInterningReader(
            dbDispatcher = dbSupport.dbDispatcher,
            stringInterningStorageBackend =
              dbSupport.storageBackendFactory.createStringInterningStorageBackend,
            metrics = LedgerApiServerMetrics.ForTesting,
            executionContext = implicitly,
            loggerFactory = loggerFactory,
          ),
          config = StringInterningConfig(
            initializationParallelism = PositiveInt.tryCreate(3),
            initializationMaxBatchSize = PositiveInt.tryCreate(100),
            batchLoadingThreshold = PositiveInt.tryCreate(100),
          ),
          loggerFactory = loggerFactory,
        )
      )
      contractLoader <- ContractLoader.create(
        participantContractStore = contractStore,
        contractStorageBackend = dbSupport.storageBackendFactory.createContractStorageBackend(
          stringInterning,
          ledgerEndCache,
        ),
        dbDispatcher = dbSupport.dbDispatcher,
        metrics = metrics,
        // not making these configuration is only needed in canton. here we populating with sensible defaults
        maxQueueSize = 10000,
        maxBatchSize = 50,
        parallelism = 5,
        loggerFactory = loggerFactory,
      )
    } yield {
      val engine = Some(
        new Engine(EngineConfig(LanguageVersion.stableLfVersions), loggerFactory)
      )
      new JdbcLedgerWriteDao(
        dbDispatcher = dbSupport.dbDispatcher,
        sequentialIndexer = SequentialWriteDao(
          participantId = JdbcLedgerDaoBackend.TestParticipantIdRef,
          metrics = metrics,
          compressionStrategy = CompressionStrategy.none(metrics),
          ledgerEndCache = ledgerEndCache,
          stringInterning = stringInterning,
          dbDispatcher = dbSupport.dbDispatcher,
          ingestionStorageBackend = storageBackendFactory.createIngestionStorageBackend,
          parameterStorageBackend =
            storageBackendFactory.createParameterStorageBackend(stringInterning),
          loggerFactory = loggerFactory,
        ),
        queryExecutionContext = ec,
        commandExecutionContext = ec,
        metrics = metrics,
        participantId = JdbcLedgerDaoBackend.TestParticipantIdRef,
        readStorageBackend = dbSupport.storageBackendFactory
          .readStorageBackend(
            JdbcLedgerDaoBackend.TestParticipantIdRef,
            ledgerEndCache,
            stringInterning,
          ),
        parameterStorageBackend =
          dbSupport.storageBackendFactory.createParameterStorageBackend(stringInterning),
        ledgerEndCache = ledgerEndCache,
        completionsPageSize = 1000,
        activeContractsServiceStreamsConfig = ActiveContractsServiceStreamsConfig(
          maxPayloadsPerPayloadsPage = eventsPageSize,
          maxIdsPerIdPage = acsIdPageSize,
          maxPagesPerIdPagesBuffer = 1,
          maxWorkingMemoryInBytesForIdPages = 100 * 1024 * 1024,
          maxParallelActiveIdQueries = acsIdFetchingParallelism,
          maxParallelPayloadCreateQueries = acsContractFetchingParallelism,
          contractProcessingParallelism = eventsProcessingParallelism,
        ),
        updatesStreamsConfig = UpdatesStreamsConfig.default,
        hostedPartiesStreamsConfig = HostedPartiesStreamsConfig.default,
        globalMaxEventIdQueries = 20,
        globalMaxEventPayloadQueries = 10,
        tracer = OpenTelemetry.noop().getTracer("test"),
        loggerFactory = loggerFactory,
        incompleteOffsets = (_, _, _) => FutureUnlessShutdown.pure(Vector.empty),
        contractLoader = contractLoader,
        lfValueTranslation = new LfValueTranslation(
          metrics = metrics,
          engineO = engine,
          loadPackage = (packageId, _) => loadPackage(packageId),
          loggerFactory = loggerFactory,
        ),
        contractStore = contractStore,
        stringInterning = stringInterning,
        achsStateCache = new AchsStateCache(loggerFactory),
        scheduler = system.scheduler,
      )
    }
  }

  type LedgerDao = LedgerReadDao & LedgerWriteDao

  protected final var ledgerDao: LedgerDao = _
  protected var ledgerEndCache: MutableLedgerEndCache = _
  protected var contractStore: LedgerApiContractStoreImpl = _
  protected var stringInterning: StringInterningImpl = _

  // `dbDispatcher` and `ledgerDao` depend on the `postgresFixture` which is in turn initialized `beforeAll`
  private var resource: Resource[LedgerDao] = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // We use the test executor here because the default Scalatest execution context is too slow.
    implicit val resourceContext: ResourceContext = ResourceContext(ec)
    ledgerEndCache = MutableLedgerEndCache()
    val inMemoryContractStore = new InMemoryContractStore(timeouts, loggerFactory)
    contractStore = LedgerApiContractStoreImpl(
      inMemoryContractStore,
      loggerFactory,
      LedgerApiServerMetrics.ForTesting,
    )
    resource = withNewLoggingContext() { implicit loggingContext =>
      for {
        dao <- daoOwner(
          eventsPageSize = 4,
          eventsProcessingParallelism = 4,
          acsIdPageSize = 4,
          acsIdFetchingParallelism = 2,
          acsContractFetchingParallelism = 2,
        ).acquire()
        _ <- Resource.fromFuture(dao.initialize(TestParticipantId))
        initialLedgerEnd <- Resource.fromFuture(dao.lookupLedgerEnd())
        _ = ledgerEndCache.set(initialLedgerEnd)
      } yield dao
    }(TraceContext.empty)
    ledgerDao = Await.result(resource.asFuture, 180.seconds)
  }

  override def afterAll(): Unit = {
    Await.result(resource.release(), 10.seconds)
    super.afterAll()
  }
}
