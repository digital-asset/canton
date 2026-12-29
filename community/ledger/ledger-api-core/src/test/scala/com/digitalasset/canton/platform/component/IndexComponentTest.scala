// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.component

import com.daml.ledger.resources.{Resource, ResourceContext, ResourceOwner}
import com.daml.metrics.DatabaseMetrics
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt, PositiveNumeric}
import com.digitalasset.canton.config.{
  BatchAggregatorConfig,
  BatchingConfig,
  CacheConfig,
  DbParametersConfig,
  NonNegativeFiniteDuration,
  ProcessingTimeout,
  QueryCostMonitoringConfig,
}
import com.digitalasset.canton.crypto.HashAlgorithm.Sha256
import com.digitalasset.canton.crypto.{Hash, HashPurpose}
import com.digitalasset.canton.data.{CantonTimestamp, Counter, LedgerTimeBoundaries, Offset}
import com.digitalasset.canton.ledger.api.messages.state.AcsRangeInfo
import com.digitalasset.canton.ledger.api.{
  CumulativeFilter,
  EventFormat,
  TemplatePartyFilter,
  TemplateWildcardFilter,
}
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationEvent.Onboarding
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.AuthorizationLevel
import com.digitalasset.canton.ledger.participant.state.Update.TopologyTransactionEffective.TopologyEvent.PartyToParticipantAuthorization
import com.digitalasset.canton.ledger.participant.state.Update.TransactionAccepted.RepresentativePackageId.SameAsContractPackageId
import com.digitalasset.canton.ledger.participant.state.Update.{
  ContractInfo,
  OnlinePartyReplicationParticipantEventUpdate,
  RepairParticipantEventUpdate,
  RepairReassignmentAccepted,
  SequencedReassignmentAccepted,
  SequencedTransactionAccepted,
  TopologyTransactionEffective,
}
import com.digitalasset.canton.ledger.participant.state.index.IndexService
import com.digitalasset.canton.ledger.participant.state.{
  CompletionInfo,
  ParticipantEvent,
  Reassignment,
  ReassignmentInfo,
  SynchronizerUpdate,
  TestAcsChangeFactory,
  TransactionMeta,
  Update,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FlagCloseable, FutureUnlessShutdown, HasCloseContext}
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.metrics.{CommonMockMetrics, LedgerApiServerMetrics}
import com.digitalasset.canton.participant.ledger.api.LedgerApiJdbcUrl
import com.digitalasset.canton.participant.store.{ContractStore, PersistedContractInstance}
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.platform.config.{
  IndexServiceConfig,
  ServerRole,
  StringInterningConfig,
  UpdateServiceConfig,
}
import com.digitalasset.canton.platform.index.IndexServiceOwner
import com.digitalasset.canton.platform.indexer.ha.HaConfig
import com.digitalasset.canton.platform.indexer.parallel.NoOpReassignmentOffsetPersistence
import com.digitalasset.canton.platform.indexer.{Indexer, IndexerConfig, IndexerParams, JdbcIndexer}
import com.digitalasset.canton.platform.store.DbSupport.{
  ConnectionPoolConfig,
  DataSourceProperties,
  DbConfig,
}
import com.digitalasset.canton.platform.store.backend.PersistentParticipantEventUpdateCategory
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig
import com.digitalasset.canton.platform.store.cache.MutableLedgerEndCache
import com.digitalasset.canton.platform.store.dao.DbDispatcher
import com.digitalasset.canton.platform.store.dao.events.{ContractLoader, LfValueTranslation}
import com.digitalasset.canton.platform.store.interning.{
  PersistenceBasedRawStringInterningReader,
  StringInterningImpl,
  UpdatingStringInterning,
}
import com.digitalasset.canton.platform.store.testing.postgresql.PostgresAroundAll
import com.digitalasset.canton.platform.store.{
  DbSupport,
  FlywayMigrations,
  LedgerApiContractStore,
  LedgerApiContractStoreImpl,
}
import com.digitalasset.canton.platform.{
  InMemoryState,
  LedgerApiServerInternals,
  PackageId,
  PackageName,
}
import com.digitalasset.canton.protocol.{
  ContractInstance,
  ExampleContractFactory,
  LfContractId,
  ReassignmentId,
  TestUpdateId,
  UpdateId,
}
import com.digitalasset.canton.resource.DbStorageSingle
import com.digitalasset.canton.store.db.DbStorageSetup.DbBasicConfig
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.time.{SimClock, WallClock}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.NoReportingTracerProvider
import com.digitalasset.canton.util.PekkoUtil.{FutureQueue, IndexingFutureQueue}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{JarResourceUtils, MonadUtil}
import com.digitalasset.canton.{
  BaseTest,
  HasActorSystem,
  HasExecutionContext,
  RepairCounter,
  platform,
}
import com.digitalasset.daml.lf.archive.{DarParser, Decode}
import com.digitalasset.daml.lf.data.Ref.{CommandId, UserId}
import com.digitalasset.daml.lf.data.{FrontStack, ImmArray, Ref, Time}
import com.digitalasset.daml.lf.engine.{Engine, EngineConfig}
import com.digitalasset.daml.lf.language.LanguageVersion
import com.digitalasset.daml.lf.transaction.test.{NodeIdTransactionBuilder, TestNodeBuilder}
import com.digitalasset.daml.lf.transaction.{CommittedTransaction, CreationTime, Node}
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.ValueParty
import com.google.protobuf.ByteString
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.Suite
import org.scalatest.concurrent.PatienceConfiguration

import java.sql.Connection
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{ScheduledExecutorService, ThreadLocalRandom}
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.chaining.scalaUtilChainingOps

import IndexComponentTest.{ServiceParams, TestServices}

trait IndexComponentTest
    extends BaseTest
    with HasExecutionContext
    with HasActorSystem
    with HasCloseContext
    with FlagCloseable {
  self: Suite =>

  private val clock = new WallClock(ProcessingTimeout(), loggerFactory)

  protected implicit lazy val materializer: Materializer = Materializer(actorSystem)

  implicit val scheduler: ScheduledExecutorService = scheduledExecutor()
  protected implicit val loggingContextWithTrace: LoggingContextWithTrace =
    LoggingContextWithTrace.ForTesting

  private val dbName: String = getClass.getSimpleName.toLowerCase
  private val connectionTimeout = 30.seconds

  protected def dbConfig: com.digitalasset.canton.config.DbConfig =
    DbBasicConfig(username = "", password = "", dbName = dbName, host = "", port = 0).toH2DbConfig

  protected def jdbcUrl: String = LedgerApiJdbcUrl.fromDbConfig(dbConfig).value.url

  protected def serviceParams: ServiceParams =
    ServiceParams(buildFutureQueue =
      (indexerF, _) => indexingFutureQueue(indexerF, repairMode = false)
    )

  private val testServicesRef: AtomicReference[TestServices] = new AtomicReference()
  protected lazy val decodedDar = Decode.assertDecodeArchive(dar.main)

  private[this] lazy val dar = "P.dar"
    .pipe(JarResourceUtils.extractFileFromJar)
    .pipe(DarParser.assertReadArchiveFromFile)

  protected final lazy val packageMap =
    dar.all.map(archive => archive.getHash -> archive).toMap

  private lazy val testDarPackageHash = dar.main.getHash
  private val choiceNames = Range
    .inclusive(1, 300)
    .map(id =>
      Ref.Name.assertFromString(s"Archivingarchivingarchivingarchivingarchivingarchiving$id")
    )
    .toVector

  protected def testServices: TestServices =
    Option(testServicesRef.get())
      .getOrElse(throw new Exception("TestServices not initialized. Not accessing from a test?"))

  protected def index: IndexService = testServices.index
  protected def dbSupport: DbSupport = testServices.dbSupport
  protected def dbDispatcher: DbDispatcher = testServices.dbSupport.dbDispatcher
  protected def ledgerEndCache: MutableLedgerEndCache = testServices.inMemoryState.ledgerEndCache
  protected def contractStore: LedgerApiContractStore = testServices.participantContractStore
  protected def stringInterning: UpdatingStringInterning =
    testServices.inMemoryState.stringInterning

  private def ledgerEndOffset =
    testServices.index.currentLedgerEnd()

  protected def ingestUpdates(updates: (Update, Vector[ContractInstance])*): Offset = {
    val ledgerEndLongBefore = ledgerEndOffset.map(_.lastOffset.unwrap).getOrElse(0L)
    val ingestionTimeout = 30.seconds
    // contracts should be stored in participant contract store before ingesting the updates to get the internal contract ids mapping
    MonadUtil
      .sequentialTraverse_(updates) { case (update, contracts) =>
        storeContracts(update, contracts).flatMap(testServices.indexer.offer)
      }
      .futureValue(timeout = PatienceConfiguration.Timeout(ingestionTimeout))
    val expectedOffset = Offset.tryFromLong(updates.size + ledgerEndLongBefore)
    eventually(timeUntilSuccess = ingestionTimeout) {
      ledgerEndOffset.map(_.lastOffset) shouldBe Some(expectedOffset)
      expectedOffset
    }
  }

  protected def ingestUpdateAsync(update: Update): Future[Unit] =
    testServices.indexer.offer(update).map(_ => ())

  protected def ingestUpdateSync(update: Update): Offset = {
    val ledgerEndBefore = index
      .currentLedgerEnd()
      .map((_.lastOffset))
    ingestUpdateAsync(update).futureValue

    eventually() {
      val ledgerEndAfter = index.currentLedgerEnd().map(_.lastOffset)
      ledgerEndAfter should be > ledgerEndBefore
      ledgerEndAfter.value
    }
  }

  protected def storeContracts(
      update: Update,
      contracts: Vector[ContractInstance],
  ): Future[Update] =
    // this mimics protocol processing that stores contracts and retrieves their internal contract ids afterward
    testServices.participantContractStore.participantContractStore
      .storeContracts(contracts)
      .onShutdown(fail("storeContracts"))
      .flatMap(_ =>
        testServices.participantContractStore
          .lookupBatchedInternalIdsNonReadThrough(
            contracts.map(_.contractId)
          )
      )
      .map { internalContractIds =>
        update match {
          case txAccepted: SequencedTransactionAccepted =>
            txAccepted.copy(contractInfos =
              injectInternalContractIds(
                txAccepted.contractInfos,
                internalContractIds,
              )
            )
          case reassignment: SequencedReassignmentAccepted =>
            reassignment.copy(
              reassignment =
                injectInternalContractIds(reassignment.reassignment, internalContractIds)
            )
          case participantEvent: RepairParticipantEventUpdate =>
            participantEvent.copy(events =
              participantEvent.events.map(injectInternalContractIds(internalContractIds))
            )
          case reassignment: RepairReassignmentAccepted =>
            reassignment.copy(
              reassignment =
                injectInternalContractIds(reassignment.reassignment, internalContractIds)
            )
          case onpr: OnlinePartyReplicationParticipantEventUpdate =>
            onpr.copy(events = onpr.events.map(injectInternalContractIds(internalContractIds)))
          case other => other
        }
      }

  private def injectInternalContractIds(
      contractInfo: Map[LfContractId, ContractInfo],
      internalContractIds: Map[LfContractId, Long],
  ): Map[LfContractId, ContractInfo] =
    contractInfo.map { case (coid, contractInfo) =>
      coid -> contractInfo.copy(
        persistedContractInstance = contractInfo.persistedContractInstance.copy(
          internalContractId = internalContractIds.getOrElse(
            coid,
            throw new IllegalStateException(s"Internal contract ID is not provided for $coid"),
          )
        )
      )
    }

  private def injectInternalContractIds(
      internalContractIds: Map[LfContractId, Long]
  )(ev: ParticipantEvent) =
    ev match {
      case add: ParticipantEvent.Added =>
        add.copy(contractInstance =
          add.contractInstance.copy(
            internalContractId = internalContractIds.getOrElse(
              add.contractInstance.inst.contractId,
              throw new IllegalStateException(
                s"Internal contract ID is not provided for ${add.contractInstance.inst.contractId}"
              ),
            )
          )
        )
      case remove: ParticipantEvent.Removed => remove
    }

  private def injectInternalContractIds(
      reassignmentBatch: Reassignment.Batch,
      internalContractIds: Map[LfContractId, Long],
  ): Reassignment.Batch = Reassignment.Batch(
    reassignmentBatch.reassignments.map {
      case assign: Reassignment.Assign =>
        assign.copy(
          persistedContractInstance = assign.persistedContractInstance.copy(
            internalContractId = internalContractIds.get(assign.createNode.coid).value
          )
        )

      case unassign: Reassignment.Unassign => unassign: Reassignment
    }
  )

  private val wildcardTemplates = CumulativeFilter(
    templateFilters = Set.empty,
    interfaceFilters = Set.empty,
    templateWildcardFilter = Some(TemplateWildcardFilter(includeCreatedEventBlob = false)),
  )
  protected def eventFormat(party: Ref.Party) = EventFormat(
    filter = TemplatePartyFilter(
      filtersByParty = Map(
        party -> wildcardTemplates
      ),
      filtersForAnyParty = None,
    ),
    verbose = false,
  )
  protected val allPartyEventFormat = EventFormat(
    filter =
      TemplatePartyFilter(filtersByParty = Map.empty, filtersForAnyParty = Some(wildcardTemplates)),
    verbose = false,
  )

  private val indexComponentTestDbMetrics = DatabaseMetrics.ForTesting("index-component-test")
  protected def ledgerApiServerMetrics: LedgerApiServerMetrics = LedgerApiServerMetrics.ForTesting

  protected def withConnection[T](f: Connection => T): T =
    dbSupport.dbDispatcher
      .executeSql(indexComponentTestDbMetrics)(f)
      .futureValue

  protected def sequentialPostProcessor: Update => Unit = _ => ()

  private lazy val engine =
    new Engine(EngineConfig(LanguageVersion.stableLfVersions), loggerFactory)
  private lazy val participantId =
    Ref.ParticipantId.assertFromString("index-component-test-participant-id")
  private val logQueryCost = QueryCostMonitoringConfig(
    every = NonNegativeFiniteDuration.ofSeconds(30)
  )

  private def jdbcIndexerResourceOwner(
      config: IndexerConfig,
      serviceConfig: IndexServiceConfig,
  ): ResourceOwner[
    (Indexer, LedgerApiContractStoreImpl, DbSupport, InMemoryState)
  ] =
    for {
      dbStorage <- ResourceOwner
        .forCloseable(() =>
          DbStorageSingle
            .tryCreate(
              config = dbConfig,
              connectionPoolForParticipant = false,
              logQueryCost = Some(logQueryCost),
              clock = new SimClock(CantonTimestamp.Epoch, loggerFactory),
              scheduler = Some(scheduler),
              metrics = CommonMockMetrics.dbStorage,
              timeouts = timeouts,
              loggerFactory = loggerFactory,
            )
        )
      contractStore <-
        ResourceOwner
          .forCloseable(() =>
            ContractStore.create(
              storage = dbStorage,
              processingTimeouts = timeouts,
              cacheConfig = CacheConfig(maximumSize = PositiveNumeric.tryCreate(10000)),
              readBatchAggregatorConfig = BatchAggregatorConfig.Batching(
                maximumInFlight = PositiveInt.tryCreate(5),
                maximumBatchSize = PositiveInt.tryCreate(50),
              ),
              writeBatchAggregatorConfig = BatchingConfig.defaultAggregator,
              insertMaxBatchSizeBytes = PositiveInt.tryCreate(1024 * 1024),
              loggerFactory = loggerFactory,
            )
          )
      participantContractStore = LedgerApiContractStoreImpl(
        contractStore,
        loggerFactory,
        LedgerApiServerMetrics.ForTesting,
      )
      mutableLedgerEndCache = MutableLedgerEndCache()
      dbSupport <- DbSupport
        .owner(
          serverRole = ServerRole.ApiServer,
          metrics = LedgerApiServerMetrics.ForTesting,
          dbConfig = DbConfig(
            jdbcUrl = jdbcUrl,
            connectionPool = ConnectionPoolConfig(
              connectionPoolSize = 10,
              connectionTimeout = connectionTimeout,
            ),
            postgres = PostgresDataSourceConfig(
              clientConnectionCheckInterval = None
            ),
          ),
          disableMergeAndHashJoins = true,
          dbQueueMetricsOpt = Some(CommonMockMetrics.dbStorage.ledgerApiServer),
          logQueryCostOpt = Some(logQueryCost),
          dbParametersConfigOpt = Some(DbParametersConfig()),
          schedulerOpt = Some(scheduler),
          loggerFactory = loggerFactory,
        )
      stringInterning = new StringInterningImpl(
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
          initializationMaxBatchSize = PositiveInt.tryCreate(1000),
          batchLoadingThreshold = PositiveInt.tryCreate(1000),
        ),
        loggerFactory = loggerFactory,
      )
      (inMemoryState, updaterFlow) <- LedgerApiServerInternals.createInMemoryStateAndUpdater(
        participantId = participantId,
        commandProgressTracker = CommandProgressTracker.NoOp,
        indexServiceConfig = serviceConfig,
        maxCommandsInFlight = 1, // not used
        metrics = LedgerApiServerMetrics.ForTesting,
        executionContext = executorService,
        tracer = NoReportingTracerProvider.tracer,
        loggerFactory = loggerFactory,
      )(mutableLedgerEndCache, stringInterning)
      _ <- ResourceOwner.forFuture(() => new FlywayMigrations(jdbcUrl, loggerFactory).migrate())

      indexer <- new JdbcIndexer.Factory(
        participantId = participantId,
        participantDataSourceConfig = DbSupport.ParticipantDataSourceConfig(jdbcUrl),
        config = config,
        metrics = ledgerApiServerMetrics,
        inMemoryState = inMemoryState,
        apiUpdaterFlow = updaterFlow,
        executionContext = executorService,
        tracer = NoReportingTracerProvider.tracer,
        loggerFactory = loggerFactory,
        dataSourceProperties = DataSourceProperties(
          postgres = PostgresDataSourceConfig(
            synchronousCommit = Some(
              PostgresDataSourceConfig.SynchronousCommitValue.Off
            )
          ),
          connectionPool = IndexerConfig.createConnectionPoolConfig(
            indexerConfig = config,
            loggerFactory = loggerFactory,
            connectionTimeout = connectionTimeout,
          ),
        ),
        highAvailability = HaConfig(),
        indexServiceDbDispatcher = Some(dbSupport.dbDispatcher),
        clock = clock,
        reassignmentOffsetPersistence = NoOpReassignmentOffsetPersistence,
        postProcessor = (_, _) => Future.unit,
        sequentialPostProcessor = sequentialPostProcessor,
        contractStore = participantContractStore,
        disableMergeAndHashJoins = true,
        dbQueueMetricsOpt = Some(CommonMockMetrics.dbStorage.indexer),
        logQueryCostOpt = Some(logQueryCost),
        dbParametersConfigOpt = Some(DbParametersConfig()),
        schedulerOpt = Some(scheduler),
      ).initialized()
    } yield (indexer, participantContractStore, dbSupport, inMemoryState)

  private def indexResourceOwner(
      params: ServiceParams
  ): ResourceOwner[
    (IndexService, FutureQueue[Update], LedgerApiContractStoreImpl, DbSupport, InMemoryState)
  ] =
    for {
      (indexerF, participantContractStore, dbSupport, inMemoryState) <-
        jdbcIndexerResourceOwner(params.indexerConfig, params.indexServiceConfig)
      indexer <- ResourceOwner.forReleasable(() =>
        params.buildFutureQueue(indexerF, params.indexerConfig)
      ) { indexer =>
        indexer.shutdown()
        indexer.done.map(_ => ())
      }
      contractLoader <- ContractLoader.create(
        participantContractStore = participantContractStore,
        contractStorageBackend = dbSupport.storageBackendFactory.createContractStorageBackend(
          inMemoryState.stringInterning,
          inMemoryState.ledgerEndCache,
        ),
        dbDispatcher = dbSupport.dbDispatcher,
        metrics = LedgerApiServerMetrics.ForTesting,
        maxQueueSize = 10000,
        maxBatchSize = 50,
        parallelism = 5,
        loggerFactory = loggerFactory,
      )
      indexService <- new IndexServiceOwner(
        dbSupport = dbSupport,
        config = params.indexServiceConfig,
        participantId = Ref.ParticipantId.assertFromString(IndexComponentTest.TestParticipantId),
        metrics = LedgerApiServerMetrics.ForTesting,
        inMemoryState = inMemoryState,
        tracer = NoReportingTracerProvider.tracer,
        loggerFactory = loggerFactory,
        incompleteOffsets = (_, _, _) =>
          FutureUnlessShutdown.pure(params.incompleteOffsets.toVector),
        contractLoader = contractLoader,
        getPackageMetadataSnapshot = _ => PackageMetadata.from(decodedDar._1, decodedDar._2),
        lfValueTranslation = new LfValueTranslation(
          metrics = LedgerApiServerMetrics.ForTesting,
          engineO = Some(engine),
          loadPackage = (packageId, _) => Future.successful(packageMap.get(packageId)),
          loggerFactory = loggerFactory,
        ),
        queryExecutionContext = executorService,
        commandExecutionContext = executorService,
        // the test package is the only package, so it is the preferred one for rendering interface views
        getPackagePreference = (
            requestedPackageName: PackageName,
            _: Set[PackageId],
            _: String,
            _: LoggingContextWithTrace,
        ) =>
          FutureUnlessShutdown.pure(
            Either.cond(
              requestedPackageName == packageName,
              PackageId.assertFromString(testDarPackageHash),
              s"no package with package-name $requestedPackageName",
            )
          ),
        participantContractStore = participantContractStore,
        materializer = materializer,
        updateServiceConfig = UpdateServiceConfig(),
        scheduler = actorSystem.scheduler,
      )
    } yield (indexService, indexer, participantContractStore, dbSupport, inMemoryState)

  def indexingFutureQueue(
      indexerF: Indexer,
      repairMode: Boolean,
  ): FutureQueue[Update] = {
    val consumer = indexerF(
      IndexerParams(repairMode = repairMode, commit = _ => (), shutdownRequested = () => false)
    ).flatMap(identity)
      .futureValue(timeout = servicesStartupPatience)
    new IndexingFutureQueue(consumer)
  }

  protected def indexerResourceOwner(
      config: IndexerConfig
  ): ResourceOwner[(Indexer, DbSupport)] =
    jdbcIndexerResourceOwner(config, serviceParams.indexServiceConfig).map {
      case (indexer, _, dbSupport, _) =>
        (indexer, dbSupport)
    }

  /** How long the services may take to start. They load the whole string interning: the time grows
    * with the data in the database.
    */
  protected def servicesStartupPatience: PatienceConfiguration.Timeout =
    PatienceConfiguration.Timeout(60.seconds)

  private def acquireServices(
      params: ServiceParams
  )(implicit resourceContext: ResourceContext): Unit = {
    val indexResource = indexResourceOwner(params).acquire()
    val (index, indexer, participantContractStore, dbSupport, inMemoryState) =
      indexResource.asFuture.futureValue(timeout = servicesStartupPatience)

    testServicesRef.set(
      TestServices(
        indexResource = indexResource,
        index = index,
        indexer = indexer,
        participantContractStore = participantContractStore,
        dbSupport = dbSupport,
        inMemoryState = inMemoryState,
      )
    )
  }

  /** Restarts the indexer and all related services by releasing and re-acquiring all resources.
    */
  protected def restartServices(
      params: ServiceParams = serviceParams
  ): Unit = {
    implicit val resourceContext: ResourceContext = ResourceContext(executorService)
    testServices.indexResource.release().futureValue
    acquireServices(params)
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    // We use the test executor here because the default Scalatest execution context is too slow.
    implicit val resourceContext: ResourceContext = ResourceContext(executorService)
    acquireServices(serviceParams)
  }

  override def afterAll(): Unit = {
    testServices.indexResource.release().futureValue
    super.afterAll()
  }

  protected object TxBuilder {
    def apply(): NodeIdTransactionBuilder & TestNodeBuilder = new NodeIdTransactionBuilder
      with TestNodeBuilder
  }

  protected val synchronizer1: SynchronizerId = SynchronizerId.tryFromString("x::synchronizer1")
  protected val synchronizer2: SynchronizerId = SynchronizerId.tryFromString("x::synchronizer2")
  protected val synchronizer3: SynchronizerId = SynchronizerId.tryFromString("x::synchronizer3")
  protected val packageName: Ref.PackageName = decodedDar._2.metadata.name
  protected val dsoParty: ValueParty =
    ValueParty(Ref.Party.assertFromString("dsoParty")) // sees all
  private lazy val parties: Seq[ValueParty] =
    (1 to 10000).view
      .map(index => Ref.Party.assertFromString(s"party$index"))
      .map(p => ValueParty(p))
      .toVector
  protected lazy val templates: Seq[Ref.FullReference[PackageId]] =
    (1 to 300).view
      .map(index => Ref.Identifier.assertFromString(s"$testDarPackageHash:M:T$index"))
      .toVector

  /** A template implementing [[testInterface]], whose view contains the payload of the contract */
  protected lazy val templateImplementingTestInterface: Ref.Identifier =
    Ref.Identifier.assertFromString(s"$testDarPackageHash:M:TemplateImplementingTestInterface")
  private val templateImplementingTestInterfaceArchivingChoice =
    Ref.Name.assertFromString("ArchivingTemplateImplementingTestInterface")
  protected lazy val testInterface: Ref.Identifier =
    Ref.Identifier.assertFromString(s"$testDarPackageHash:M:TestInterface")

  private val someLFHash = com.digitalasset.daml.lf.crypto.Hash
    .assertFromString("01cf85cfeb36d628ca2e6f583fa2331be029b6b28e877e1008fb3f862306c086")

  private def random = new scala.util.Random(ThreadLocalRandom.current())
  protected def randomString(length: Int) =
    String.valueOf(random.alphanumeric.take(length).toArray)

  private def randomTemplate = templates(random.nextInt(templates.size))
  private def randomParty = parties(random.nextInt(parties.size))
  private def randomHash: Hash = Hash.digest(
    HashPurpose.PreparedSubmission,
    ByteString.copyFromUtf8(s"${random.nextLong()}"),
    Sha256,
  )
  protected def randomUpdateId: UpdateId = TestUpdateId(randomHash.toHexString)
  private def randomLength(lengthFromToInclusive: (Int, Int)) = {
    val (from, to) = lengthFromToInclusive
    val randomDistance = to - from + 1
    assert(randomDistance > 1, s"random range ($from, $to) must have length of at least 1")
    from + random.nextInt(randomDistance)
  }
  private val builder = TxBuilder()
  private val testAcsChangeFactory = TestAcsChangeFactory()

  protected def createsAndArchives(
      nextRecordTime: () => CantonTimestamp,
      txSize: Int,
      txsCreatedThenArchived: Int,
      txsCreatedNotArchived: Int,
      createPayloadLength: Int,
      archiveArgumentPayloadLengthFromTo: (Int, Int),
      archiveResultPayloadLengthFromTo: (Int, Int),
      userIdSupplier: Option[() => UserId] = None,
  ): Vector[(Update.SequencedTransactionAccepted, Vector[ContractInstance])] = {
    val (createTxs, contracts) =
      (1 to txsCreatedThenArchived + txsCreatedNotArchived).iterator
        .map(_ =>
          creates(
            recordTime = nextRecordTime,
            payloadLength = createPayloadLength,
            userIdSupplier = userIdSupplier,
          )(txSize)
        )
        .toVector
        .unzip
    val archivingTxs = contracts.iterator
      .take(txsCreatedThenArchived)
      .map(_.map(_.inst.toCreateNode))
      .map(
        archives(
          recordTime = nextRecordTime,
          argumentLength = randomLength(archiveArgumentPayloadLengthFromTo),
          resultLength = randomLength(archiveResultPayloadLengthFromTo),
          userIdSupplier = userIdSupplier,
        )
      )
      .toVector
    createTxs.zip(contracts) ++ archivingTxs.map(_ -> Vector.empty)
  }

  protected def createAndArchiveTx(
      recordTime: CantonTimestamp,
      contractsToCreate: Seq[ContractInstance],
      createsToArchive: Seq[Node.Create],
  ): Update.SequencedTransactionAccepted = {
    val txBuilder = TxBuilder()
    contractsToCreate.map(_.inst.toCreateNode).foreach(txBuilder.add)
    createsToArchive
      .map(
        archive(
          _,
          actingParties = Set(dsoParty),
          argumentPayload = randomString(8),
          resultPayload = randomString(8),
        )
      )
      .foreach(txBuilder.add)
    val tx = txBuilder.buildCommitted()
    transaction(synchronizerId = synchronizer1, recordTime = recordTime)(tx, contractsToCreate)
  }

  /** Creates updates of
    *   - creates
    *   - archives (of previously created)
    *   - and LsuTimeReached updates, which yield no DbDtos
    *
    * The transactions contain various number of contracts determined by an exponential
    * distribution. This distribution allows that most of the transactions are small, except from a
    * few large outliers.
    */
  protected def createsArchivesAndNoDbDtoUpdates(
      nextRecordTime: () => CantonTimestamp,
      txsCreatedThenArchived: Int,
      txsCreatedNotArchived: Int,
      txsNoDbDto: Int,
      txSizeMean: Int,
      createPayloadLengthFromTo: (Int, Int),
      archiveArgumentPayloadLengthFromTo: (Int, Int),
      archiveResultPayloadLengthFromTo: (Int, Int),
  ): Seq[(SynchronizerUpdate, Vector[ContractInstance])] = {
    val expDistribution =
      new IndexComponentTest.ExponentialDistribution(random, txSizeMean.toDouble)
    val noDbDtoPositions = random.shuffle(
      Vector.fill(txsNoDbDto)(true) ++ Vector.fill(txsCreatedThenArchived + txsCreatedNotArchived)(
        false
      )
    )
    val createPayloadLength = randomLength(createPayloadLengthFromTo)
    val argumentPayloadLength = randomLength(archiveArgumentPayloadLengthFromTo)
    val resultPayloadLength = randomLength(archiveResultPayloadLengthFromTo)
    val (createAndNoDbDtoTxs, contracts) =
      noDbDtoPositions.map {
        case false =>
          creates(
            recordTime = nextRecordTime,
            payloadLength = createPayloadLength,
          )(math.max(1, expDistribution.sample()))
        case true =>
          (
            Update.LsuTimeReached(
              synchronizerId = synchronizer1,
              recordTime = nextRecordTime(),
              traceContext = implicitly,
            ),
            Vector.empty,
          )
      }.unzip
    val archivingTxs = contracts
      .filter(_.nonEmpty)
      .iterator
      .take(txsCreatedThenArchived)
      .map(_.map(_.inst.toCreateNode))
      .map(
        archives(
          recordTime = nextRecordTime,
          argumentLength = argumentPayloadLength,
          resultLength = resultPayloadLength,
        )
      )
      .toVector
    createAndNoDbDtoTxs.zip(contracts) ++ archivingTxs.map(_ -> Vector.empty)
  }

  protected def creates(
      recordTime: () => CantonTimestamp,
      payloadLength: Int,
      synchronizer: SynchronizerId = synchronizer1,
      userIdSupplier: Option[() => UserId] = None,
  )(
      size: Int
  ): (Update.SequencedTransactionAccepted, Vector[ContractInstance]) = {
    val recordTimeAndLedgerEffectiveTime = recordTime()
    val txBuilder = TxBuilder()
    val contracts =
      createContracts(payloadLength, size, recordTimeAndLedgerEffectiveTime.underlying)
    contracts.map(_.inst.toCreateNode).foreach(txBuilder.add)
    val tx = txBuilder.buildCommitted()
    transaction(
      synchronizerId = synchronizer,
      recordTime = recordTimeAndLedgerEffectiveTime,
      userId = userIdSupplier.map(_()),
    )(tx, contracts) -> contracts
  }

  private def createContracts(
      payloadLength: Int,
      size: Int,
      ledgerEffectiveTime: Time.Timestamp,
      template: Ref.Identifier = randomTemplate,
  ) =
    (1 to size)
      .map(_ =>
        genContract(
          argumentPayload = randomString(payloadLength),
          template = template,
          signatories = Set(
            dsoParty,
            randomParty,
            randomParty,
            randomParty,
          ),
          ledgerEffectiveTime = ledgerEffectiveTime,
        )
      )
      .toVector

  protected def participantEventCreate(
      recordTime: () => CantonTimestamp,
      payloadLength: Int,
      synchronizer: SynchronizerId = synchronizer1,
      reassignmentCounter: Long = 0,
      template: Ref.Identifier = randomTemplate, //  templates(0),
      category: PersistentParticipantEventUpdateCategory =
        PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
  )(size: Int): (Update.ParticipantEventUpdate, Vector[ContractInstance]) = {
    val recordTimeAndLedgerEffectiveTime = recordTime()
    val contracts =
      createContracts(payloadLength, size, recordTimeAndLedgerEffectiveTime.underlying, template)
        .map(c => (c, reassignmentCounter))
    val update = participantEventImport(
      synchronizerId = synchronizer,
      recordTime = recordTimeAndLedgerEffectiveTime,
      category = category,
    )(contracts)
    (update -> contracts.map(_._1))
  }

  protected def participantEventRemove(
      recordTime: () => CantonTimestamp,
      payloadLength: Int,
      synchronizer: SynchronizerId = synchronizer1,
      reassignmentCounter: Long = 0,
      template: Ref.Identifier = randomTemplate, //  templates(0),
      category: PersistentParticipantEventUpdateCategory =
        PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
  )(size: Int): (Update.ParticipantEventUpdate, Vector[ContractInstance]) = {
    val recordTimeAndLedgerEffectiveTime = recordTime()
    val contracts =
      createContracts(payloadLength, size, recordTimeAndLedgerEffectiveTime.underlying, template)
        .map(c => (c, reassignmentCounter))
    val update = participantEventPurge(
      synchronizerId = synchronizer,
      recordTime = recordTimeAndLedgerEffectiveTime,
      category = category,
    )(contracts)
    (update -> contracts.map(_._1))
  }

  protected def ingestTopologyEvents(
      parties: Set[String] = Set.empty,
      synchronizerParametersPayloads: Seq[String] = Seq.empty,
      synchronizerId: SynchronizerId = synchronizer1,
      recordTime: CantonTimestamp,
  ): Offset = {
    val topologyTransaction = TopologyTransactionEffective(
      updateId = randomUpdateId,
      events = parties.map(party =>
        PartyToParticipantAuthorization(
          party = Ref.Party.assertFromString(party),
          participant = Ref.ParticipantId.assertFromString("participant"),
          authorizationEvent = Onboarding(AuthorizationLevel.Observation),
        )
      ),
      genericTopologyEvents = synchronizerParametersPayloads.map(payload =>
        Update.TopologyTransactionEffective.GenericTopologyEvent.SynchronizerParametersState(
          ByteString.copyFromUtf8(payload)
        )
      ),
      synchronizerId = synchronizerId,
      effectiveTime = recordTime,
      traceContext = implicitly,
    )
    val ledgerEndBeforeTopology = index
      .currentLedgerEnd()
      .map(_.lastOffset)
    ingestUpdateAsync(topologyTransaction).futureValue
    eventually() {
      val ledgerEndAfterTopology =
        index.currentLedgerEnd().map(_.lastOffset)
      ledgerEndAfterTopology should be > ledgerEndBeforeTopology
      ledgerEndAfterTopology.value
    }
  }

  protected def archives(
      recordTime: () => CantonTimestamp,
      argumentLength: Int,
      resultLength: Int,
      synchronizerId: SynchronizerId = synchronizer1,
      userIdSupplier: Option[() => UserId] = None,
  )(
      creates: Seq[Node.Create]
  ): Update.SequencedTransactionAccepted = {
    val txBuilder = TxBuilder()
    val archives = creates.iterator
      .map(archiveCreatedContract(argumentLength, resultLength))
      .toVector
    archives.foreach(txBuilder.add)
    val tx = txBuilder.buildCommitted()
    transaction(
      synchronizerId = synchronizerId,
      recordTime = recordTime(),
      userId = userIdSupplier.map(_()),
    )(tx, Nil)
  }

  private def archiveCreatedContract(argumentLength: Int, resultLength: Int)(
      create: Node.Create
  ): Node.Exercise =
    archive(
      create = create,
      actingParties = Set(
        randomParty,
        randomParty,
        randomParty,
      ),
      argumentPayload = randomString(argumentLength),
      resultPayload = randomString(resultLength),
    )
  def genContract(
      argumentPayload: String,
      template: Ref.Identifier,
      signatories: Set[ValueParty],
      ledgerEffectiveTime: Time.Timestamp,
  ): ContractInstance =
    ExampleContractFactory
      .build(
        templateId = template,
        argument = Value.ValueRecord(
          tycon = None,
          fields = ImmArray(
            None -> Value.ValueText(argumentPayload),
            None -> Value.ValueList(FrontStack.from(signatories)),
          ),
        ),
        signatories = signatories.map(_.value),
        stakeholders = signatories.map(_.value),
        packageName = packageName,
        createdAt = CreationTime.CreatedAt(ledgerEffectiveTime),
      )

  private def archive(
      create: Node.Create,
      actingParties: Set[ValueParty],
      argumentPayload: String,
      resultPayload: String,
  ): platform.Exercise = {
    val choice =
      if (create.templateId == templateImplementingTestInterface)
        templateImplementingTestInterfaceArchivingChoice
      else {
        val id = create.templateId.qualifiedName.name.toString.substring(1).toInt // Skip T in T123
        choiceNames(id - 1)
      }
    builder.exercise(
      contract = create,
      choice = choice,
      consuming = true,
      actingParties = actingParties.map(_.value),
      argument = Value.ValueRecord(
        tycon = None,
        fields = ImmArray(None -> Value.ValueText(argumentPayload)),
      ),
      byKey = false,
      interfaceId = None,
      result = Some(Value.ValueText(resultPayload)),
    )
  }
  protected def participantEventPurge(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
      category: PersistentParticipantEventUpdateCategory =
        PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
  )(
      contractsWithReassignmentCounter: Seq[(ContractInstance, Long)]
  ): Update.ParticipantEventUpdate =
    Update.RepairParticipantEventUpdate(
      updateId = randomUpdateId,
      workflowId = None,
      synchronizerId = synchronizerId,
      recordTime = recordTime,
      events = contractsWithReassignmentCounter.map { case (contract, counter) =>
        ParticipantEvent.Removed(
          nodeId = 1, // dummy node id
          // will be filled later
          reassignmentCounter = counter,
          contractId = contract.contractId,
          templateId = contract.inst.templateId,
          packageName = contract.inst.packageName,
          stakeholders = contract.inst.stakeholders,
          keyOpt = None,
          signatories = Some(contract.inst.signatories),
        )
      },
      category = category,
      traceContext,
      repairCounter = Counter(1L),
    )
  protected def participantEventImport(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
      category: PersistentParticipantEventUpdateCategory =
        PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
  )(
      contractsWithReassignmentCounter: Seq[(ContractInstance, Long)]
  ): Update.ParticipantEventUpdate =
    Update.RepairParticipantEventUpdate(
      updateId = randomUpdateId,
      workflowId = None,
      synchronizerId = synchronizerId,
      recordTime = recordTime,
      events = contractsWithReassignmentCounter.map { case (contract, counter) =>
        ParticipantEvent.Added(
          nodeId = 1, // dummy node id
          contractInstance = PersistedContractInstance(
            inst = contract.inst,
            internalContractId = -1L,
          ), // will be filled later
          reassignmentCounter = counter,
          representativePackageId = SameAsContractPackageId,
        )
      },
      category = category,
      traceContext,
      repairCounter = Counter(1L),
    )

  protected def transaction(
      synchronizerId: SynchronizerId,
      recordTime: CantonTimestamp,
      userId: Option[UserId] = None,
  )(
      transaction: CommittedTransaction,
      contracts: Seq[ContractInstance],
  ): Update.SequencedTransactionAccepted =
    Update.SequencedTransactionAccepted(
      completionInfoO = userId.map(userId =>
        CompletionInfo(
          actAs = dsoParty.value :: Nil,
          userId = userId,
          commandId = CommandId.assertFromString(userId + recordTime.toEpochMilli),
          optDeduplicationPeriod = None,
          submissionId = None,
          paidTrafficCost = NonNegativeLong.zero,
        )
      ),
      transactionMeta = TransactionMeta(
        ledgerEffectiveTime = recordTime.underlying,
        workflowId = None,
        preparationTime = recordTime.underlying,
        submissionSeed = someLFHash,
        timeBoundaries = LedgerTimeBoundaries.unconstrained,
        optUsedPackages = None,
        optNodeSeeds = None,
        optByKeyNodes = None,
      ),
      transactionInfo = Update.TransactionAccepted.TransactionInfo(transaction),
      updateId = randomUpdateId,
      synchronizerId = synchronizerId,
      recordTime = recordTime,
      acsChangeFactory = testAcsChangeFactory,
      transactionHash = None,
      contractInfos = contracts.view.map { contract =>
        contract.contractId -> ContractInfo(
          representativePackageId = SameAsContractPackageId,
          persistedContractInstance = PersistedContractInstance(
            inst = contract.inst,
            internalContractId = -1L, // will be filled later
          ),
        )
      }.toMap,
      traceContext = implicitly,
    )

  protected def mkReassignmentAccepted(
      party: Ref.Party,
      updateIdS: String,
      withAcsChange: Boolean,
      contracts: Seq[ContractInstance],
  ): Update = {
    val synchronizer1 = SynchronizerId.tryFromString("x::synchronizer1")
    val synchronizer2 = SynchronizerId.tryFromString("x::synchronizer2")
    val updateId = TestUpdateId(updateIdS)
    val recordTime = Time.Timestamp.now()
    if (withAcsChange)
      Update.SequencedReassignmentAccepted(
        workflowId = None,
        updateId = updateId,
        reassignmentInfo = ReassignmentInfo(
          sourceSynchronizer = Source(synchronizer1),
          targetSynchronizer = Target(synchronizer2),
          submitter = Option(party),
          reassignmentId = ReassignmentId.tryCreate("00"),
          unassignmentRecordTime = CantonTimestamp.Epoch,
          isReassigningParticipant = true,
        ),
        reassignment = Reassignment.Batch(
          Reassignment.Assign(
            reassignmentCounter = 15L,
            nodeId = 0,
            persistedContractInstance = PersistedContractInstance(
              internalContractId =
                -1, // will be filled when contracts are stored in the participant contract store
              inst = contracts.head.inst,
            ),
            representativePackageId = contracts.head.templateId.packageId,
          ),
          contracts.tail.map(contract =>
            Reassignment.Assign(
              reassignmentCounter = 15L,
              nodeId = 0,
              persistedContractInstance = PersistedContractInstance(
                // will be filled when contracts are stored in the participant contract store
                internalContractId = -1,
                inst = contract.inst,
              ),
              representativePackageId = contracts.head.templateId.packageId,
            )
          )*
        ),
        recordTime = CantonTimestamp(recordTime),
        synchronizerId = synchronizer2,
        acsChangeFactory = TestAcsChangeFactory(),
        traceContext = implicitly,
        optCompletionInfo = None,
      )
    else
      Update.RepairParticipantEventUpdate(
        workflowId = None,
        updateId = updateId,
        synchronizerId = synchronizer2,
        recordTime = CantonTimestamp(recordTime),
        events = Seq(
          contracts.map(contract =>
            ParticipantEvent.Added(
              reassignmentCounter = 15L,
              nodeId = 0,
              contractInstance = PersistedContractInstance(
                // will be filled when contracts are stored in the participant contract store
                internalContractId = -1,
                inst = contract.inst,
              ),
              representativePackageId = SameAsContractPackageId,
            )
          )*
        ),
        category = PersistentParticipantEventUpdateCategory.AcsImport,
        repairCounter = RepairCounter.Genesis,
        traceContext = implicitly,
      )
  }

  protected def sequencedReassignmentAccepted(
      batch: Reassignment.Batch,
      recordTime: CantonTimestamp,
      synchronizerId: SynchronizerId,
      sourceSynchronizerId: SynchronizerId,
      targetSynchronizerId: SynchronizerId,
      submitter: Option[Ref.Party] = Some(dsoParty.value),
      updateId: UpdateId = randomUpdateId,
      reassignmentId: String = "00",
      isReassigningParticipant: Boolean = true,
      workflowId: Option[platform.WorkflowId] = None,
  ): Update.SequencedReassignmentAccepted =
    Update.SequencedReassignmentAccepted(
      optCompletionInfo = None,
      workflowId = workflowId,
      updateId = updateId,
      reassignmentInfo = ReassignmentInfo(
        sourceSynchronizer = Source(sourceSynchronizerId),
        targetSynchronizer = Target(targetSynchronizerId),
        submitter = submitter,
        reassignmentId = ReassignmentId.tryCreate(reassignmentId),
        unassignmentRecordTime = CantonTimestamp.Epoch,
        isReassigningParticipant = isReassigningParticipant,
      ),
      reassignment = batch,
      recordTime = recordTime,
      synchronizerId = synchronizerId,
      acsChangeFactory = testAcsChangeFactory,
      traceContext = implicitly,
    )

  protected def sequencedAssign(
      recordTime: CantonTimestamp,
      stakeholders: Set[ValueParty],
      reassignmentCounter: Long,
      sourceSynchronizerId: SynchronizerId = synchronizer2,
      targetSynchronizerId: SynchronizerId = synchronizer1,
  ): (Update.SequencedReassignmentAccepted, ContractInstance) = {
    val contract = genContract(
      argumentPayload = randomString(16),
      template = templates.head,
      signatories = stakeholders,
      ledgerEffectiveTime = recordTime.underlying,
    )
    val update = sequencedReassignmentAccepted(
      batch = Reassignment.Batch(
        Reassignment.Assign(
          reassignmentCounter = reassignmentCounter,
          nodeId = 0,
          persistedContractInstance = PersistedContractInstance(
            internalContractId = -1, // filled when stored in the participant contract store
            inst = contract.inst,
          ),
          representativePackageId = contract.templateId.packageId,
        )
      ),
      recordTime = recordTime,
      synchronizerId = targetSynchronizerId,
      sourceSynchronizerId = sourceSynchronizerId,
      targetSynchronizerId = targetSynchronizerId,
    )
    update -> contract
  }

  protected def sequencedUnassign(
      recordTime: CantonTimestamp,
      contract: ContractInstance,
      reassignmentCounter: Long,
      sourceSynchronizerId: SynchronizerId = synchronizer1,
      targetSynchronizerId: SynchronizerId = synchronizer2,
  ): Update.SequencedReassignmentAccepted =
    sequencedReassignmentAccepted(
      batch = Reassignment.Batch(
        Reassignment.Unassign(
          contractId = contract.contractId,
          templateId = contract.templateId,
          packageName = contract.inst.packageName,
          stakeholders = contract.stakeholders,
          assignmentExclusivity = None,
          reassignmentCounter = reassignmentCounter,
          nodeId = 0,
          keyOpt = contract.contractKeyWithMaintainers,
        )
      ),
      recordTime = recordTime,
      synchronizerId = sourceSynchronizerId,
      sourceSynchronizerId = sourceSynchronizerId,
      targetSynchronizerId = targetSynchronizerId,
    )

  protected def activeContractIds(
      activeAt: Long,
      rangeInfo: AcsRangeInfo = AcsRangeInfo.empty,
  ): Seq[(String, Long)] =
    index
      .getActiveContracts(
        eventFormat = allPartyEventFormat,
        activeAt = Some(Offset.tryFromLong(activeAt)),
        rangeInfo = rangeInfo,
        configOverrides = None,
        includeIncompleteReassignments = false,
      )
      .runWith(Sink.seq)
      .futureValue
      .flatMap(
        _.contractEntry.activeContract
          .flatMap(_.createdEvent.map(event => event.contractId -> event.offset))
      )
}

object IndexComponentTest {

  val TestParticipantId = "index-component-test-participant-id"

  final case class ServiceParams(
      indexerConfig: IndexerConfig = IndexerConfig(),
      indexServiceConfig: IndexServiceConfig = IndexServiceConfig(),
      incompleteOffsets: Seq[Offset] = Vector.empty,
      buildFutureQueue: (Indexer, IndexerConfig) => FutureQueue[Update],
  )

  final case class TestServices(
      indexResource: Resource[Any],
      index: IndexService,
      indexer: FutureQueue[Update],
      participantContractStore: LedgerApiContractStoreImpl,
      dbSupport: DbSupport,
      inMemoryState: InMemoryState,
  )

  trait WithPostgres extends IndexComponentTest with PostgresAroundAll { self: Suite =>
    override protected def dbConfig: com.digitalasset.canton.config.DbConfig =
      super[PostgresAroundAll].dbConfig
    override protected def jdbcUrl: String = super[PostgresAroundAll].jdbcUrl
  }

  class ExponentialDistribution(random: scala.util.Random, mean: Double) {
    private val lambda = 1 / mean

    def sample(): Int = {
      val u = random.nextDouble()
      math.ceil(-math.log(1 - u) / lambda).toInt
    }
  }
}
