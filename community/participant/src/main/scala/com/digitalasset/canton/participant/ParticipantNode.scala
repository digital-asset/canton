// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant

import cats.Eval
import cats.data.EitherT
import cats.syntax.eq.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.auth.CantonAdminTokenDispenser
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config.AdminTokenConfig
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.connection.GrpcApiInfoService
import com.digitalasset.canton.connection.v30.ApiInfoServiceGrpc
import com.digitalasset.canton.crypto.{
  BaseCrypto,
  Crypto,
  CryptoPureApi,
  SyncCryptoApiParticipantProvider,
  SynchronizerCrypto,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.environment.*
import com.digitalasset.canton.error.FatalError
import com.digitalasset.canton.health.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FutureUnlessShutdown,
  HasCloseContext,
  LifeCycle,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, CantonMutableHandlerRegistry}
import com.digitalasset.canton.participant.ParticipantNodeBootstrap.ParticipantServices
import com.digitalasset.canton.participant.admin.*
import com.digitalasset.canton.participant.admin.grpc.*
import com.digitalasset.canton.participant.admin.inspection.{
  CommitmentInspection,
  SynchronizerOffsetStoreImpl,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicator
import com.digitalasset.canton.participant.admin.party.{PartyReplicationEndpoints, PartyReplicator}
import com.digitalasset.canton.participant.commitment.*
import com.digitalasset.canton.participant.config.*
import com.digitalasset.canton.participant.extension.{
  ExtensionServiceExternalCallValidator,
  ExtensionServiceManager,
}
import com.digitalasset.canton.participant.health.admin.ParticipantStatus
import com.digitalasset.canton.participant.ledger.api.*
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.protocol.party.DefaultAcsReplicationContractHandlerFactory
import com.digitalasset.canton.participant.protocol.submission.{
  CommandDeduplicatorImpl,
  InFlightSubmissionTracker,
}
import com.digitalasset.canton.participant.protocol.validation.ExternalCallValidator
import com.digitalasset.canton.participant.pruning.PruningProcessor
import com.digitalasset.canton.participant.replica.ParticipantReplicaManager
import com.digitalasset.canton.participant.scheduler.{
  ParticipantPruningScheduler,
  ParticipantPurgeStoresAfterLsuScheduler,
}
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.store.memory.MutablePackageMetadataViewImpl
import com.digitalasset.canton.participant.sync.*
import com.digitalasset.canton.participant.sync.ConnectedSynchronizer.SubmissionReady
import com.digitalasset.canton.participant.synchronizer.SynchronizerAliasManager
import com.digitalasset.canton.participant.synchronizer.grpc.GrpcSynchronizerRegistry
import com.digitalasset.canton.participant.topology.*
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.platform.apiserver.services.admin.PackageUpgradeValidator
import com.digitalasset.canton.platform.apiserver.services.command.{
  TrafficEnforcementBackend,
  TrafficEnforcementBackendImpl,
}
import com.digitalasset.canton.platform.config.TrafficEnforcementServerConfig
import com.digitalasset.canton.platform.store.LedgerApiContractStoreImpl
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.*
import com.digitalasset.canton.scheduler.{Cron, CronWindowSchedule, Schedulers, SchedulersImpl}
import com.digitalasset.canton.sequencing.client.{RecordingConfig, ReplayConfig}
import com.digitalasset.canton.store.IndexedStringStore
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.tea.TrafficEnforcementApp
import com.digitalasset.canton.tea.projection.CompletionAccountingPolicy
import com.digitalasset.canton.time.*
import com.digitalasset.canton.time.admin.v30.SynchronizerTimeServiceGrpc
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreInitializationStatus.{
  Initialized,
  NotInitialized,
}
import com.digitalasset.canton.topology.admin.grpc.{PsidLookupAt, TopologyStoreInitializationStatus}
import com.digitalasset.canton.topology.client.SynchronizerTopologyClient
import com.digitalasset.canton.topology.store.TopologyStoreId.{AuthorizedStore, SynchronizerStore}
import com.digitalasset.canton.topology.store.{TopologyStore, TopologyStoreId}
import com.digitalasset.canton.topology.transaction.HostingParticipant
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.tracing.TraceContext.withNewTraceContext
import com.digitalasset.canton.util.{
  EitherTUtil,
  FutureUnlessShutdownUtil,
  MonadUtil,
  SingleUseCell,
}
import com.digitalasset.canton.version.{
  ProtocolVersion,
  ProtocolVersionCompatibility,
  ReleaseProtocolVersion,
  ReleaseVersion,
}
import com.digitalasset.canton.{LfPackageId, checked}
import com.digitalasset.daml.lf.engine.Engine
import io.grpc.ServerServiceDefinition
import org.apache.pekko.actor.ActorSystem

import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext
import scala.util.Success

class ParticipantNodeBootstrap(
    arguments: CantonNodeBootstrapCommonArguments[
      ParticipantNodeConfig,
      ParticipantNodeParameters,
      ParticipantMetrics,
    ],
    replicaManager: ParticipantReplicaManager,
    engine: Engine,
    resourceManagementServiceFactory: Eval[ParticipantSettingsStore] => ResourceManagementService,
    replicationServiceFactory: Storage => ServerServiceDefinition,
    ledgerApiServerBootstrapUtils: LedgerApiServerBootstrapUtils,
    setInitialized: ParticipantServices => Unit,
)(implicit
    executionContext: ExecutionContextIdlenessExecutorService,
    scheduler: ScheduledExecutorService,
    actorSystem: ActorSystem,
    executionSequencerFactory: ExecutionSequencerFactory,
) extends CantonNodeBootstrapImpl[
      ParticipantNode,
      ParticipantNodeConfig,
      ParticipantNodeParameters,
      ParticipantMetrics,
    ](arguments) {

  private val cantonSyncService = new SingleUseCell[CantonSyncService]
  private val mutablePackageMetadataView = new SingleUseCell[MutablePackageMetadataViewImpl]
  override def metrics: ParticipantMetrics = arguments.metrics

  override protected val adminTokenConfig: AdminTokenConfig =
    config.ledgerApi.adminTokenConfig.merge(config.adminApi.adminTokenConfig)

  private def tryGetMutablePackageMetadataView(): MutablePackageMetadataViewImpl =
    mutablePackageMetadataView.getOrElse(
      sys.error("mutablePackageMetadataView should be defined")
    )

  override protected def sequencedTopologyStores: Seq[
    TopologyStoreInitializationStatus[SynchronizerStore, TopologyStore]
  ] =
    cantonSyncService.get.toList
      .flatMap(sync => sync.syncPersistentStateManager.getAll.values)
      .map(persistent =>
        if (persistent.physical.connectivityStatusStore.isTopologyInitialized)
          Initialized(persistent.topologyStore)
        else
          NotInitialized(persistent.topologyStore.storeId)
      )

  override protected def sequencedTopologyManagers
      : Seq[TopologyStoreInitializationStatus[SynchronizerStore, TopologyManager.Aux]] =
    for {
      sync <- cantonSyncService.get.toList
      store <- sequencedTopologyStores
      mgr <- store.traverse[SynchronizerStore, TopologyManager.Aux, Option](store =>
        sync
          .lookupTopologyManager(store.storeId.psid)
      )
    } yield mgr

  override protected def createOfflineTopologyManager(
      psid: PhysicalSynchronizerId
  ): Option[TopologyManager[TopologyStoreId, BaseCrypto]] =
    cantonSyncService.get
      .flatMap(_.createOfflineTopologyManger(psid))

  override protected def lookupTopologyClient(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyClient] =
    cantonSyncService.get.flatMap(_.lookupTopologyClient(psid))

  override protected def lookupSynchronizerTimeTracker(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTimeTracker] =
    cantonSyncService.get.flatMap(_.lookupSynchronizerTimeTracker(psid).toOption)

  override protected val lookupActivePsid: PsidLookupAt = new PsidLookupAt {
    override def activePsidFor(synchronizerId: SynchronizerId): Option[PhysicalSynchronizerId] =
      cantonSyncService.get.flatMap(_.activePsidLookup.activePsidFor(synchronizerId))

    override def activePsidAt(
        synchronizerId: SynchronizerId,
        timestamp: CantonTimestamp,
    ): Either[String, PhysicalSynchronizerId] =
      cantonSyncService.get
        .toRight("No sync service found")
        .flatMap(_.activePsidLookup.activePsidAt(synchronizerId, timestamp))
  }

  override protected def customNodeStages(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: Crypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      nodeId: UniqueIdentifier,
      manager: AuthorizedTopologyManager,
      healthReporter: GrpcHealthReporter,
      healthService: DependenciesHealthService,
  ): BootstrapStageOrLeaf[ParticipantNode] =
    new StartupNode(
      storage,
      indexedStringStore,
      crypto,
      adminServerRegistry,
      adminTokenDispenser,
      nodeId,
      manager,
      healthService,
    )

  override protected def createAuthorizedTopologyManager(
      nodeId: UniqueIdentifier,
      crypto: Crypto,
      authorizedStore: TopologyStore[AuthorizedStore],
      storage: Storage,
  ): AuthorizedTopologyManager = {
    val store = DamlPackageStore(
      storage,
      arguments.futureSupervisor,
      arguments.parameterConfig,
      exitOnFatalFailures = parameters.exitOnFatalFailures,
      loggerFactory,
    )
    val packageUpgradeValidator = new PackageUpgradeValidator(
      parameters.cachingConfigs.packageUpgradeCache,
      loggerFactory,
    )

    val packageMetadataView = new MutablePackageMetadataViewImpl(
      clock,
      store,
      packageUpgradeValidator,
      loggerFactory,
      config.parameters.packageMetadataView,
      timeouts,
      arguments.futureSupervisor,
      exitOnFatalFailures = parameters.exitOnFatalFailures,
    )
    mutablePackageMetadataView.putIfAbsent(packageMetadataView).discard

    def acsInspectionPerSynchronizer: Map[SynchronizerId, AcsInspection] =
      cantonSyncService.get
        .map(_.syncPersistentStateManager.getAllLogical.view.mapValues(_.acsInspection).toMap)
        .getOrElse(Map.empty)

    def reassignmentStore: Map[SynchronizerId, ReassignmentStore] =
      cantonSyncService.get
        .map(_.syncPersistentStateManager.getAllLogical.view.mapValues(_.reassignmentStore).toMap)
        .getOrElse(Map.empty)

    def ledgerEnd: Option[LedgerEnd] =
      cantonSyncService.get
        .flatMap(_.ledgerApiIndexer.asEval.value.ledgerApiStore.ledgerEnd)
    val topologyManager = new AuthorizedTopologyManager(
      nodeId,
      clock,
      crypto,
      parameters.batchingConfig.topologyCacheAggregator,
      config.topology,
      authorizedStore,
      exitOnFatalFailures = parameters.exitOnFatalFailures,
      bootstrapStageCallback.timeouts,
      futureSupervisor,
      bootstrapStageCallback.loggerFactory,
    ) with ParticipantTopologyValidation {
      override def initialize(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
        // initialize the package metadata view before we start vetting any package
        packageMetadataView.refreshState

      override def validatePackageVetting(
          currentlyVettedPackages: Set[LfPackageId],
          nextPackageIds: Set[LfPackageId],
          dryRunSnapshot: Option[PackageMetadata],
          forceFlags: ForceFlags,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
        validatePackageVetting(
          currentlyVettedPackages,
          nextPackageIds,
          packageMetadataView,
          dryRunSnapshot.getOrElse(PackageMetadata()),
          forceFlags,
          disableUpgradeValidation = parameters.disableUpgradeValidation,
        )

      override def checkCannotDisablePartyWithActiveContracts(
          partyId: PartyId,
          forceFlags: ForceFlags,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
        checkCannotDisablePartyWithActiveContracts(
          partyId,
          forceFlags,
          acsInspectionPerSynchronizer,
        )

      override def checkInsufficientSignatoryAssigningParticipantsForParty(
          partyId: PartyId,
          currentThreshold: PositiveInt,
          nextThreshold: Option[PositiveInt],
          nextConfirmingParticipants: Seq[HostingParticipant],
          forceFlags: ForceFlags,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
        checkInsufficientSignatoryAssigningParticipantsForParty(
          partyId,
          currentThreshold,
          nextThreshold,
          nextConfirmingParticipants,
          forceFlags,
          reassignmentStore,
          () => ledgerEnd,
        )

      override def checkInsufficientParticipantPermissionForSignatoryParty(
          party: PartyId,
          forceFlags: ForceFlags,
      )(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
        checkInsufficientParticipantPermissionForSignatoryParty(
          party,
          forceFlags,
          acsInspectionPerSynchronizer,
        )

    }
    topologyManager
  }

  private class StartupNode(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: Crypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      nodeId: UniqueIdentifier,
      topologyManager: AuthorizedTopologyManager,
      healthService: DependenciesHealthService,
  ) extends BootstrapStage[ParticipantNode, RunningNode[ParticipantNode]](
        description = "Startup participant node",
        bootstrapStageCallback,
      )
      with HasCloseContext {

    override def getAdminToken: Option[String] = Some(adminTokenDispenser.getCurrentToken.secret)
    private val participantId = ParticipantId(nodeId)

    override protected def attempt()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Option[RunningNode[ParticipantNode]]] =
      createParticipantServices(
        participantId,
        crypto,
        adminServerRegistry,
        storage,
        engine,
        topologyManager,
      ).map { participantServices =>
        if (cantonSyncService.putIfAbsent(participantServices.cantonSyncService).nonEmpty) {
          FatalError.exitOnFatalError(
            "Canton sync service was already initialized, this should not happen",
            logger,
          )
        }
        val node = new ParticipantNode(
          participantId,
          arguments.metrics,
          config,
          parameters,
          storage,
          clock,
          crypto.pureCrypto,
          participantServices,
          adminTokenDispenser,
          recordSequencerInteractions,
          replaySequencerConfig,
          loggerFactory,
          healthData =
            // Node-level components are reported as-is; the raw per-synchronizer components are
            // replaced by synchronizer-labeled statuses (see componentStatusesWith). The health
            // service itself keeps the raw components.
            connectedSynchronizersHealthRef.get.fold(
              healthService.dependencies.map(_.toComponentStatus)
            )(_.componentStatusesWith(healthService.dependencies)),
        )
        addCloseable(node)
        setInitialized(participantServices)
        Some(new RunningNode(bootstrapStageCallback, node))
      }

    private def createPackageOps(
        manager: SyncPersistentStateManager,
        topologyLookup: TopologyLookup,
    ): PackageOps = {
      val packageOps = new PackageOpsImpl(
        participantId = participantId,
        stateManager = manager,
        topologyLookup = topologyLookup,
        loggerFactory = ParticipantNodeBootstrap.this.loggerFactory,
        timeouts = timeouts,
        futureSupervisor = futureSupervisor,
      )

      addCloseable(packageOps)
      packageOps
    }

    private def createParticipantServices(
        participantId: ParticipantId,
        crypto: Crypto,
        adminServerRegistry: CantonMutableHandlerRegistry,
        storage: Storage,
        engine: Engine,
        authorizedTopologyManager: AuthorizedTopologyManager,
    )(implicit executionSequencerFactory: ExecutionSequencerFactory): EitherT[
      FutureUnlessShutdown,
      String,
      ParticipantServices,
    ] = {
      val syncCryptoSignerWithSessionKeys =
        new SyncCryptoApiParticipantProvider(
          participantId,
          ips,
          crypto,
          cryptoConfig,
          arguments.metrics.cryptoMetrics,
          parameters.cachingConfigs.publicKeyConversionCache,
          timeouts,
          futureSupervisor,
          loggerFactory,
        )
      // closed in SynchronizerAliasManager
      val registeredSynchronizersStore =
        RegisteredSynchronizersStore(storage, timeouts, loggerFactory)

      for {
        synchronizerAliasManager <- EitherT
          .right[String](
            SynchronizerAliasManager
              .create(
                registeredSynchronizersStore,
                loggerFactory,
              )
          )

        synchronizerConnectionConfigStore <- EitherT
          .right(
            SynchronizerConnectionConfigStore.create(
              storage,
              ReleaseProtocolVersion.latest,
              synchronizerAliasManager,
              timeouts,
              loggerFactory,
            )
          )

        persistentStateContainer = new LifeCycleContainer[ParticipantNodePersistentState](
          stateName = "persistent-state",
          create = () =>
            ParticipantNodePersistentState.create(
              storage,
              config.storage,
              config.init.ledgerApi.maxDeduplicationDuration.toInternal.some,
              parameters,
              ReleaseProtocolVersion.latest,
              arguments.metrics,
              participantId.toLf,
              config.ledgerApi,
              futureSupervisor,
              loggerFactory,
              Some(scheduler),
            ),
          loggerFactory = loggerFactory,
        )
        _ <- EitherT.right(persistentStateContainer.initializeNext())
        persistentState = persistentStateContainer.asEval

        mutablePackageMetadataView = tryGetMutablePackageMetadataView()

        offlineTopologyLookup = new OfflineTopologyLookupImpl(
          clock = clock,
          topologyConfig = config.topology,
          timeouts = timeouts,
          futureSupervisor = futureSupervisor,
          psidLookup = lookupActivePsid,
          topologyStoreO = psid =>
            cantonSyncService.get
              .flatMap(_.syncPersistentStateManager.get(psid))
              .map(_.topologyStore),
          staticSynchronizerParametersO = psid =>
            cantonSyncService.get
              .flatMap(_.syncPersistentStateManager.get(psid))
              .map(_.staticSynchronizerParameters),
          cleanSynchronizerRecordTime = lsid =>
            persistentState
              .map(_.ledgerApiStore)
              .value
              .cleanSynchronizerIndex(lsid)
              .map(_.recordTime),
          loggerFactory = loggerFactory,
        )

        syncPersistentStateManager = new SyncPersistentStateManager(
          participantId,
          synchronizerAliasManager,
          storage,
          indexedStringStore,
          persistentState.map(_.acsCounterParticipantConfigStore).value,
          parameters,
          arguments.config.topology,
          synchronizerConnectionConfigStore,
          (staticSynchronizerParameters: StaticSynchronizerParameters) =>
            SynchronizerCrypto(crypto, staticSynchronizerParameters),
          clock,
          persistentState.map(_.ledgerApiStore),
          persistentState.map(_.contractStore),
          offlineTopologyLookup,
          futureSupervisor,
          loggerFactory,
        )

        topologyDispatcher = new ParticipantTopologyDispatcher(
          authorizedTopologyManager,
          participantId,
          syncPersistentStateManager,
          topologyManagerLookup = psid =>
            cantonSyncService.get.flatMap(_.lookupTopologyManager(psid)),
          config.topology,
          crypto,
          clock,
          config,
          parameters.processingTimeouts,
          futureSupervisor,
          loggerFactory,
        )

        commandDeduplicator = new CommandDeduplicatorImpl(
          persistentState.map(_.commandDeduplicationStore),
          clock,
          persistentState.map(
            _.ledgerApiStore
              .ledgerEndCache()
              .map(_.lastPublicationTime)
              .getOrElse(CantonTimestamp.MinValue)
          ),
          loggerFactory,
        )

        inFlightSubmissionTracker = new InFlightSubmissionTracker(
          persistentState.map(_.inFlightSubmissionStore),
          commandDeduplicator,
          loggerFactory,
        )

        commandProgressTracker =
          if (parameters.commandProgressTracking.enabled)
            new CommandProgressTrackerImpl(
              parameters.commandProgressTracking,
              clock,
              metrics.phase,
              metrics.ledgerApiServer.commands.completion,
              loggerFactory,
            )
          else CommandProgressTracker.NoOp

        connectedSynchronizersLookupContainer = new ConnectedSynchronizersLookupContainer
        sequentialPostProcessor = new AcsChangePublicationPostProcessor(
          connectedSynchronizersLookupContainer,
          loggerFactory,
        )

        ledgerApiIndexerContainer = new LifeCycleContainer[LedgerApiIndexer](
          stateName = "indexer",
          create = () => {
            val indexer =
              FutureUnlessShutdown.outcomeF(
                LedgerApiIndexer.initialize(
                  metrics = arguments.metrics.ledgerApiServer,
                  clock = clock,
                  commandProgressTracker = commandProgressTracker,
                  ledgerApiStore = persistentState.value.ledgerApiStore,
                  contractStore = LedgerApiContractStoreImpl(
                    persistentState.value.contractStore,
                    loggerFactory,
                    metrics.ledgerApiServer,
                  ),
                  ledgerApiIndexerConfig = LedgerApiIndexerConfig(
                    storageConfig = config.storage,
                    processingTimeout = parameters.processingTimeouts,
                    serverConfig = config.ledgerApi,
                    indexerConfig = config.parameters.ledgerApiServer.indexer,
                    indexerHaConfig = ledgerApiServerBootstrapUtils.createHaConfig(config),
                    ledgerParticipantId = participantId.toLf,
                    onlyForTestingEnableInMemoryTransactionStore =
                      arguments.testingConfig.enableInMemoryTransactionStoreForParticipants,
                  ),
                  reassignmentOffsetPersistence =
                    ReassignmentStore.reassignmentOffsetPersistenceFor(
                      participantId,
                      syncPersistentStateManager,
                      config.parameters.batching,
                    ),
                  postProcessor = inFlightSubmissionTracker
                    .processPublications(_)(_)
                    .failOnShutdownTo(
                      // This will be thrown in the Indexer pekko-stream pipeline, and handled gracefully there
                      new LedgerApiIndexer.PostProcessingAbortedDueToShutdown
                    ),
                  sequentialPostProcessor = sequentialPostProcessor,
                  loggerFactory = loggerFactory,
                )
              )
            indexer.onComplete {
              case Success(UnlessShutdown.Outcome(idxr)) => ledgerApiIndexerHealth.set(idxr)
              case _ => ()
            }
            indexer
          },
          loggerFactory = loggerFactory,
        )
        _ <- EitherT.right {
          // only initialize indexer if storage is available
          if (storage.isActive) {
            ledgerApiIndexerContainer.initializeNext()
          } else {
            logger.info("Ledger API Indexer is not initialized due to inactive storage")
            FutureUnlessShutdown.unit
          }
        }

        ephemeralState = ParticipantNodeEphemeralState(inFlightSubmissionTracker)

        topologyLookup = new TopologyLookup(
          clock = clock,
          topologyConfig = config.topology,
          timeouts = timeouts,
          futureSupervisor = futureSupervisor,
          topologyManagerO = psid => cantonSyncService.get.flatMap(_.lookupTopologyManager(psid)),
          psidLookup = lookupActivePsid,
          topologyClientO = psid => cantonSyncService.get.flatMap(_.lookupTopologyClient(psid)),
          syncPersistentStateO = psid =>
            cantonSyncService.get.flatMap(_.syncPersistentStateManager.get(psid)),
          cleanSynchronizerRecordTime = lsid =>
            ledgerApiIndexerContainer.asEval.value.ledgerApiStore
              .cleanSynchronizerIndex(lsid)
              .map(_.recordTime),
          loggerFactory = loggerFactory,
        )

        packageService = PackageService(
          clock = clock,
          engine = engine,
          mutablePackageMetadataView = mutablePackageMetadataView,
          enableStrictDarValidation = parameters.enableStrictDarValidation,
          loggerFactory = loggerFactory,
          metrics = arguments.metrics,
          packageOps = createPackageOps(syncPersistentStateManager, topologyLookup),
          timeouts = parameters.processingTimeouts,
        )

        teaTokenDispenserO = Option.when(config.trafficAccounting.enabled)(
          new CantonAdminTokenDispenser(
            tokenDuration = adminTokenConfig.adminTokenDuration.asJava,
            randomOps = crypto.pureCrypto,
          )
        )

        // Traffic enforcement component containers
        trafficEnforcementComponentContainersO = Option.when(config.trafficAccounting.enabled)(
          config.trafficAccounting.trafficEnforcementServer match {
            case internalServerConfig: TrafficEnforcementServerConfig.Internal =>
              logger.info(s"Traffic accounting is enabled: ${config.trafficAccounting}")
              val trafficEnforcementAppContainer = new LifeCycleContainer(
                stateName = "traffic-enforcement-app",
                create = () =>
                  withNewTraceContext("upload_traffic_credit_dar") { implicit traceContext =>
                    // The credit projection subscribes to the TrafficCreditReporter interface, which
                    // the Ledger API rejects until the package is known, so upload it before
                    // starting TEA.
                    MonadUtil.when(parameters.damlTopUpEnabled)(
                      if (parameters.adminWorkflow.autoLoadDar) {
                        EitherTUtil.toFutureUnlessShutdown(
                          AdminWorkflowServices.uploadTrafficCreditDarUnlessRegistered(
                            packageService
                          )
                        )
                      } else {
                        if (!AdminWorkflowServices.isTrafficCreditDarRegistered(packageService))
                          logger.warn(
                            "Daml top-up is enabled but auto-load of DARs is disabled and the traffic credit DAR is not uploaded. " +
                              "On-ledger traffic top-ups will not work until it is uploaded."
                          )
                        FutureUnlessShutdown.unit
                      }
                    )
                  }.flatMap(_ =>
                    TrafficEnforcementApp(
                      storage = storage,
                      token = () => teaTokenDispenserO.map(_.getCurrentToken.secret),
                      instanceName = name,
                      ledgerApiPort = config.ledgerApi.clientConfig.port,
                      // Read before the Ledger API server accepts submissions, so that debit
                      // ingestion doesn't miss completions while it waits for the Ledger API.
                      ledgerEndAtStart =
                        ledgerApiIndexerContainer.asEval.value.ledgerApiStore.ledgerEnd
                          .fold(0L)(_.lastOffset.unwrap),
                      config = internalServerConfig,
                      // If a correlation is pruned before its completion arrives, TEA can't debit
                      // the submission. We use the ledger's pruning floor to keep correlations for
                      // at least the maximum deduplication duration (7 days by default).
                      minimumPruningRetention =
                        persistentState.value.settingsStore.settings.maxDeduplicationDuration
                          .getOrElse(
                            throw new IllegalStateException(
                              "Max deduplication duration is not available"
                            )
                          )
                          .toConfig,
                      loggerFactory = loggerFactory,
                      timeouts = timeouts,
                      clock = clock,
                      metrics = metrics.trafficEnforcement,
                      completionAccountingPolicy = CompletionAccountingPolicy(
                        debitRejectedCompletions =
                          config.trafficAccounting.debitRejectedCompletions,
                        adminParty = participantId.adminParty.toLf,
                      ),
                      onEventCommitted =
                        arguments.testingConfig.trafficEnforcementProjectionEventCommitted,
                    )
                  ),
                loggerFactory = loggerFactory,
              )
              val trafficEnforcementBackendContainer = new LifeCycleContainer(
                stateName = "traffic-enforcement-backend",
                create = () =>
                  FutureUnlessShutdown.pure(
                    TrafficEnforcementBackend(
                      enforceCostOnSubmissions = config.trafficAccounting.enforceCostOnSubmissions,
                      rejectMultiPartySubmissions =
                        config.trafficAccounting.rejectMultiPartySubmissions,
                      allowSubmissionsOnDegradation =
                        config.trafficAccounting.allowSubmissionsOnDegradation,
                      estimateMultiplier = config.trafficAccounting.estimateMultiplier,
                      trafficEnforcementServerConfig =
                        config.trafficAccounting.trafficEnforcementServer,
                      accountSynchronizerPermissions =
                        config.trafficAccounting.accountSynchronizerPermissions,
                      instanceName = name,
                      ledgerApiPort = config.ledgerApi.clientConfig.port,
                      adminParty = participantId.adminParty.toLf,
                      processingTimeout = timeouts,
                      loggerFactory = loggerFactory,
                      metrics = metrics.trafficEnforcement,
                    )
                  ),
                loggerFactory = loggerFactory,
              )

              trafficEnforcementAppContainer -> trafficEnforcementBackendContainer
          }
        )

        (trafficEnforcementAppContainerO, trafficEnforcementBackendContainerO) =
          trafficEnforcementComponentContainersO.unzip

        _ = trafficEnforcementComponentContainersO.foreach {
          case (trafficEnforcementAppContainer, trafficEnforcementBackendContainer) =>
            addCloseable(trafficEnforcementAppContainer.currentAutoCloseable())
            addCloseable(trafficEnforcementBackendContainer.currentAutoCloseable())
        }

        trafficEnforcementBackendO = trafficEnforcementBackendContainerO.map(_.asEval)

        synchronizerRegistry = new GrpcSynchronizerRegistry(
          participantId,
          syncPersistentStateManager,
          topologyDispatcher,
          syncCryptoSignerWithSessionKeys,
          config.crypto,
          clock,
          parameters,
          synchronizerAliasManager,
          arguments.testingConfig,
          recordSequencerInteractions,
          replaySequencerConfig,
          mutablePackageMetadataView,
          arguments.metrics,
          futureSupervisor,
          loggerFactory,
        )

        syncEphemeralStateFactory = new SyncEphemeralStateFactoryImpl(
          parameters,
          exitOnFatalFailures = parameters.exitOnFatalFailures,
          parameters.processingTimeouts,
          loggerFactory,
          futureSupervisor,
          clock,
        )

        // Initialize the ConnectedSynchronizer persistent states before participant recovery so that pruning recovery can re-invoke
        // an interrupted prune after a shutdown or crash, which touches the synchronizer stores.
        _ <- EitherT
          .right[String](
            syncPersistentStateManager.initializePersistentStates()
          )

        resourceManagementService = resourceManagementServiceFactory(
          persistentState.map(_.settingsStore)
        )

        pruningProcessor = new PruningProcessor(
          persistentState,
          syncPersistentStateManager,
          parameters.batchingConfig.maxPruningBatchSize,
          arguments.metrics.pruning,
          exitOnFatalFailures = arguments.parameterConfig.exitOnFatalFailures,
          synchronizerConnectionConfigStore,
          legacyAcsCommitmentProcessorDisabled =
            parameters.acsCommitments.doDisableOldAcsCommitmentProcessor,
          parameters.processingTimeouts,
          futureSupervisor,
          loggerFactory,
        )
        pruningScheduler = new ParticipantPruningScheduler(
          pruningProcessor,
          arguments.clock,
          arguments.metrics,
          arguments.config.ledgerApi.clientConfig,
          persistentState,
          storage,
          adminTokenDispenser,
          parameters.stores,
          arguments.parameterConfig.processingTimeouts,
          arguments.loggerFactory,
        )

        purgeObsoleteTopologySchedulerO <- EitherT.fromEither[FutureUnlessShutdown] {
          config.parameters.lsu.purgeObsoleteTopology.map { purgeCfg =>
            Cron.create(purgeCfg.cron).map { cron =>
              val schedule = new CronWindowSchedule(
                cron,
                checked(PositiveSeconds.tryCreate(purgeCfg.maxDuration.asJava)),
                clock,
                logger,
              )
              ParticipantPurgeStoresAfterLsuScheduler.create(
                schedule = Some(schedule),
                chunkSize = purgeCfg.chunkSize,
                synchronizerConnectionConfigStore,
                syncPersistentStateManager,
                parameters.batchingConfig,
                timeouts,
                loggerFactory,
              )
            }
          }.sequence
        }

        schedulers <-
          EitherT.liftF {
            val schedulers = new SchedulersImpl(
              Map("pruning" -> pruningScheduler) ++
                purgeObsoleteTopologySchedulerO.map("obsoleteTopology" -> _).toList.toMap,
              arguments.loggerFactory,
            )
            if (isActive) {
              schedulers.start().map(_ => schedulers)
            } else {
              FutureUnlessShutdown.pure(schedulers)
            }
          }

        // Create extension service manager early so it can be shared with both CantonSyncService and LedgerApiServer
        extensionServiceManagerO: Option[ExtensionServiceManager] =
          Option.when(parameters.engine.extensions.nonEmpty) {
            val manager = new ExtensionServiceManager(
              extensionConfigs = parameters.engine.extensions,
              loggerFactory = loggerFactory,
              timeouts = timeouts,
            )
            logger.info(
              s"Extension service manager initialized with ${parameters.engine.extensions.size} extension(s): " +
                s"${parameters.engine.extensions.keys.mkString(", ")}"
            )
            manager
          }

        // Register before startup validation so failures close the manager's lifecycle context.
        // The manager is shared by sync and the Ledger API; registering it before consumers keeps
        // reverse close order closing consumers first.
        _ = extensionServiceManagerO.foreach(addCloseable)

        _ <- EitherT(
          extensionServiceManagerO
            .fold(FutureUnlessShutdown.pure[Either[String, Unit]](Right(())))(
              _.initializeOnStartup()
            )
        )

        externalCallValidator: ExternalCallValidator =
          ExtensionServiceExternalCallValidator.create(extensionServiceManagerO)

        // Sync Service
        sync = CantonSyncService.create(
          participantId,
          synchronizerRegistry,
          synchronizerConnectionConfigStore,
          synchronizerAliasManager,
          persistentState,
          ephemeralState,
          syncPersistentStateManager,
          replicaManager,
          packageService,
          topologyDispatcher,
          syncCryptoSignerWithSessionKeys,
          engine,
          commandProgressTracker,
          syncEphemeralStateFactory,
          storage,
          clock,
          resourceManagementService,
          parameters,
          pruningProcessor,
          arguments.metrics,
          arguments.futureSupervisor,
          loggerFactory,
          arguments.testingConfig,
          ledgerApiIndexerContainer,
          connectedSynchronizersLookupContainer,
          () => triggerDeclarativeChange(),
          trafficEnforcementBackendO,
          externalCallValidator,
        )

        _ <-
          if (sync.isActive()) sync.finishLSUs() else EitherT.pure[FutureUnlessShutdown, String](())

        // Run asynchronously
        _ = if (sync.isActive()) {
          sync.attemptPendingLsuOperations()
          sync.setLsuStatusMetrics()
        }

        _ = connectedSynchronizersHealthRef.set(Some(sync.connectedSynchronizersHealth))

        ledgerApiIndexServiceContainer = new LifeCycleContainer[LedgerApiIndexService](
          stateName = "ledger-api-index-service",
          create = () =>
            FutureUnlessShutdown.outcomeF(
              LedgerApiIndexService.initialize(
                config = arguments.config,
                ledgerApiServerBootstrapUtils = ledgerApiServerBootstrapUtils,
                ledgerApiIndexer = ledgerApiIndexerContainer.asEval.value,
                loggerFactory = loggerFactory,
                metrics = arguments.metrics.ledgerApiServer,
                parameters = arguments.parameterConfig,
                participantId = participantId.toLf,
                syncService = sync,
                tracerProvider = tracerProvider,
                updateServiceConfig = arguments.config.ledgerApi.updateService,
              )
            ),
          loggerFactory = loggerFactory,
        )
        _ <-
          // Initialize the Ledger API Index Service only if the participant is active
          if (sync.isActive())
            EitherT.right[String](ledgerApiIndexServiceContainer.initializeNext())
          else EitherT.right[String](FutureUnlessShutdown.unit)

        acsReplicatorContainerO =
          config.parameters.acsReplicationSupport.map { config =>
            new LifeCycleContainer[AcsReplicator](
              stateName = "acs-replicator",
              create = () =>
                FutureUnlessShutdown.pure(
                  new AcsReplicator(
                    participantId,
                    sync,
                    ledgerApiIndexServiceContainer.asEval.value.internalIndexService,
                    clock,
                    config,
                    storage,
                    new DefaultAcsReplicationContractHandlerFactory(
                      sync.participantNodePersistentState,
                      loggerFactory,
                    ),
                    futureSupervisor,
                    parameters.exitOnFatalFailures,
                    parameters.processingTimeouts,
                    loggerFactory,
                  )
                ),
              loggerFactory = loggerFactory,
            )
          }
        _ <- acsReplicatorContainerO match {
          // Initialize ACS replicator only if configured and the participant is active
          case Some(acsReplicatorContainer) if sync.isActive() =>
            EitherT.right[String](acsReplicatorContainer.initializeNext())
          case _ => EitherT.right[String](FutureUnlessShutdown.unit)
        }

        partyReplicatorContainerO = for {
          onPrConfig <- config.parameters.alphaOnlinePartyReplicationSupport
          acsReplicatorContainer <- acsReplicatorContainerO
        } yield {
          new LifeCycleContainer[PartyReplicator](
            stateName = "party-replicator",
            create = () =>
              FutureUnlessShutdown.pure(
                new PartyReplicator(
                  participantId,
                  acsReplicatorContainer.asEval.value,
                  sync,
                  clock,
                  onPrConfig,
                  storage,
                  futureSupervisor,
                  parameters.exitOnFatalFailures,
                  parameters.processingTimeouts,
                  loggerFactory,
                )
              ),
            loggerFactory = loggerFactory,
          )
        }
        _ <- partyReplicatorContainerO match {
          // Initialize party replication only if configured and the participant is active
          case Some(partyReplicatorContainer) if sync.isActive() =>
            EitherT.right[String](partyReplicatorContainer.initializeNext())
          case _ => EitherT.right[String](FutureUnlessShutdown.unit)
        }

        // Read once: traffic enforcement, the Ledger API server (which takes the traffic enforcement
        // backend by value) and the ACS digest processor (which depends on the Ledger API) must start
        // under the same decision even if the replica becomes active in between.
        activeAtStartup = sync.isActive()

        // Initialize the traffic enforcement components if traffic enforcement is enabled and if the
        // participant is active. They start before the Ledger API server, which takes the backend by
        // value. The app's ingestion retries until the Ledger API is up.
        _ <- trafficEnforcementComponentContainersO.traverseTap {
          case (trafficEnforcementAppContainer, trafficEnforcementBackendContainer) =>
            if (activeAtStartup) {
              EitherT.right[String](for {
                _ <- trafficEnforcementAppContainer.initializeNext()
                // The traffic enforcement backend is initialized after the app to ensure the Ledger APIs requests can be served when started
                _ <- trafficEnforcementBackendContainer.initializeNext()
              } yield ())
            } else {
              logger.info("Traffic enforcement app is not started due to inactive state")
              EitherT.rightT[FutureUnlessShutdown, String](())
            }
        }

        ledgerApiServerContainer = new LifeCycleContainer[LedgerApiServer](
          stateName = "ledger-api-server",
          create = () =>
            FutureUnlessShutdown.outcomeF(
              LedgerApiServer.initialize(
                ledgerApiIndexService = ledgerApiIndexServiceContainer.asEval.value,
                adminParty = participantId.adminParty.toLf,
                adminTokenDispenser = adminTokenDispenser,
                teaTokenDispenserO = teaTokenDispenserO,
                commandProgressTracker = sync.commandProgressTracker,
                config = arguments.config,
                httpApiMetrics = arguments.metrics.httpApiServer,
                ledgerApiServerBootstrapUtils = ledgerApiServerBootstrapUtils,
                ledgerApiIndexer = ledgerApiIndexerContainer.asEval.value,
                loggerFactory = loggerFactory,
                metrics = arguments.metrics.ledgerApiServer,
                parameters = arguments.parameterConfig,
                participantId = participantId.toLf,
                participantNodePersistentState = persistentState.value,
                syncService = sync,
                partyReplicationEndpointsO = partyReplicatorContainerO.map(container =>
                  PartyReplicationEndpoints(
                    container.asEval.value,
                    sync,
                  )
                ),
                trafficEnforcementBackendO =
                  trafficEnforcementBackendContainerO.map(_.asEval.value),
                pruningConfig = parameters.stores,
                extensionServiceManagerO = extensionServiceManagerO,
              )
            ),
          loggerFactory = loggerFactory,
        )
        _ <-
          // Initialize the Ledger API server only if the participant is active
          if (activeAtStartup) EitherT.right[String](ledgerApiServerContainer.initializeNext())
          else EitherT.right[String](FutureUnlessShutdown.unit)

        acsDigestProcessorManager =
          new LifeCycleContainer[AcsCommitmentProcessorManager](
            "ACS commitment processor manager",
            create = () => {
              val ledgerApiStore =
                ledgerApiIndexerContainer.asEval.value.ledgerApiStore

              val digestProcessorFactory = new DigestProcessorFactoryImpl(
                participantId,
                syncPersistentStateManager.acsDigestStore,
                syncPersistentStateManager.acsCommitmentPeriodStore,
                new DigestProcessorTopologyLookupImpl(
                  ledgerApiStore,
                  sync,
                  parameters.cachingConfigs,
                  futureSupervisor,
                  loggerFactory,
                ),
                ledgerApiIndexServiceContainer.asEval.value.internalIndexService,
                ledgerApiStore,
                ledgerApiStore.stringInterning,
                parameters.acsCommitments,
                alias => metrics.connectedSynchronizerMetrics(alias, participantId).commitments,
                enableAdditionalConsistencyChecks = parameters.enableAdditionalConsistencyChecks,
                timeouts,
                loggerFactory,
              )

              val matcherFactory = new ReceivedAcsCommitmentMatcherFactoryImpl(
                syncPersistentStateManager.acsCommitmentPeriodStore,
                syncPersistentStateManager.acsDigestStore,
                ledgerApiIndexServiceContainer.asEval.value.internalIndexService,
                ledgerApiStore.stringInterning,
                parameters.acsCommitments.matchingParallelism,
                alias => metrics.connectedSynchronizerMetrics(alias, participantId).commitments,
                loggerFactory,
              )

              val manager =
                new AcsCommitmentProcessorManager(
                  digestProcessorFactory,
                  matcherFactory,
                  syncPersistentStateManager.aliasForSynchronizerId,
                  alias => metrics.connectedSynchronizerMetrics(alias, participantId).commitments,
                  parameters.exitOnFatalFailures,
                  futureSupervisor,
                  timeouts,
                  loggerFactory,
                )

              acsCommitmentProcessorPipelineHealth.set(manager.health)

              manager.subscribeToSynchronizerConnections(sync)

              // A persistent state can outlive the config of its synchronizer (e.g. after
              // `repair.delete_synchronizer_config`) or its deactivation by a migration.
              def needsAcsCommitmentProcessing(synchronizerId: SynchronizerId): Boolean =
                ParticipantNodeBootstrap.needsAcsCommitmentProcessing(
                  syncPersistentStateManager.synchronizerConnectionConfigStore
                    .getAllStatusesFor(synchronizerId)
                    .fold(_ => Seq.empty, identity)
                )

              // Start digest processors for the logical synchronizers that still need ACS commitment
              // processing.
              val synchronizerIdsToStart =
                syncPersistentStateManager.getAllLogical.keys.filter(needsAcsCommitmentProcessing)
              val startProcessorsF =
                MonadUtil.sequentialTraverse_(synchronizerIdsToStart)(synchronizerId =>
                  manager
                    .getOrCreate(synchronizerId)
                    .digestProcessorManager
                    .reinitializeIfEmptyAndStartRunningDigestProcessor()
                )
              FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
                startProcessorsF,
                "Failed to start running digest processors for all known logical synchronizers",
              )

              FutureUnlessShutdown.pure(manager)
            },
            loggerFactory,
          )

        _ <- MonadUtil.when(activeAtStartup)(
          EitherT.right[String](acsDigestProcessorManager.initializeNext())
        )
      } yield {
        val ledgerApiDependentServices =
          new StartableStoppableLedgerApiDependentServices(
            config,
            parameters,
            packageService,
            sync,
            participantId,
            clock,
            adminServerRegistry,
            adminTokenDispenser,
            partyReplicatorContainerO.map(_.asEval),
            acsReplicatorContainerO.map(_.asEval),
            ledgerApiIndexerContainer.asEval.map(_.ledgerApiStore),
            ledgerApiIndexServiceContainer.asEval.map(_.internalIndexService),
            futureSupervisor,
            loggerFactory,
            tracerProvider,
          )

        adminServerRegistry
          .addServiceU(
            v30.TrafficControlServiceGrpc.bindService(
              new GrpcTrafficControlService(sync, loggerFactory),
              executionContext,
            )
          )
        adminServerRegistry
          .addServiceU(
            v30.SynchronizerConnectivityServiceGrpc
              .bindService(
                new GrpcSynchronizerConnectivityService(
                  sync,
                  synchronizerAliasManager,
                  parameters.processingTimeouts,
                  loggerFactory,
                ),
                executionContext,
              )
          )
        adminServerRegistry
          .addServiceU(
            v30.ParticipantInspectionServiceGrpc.bindService(
              new GrpcParticipantInspectionService(
                sync.stateInspection,
                new CommitmentInspection(
                  syncPersistentStateManager,
                  new SynchronizerOffsetStoreImpl(persistentState.map(_.ledgerApiStore)),
                  ledgerApiIndexServiceContainer.asEval.map(_.internalIndexService),
                  syncPersistentStateManager.ledgerApiStore.map(_.stringInterning),
                  loggerFactory,
                  parallelism = PositiveInt.tryCreate(4),
                ),
                ips,
                indexedStringStore,
                synchronizerAliasManager,
                parameters.processingTimeouts,
                loggerFactory,
              ),
              executionContext,
            )
          )
        adminServerRegistry
          .addServiceU(
            v30.ResourceManagementServiceGrpc.bindService(
              new GrpcResourceManagementService(resourceManagementService, loggerFactory),
              executionContext,
            )
          )
        adminServerRegistry
          .addServiceU(
            SynchronizerTimeServiceGrpc.bindService(
              GrpcSynchronizerTimeService
                .forParticipant(sync.lookupSynchronizerTimeTracker, loggerFactory),
              executionContext,
            )
          )
        adminServerRegistry.addServiceU(replicationServiceFactory(storage))
        adminServerRegistry
          .addServiceU(
            v30.PruningServiceGrpc.bindService(
              new GrpcPruningService(participantId, sync, pruningScheduler, loggerFactory),
              executionContext,
            )
          )

        if (parameters.enableRepairService) {
          adminServerRegistry
            .addServiceU(
              v30.ParticipantRepairServiceGrpc.bindService(
                new GrpcParticipantRepairService(
                  sync,
                  acsDigestProcessorManager.asEval,
                  ledgerApiIndexServiceContainer.asEval.map(_.internalIndexService),
                  parameters,
                  loggerFactory,
                ),
                executionContext,
              )
            )
        }

        adminServerRegistry
          .addServiceU(
            ApiInfoServiceGrpc.bindService(
              new GrpcApiInfoService(CantonGrpcUtil.ApiName.AdminApi),
              executionContext,
            )
          )

        addCloseable(syncCryptoSignerWithSessionKeys)
        addCloseable(sync)
        addCloseable(synchronizerConnectionConfigStore)
        addCloseable(synchronizerAliasManager)
        addCloseable(syncPersistentStateManager)
        addCloseable(synchronizerRegistry)
        addCloseable(resourceManagementService)
        persistentState.map(addCloseable).discard
        addCloseable(packageService)
        addCloseable(indexedStringStore)
        addCloseable(topologyDispatcher)
        addCloseable(schedulers)
        addCloseable(ledgerApiIndexServiceContainer.currentAutoCloseable())
        partyReplicatorContainerO.foreach(repl => addCloseable(repl.currentAutoCloseable()))
        acsReplicatorContainerO.foreach(repl => addCloseable(repl.currentAutoCloseable()))
        addCloseable(ledgerApiServerContainer.currentAutoCloseable())
        addCloseable(acsDigestProcessorManager.currentAutoCloseable())
        addCloseable(ledgerApiDependentServices)
        addCloseable(mutablePackageMetadataView)
        // Health components owned by the bootstrap, not closed by the health service.
        addCloseable(acsCommitmentProcessorPipelineHealth)
        addCloseable(ledgerApiIndexerHealth)

        // return values
        ParticipantServices(
          persistentStateContainer = persistentStateContainer,
          mutablePackageMetadataView = mutablePackageMetadataView,
          ledgerApiIndexerContainer = ledgerApiIndexerContainer,
          cantonSyncService = sync,
          ledgerApiIndexServiceContainer = ledgerApiIndexServiceContainer,
          schedulers = schedulers,
          acsReplicatorContainerO = acsReplicatorContainerO,
          partyReplicatorContainerO = partyReplicatorContainerO,
          ledgerApiServerContainer = ledgerApiServerContainer,
          startableStoppableLedgerApiDependentServices = ledgerApiDependentServices,
          participantTopologyDispatcher = topologyDispatcher,
          trafficEnforcementBackendContainerO = trafficEnforcementBackendContainerO,
          trafficEnforcementAppContainerO = trafficEnforcementAppContainerO,
          acsCommitmentProcessorManager = acsDigestProcessorManager,
        )
      }
    }
  }

  override protected def member(uid: UniqueIdentifier): Member = ParticipantId(uid)

  override protected def mkNodeHealthService(
      storage: Storage
  ): (DependenciesHealthService, LivenessHealthService) = {
    val constantSoftDependencies = Seq(
      acsCommitmentProcessorPipelineHealth,
      ledgerApiIndexerHealth,
    )

    val readiness = DependenciesHealthService(
      "participant",
      logger,
      timeouts,
      criticalDependencies = storage +: crypto.toList,
      // The sync service won't be reporting Ok until the node is initialized, but that shouldn't prevent traffic from
      // reaching the node
      softDependencies = Eval.always(
        constantSoftDependencies ++
          connectedSynchronizersHealthRef.get.toList.flatMap(_.allHealthComponents)
      ),
    )
    val liveness = LivenessHealthService.alwaysAlive(logger, timeouts)
    (readiness, liveness)
  }

  override protected def bindNodeStatusService(): ServerServiceDefinition =
    v30.ParticipantStatusServiceGrpc.bindService(
      new GrpcParticipantStatusService(getNodeStatus, loggerFactory),
      executionContext,
    )

  override def config: ParticipantNodeConfig = arguments.config

  /** If set to `Some(path)`, every sequencer client will record all received events to the
    * directory `path`.
    */
  protected val recordSequencerInteractions: AtomicReference[Option[RecordingConfig]] =
    new AtomicReference(None)
  protected val replaySequencerConfig: AtomicReference[Option[ReplayConfig]] = new AtomicReference(
    None
  )

  /** Health of all connected synchronizers, set once the sync service has been created. Used to
    * report the health components of every connected synchronizer as soft dependencies of the
    * node's health service.
    */
  private val connectedSynchronizersHealthRef =
    new AtomicReference[Option[ConnectedSynchronizersHealth]](None)

  private lazy val ledgerApiIndexerHealth: MutableHealthComponent =
    MutableHealthComponent(loggerFactory, LedgerApiIndexer.healthComponentName, timeouts)

  private lazy val acsCommitmentProcessorPipelineHealth =
    new MutableHealthQuasiComponent[HealthComponent](
      loggerFactory = loggerFactory,
      uninitializedName = AcsCommitmentProcessorManager.healthName,
      timeouts = timeouts,
      // This deviates from the default values, because ACS commitment components report error states
      // as degradations and not as failures or fatal errors
      initialHealthState = AcsCommitmentHealthState.NotInitialized.componentHealthState,
      initialClosingState = AcsCommitmentHealthState.Stopped.componentHealthState,
    ) with HealthComponent
}

object ParticipantNodeBootstrap {
  val LoggerFactoryKeyName: String = "participant"

  /** Whether a logical synchronizer still needs ACS commitment processing when the participant
    * becomes active, given the statuses of its connection configs (empty if it has none).
    *
    * Synchronizers without configs and synchronizers whose configs are all `Inactive` don't: after
    * a purge, their digest processor can't be reinitialized because there is no active connection.
    *
    * This is deliberately not `isActive`: during an LSU (`LsuSource`/`LsuTarget`) or a hard
    * migration, the processor still has to start and catch up on the events from before it.
    */
  private[participant] def needsAcsCommitmentProcessing(
      configStatuses: Seq[SynchronizerConnectionConfigStore.Status]
  ): Boolean =
    configStatuses.exists(_ =!= SynchronizerConnectionConfigStore.Inactive)

  final case class ParticipantServices(
      persistentStateContainer: LifeCycleContainer[ParticipantNodePersistentState],
      mutablePackageMetadataView: MutablePackageMetadataViewImpl,
      ledgerApiIndexerContainer: LifeCycleContainer[LedgerApiIndexer],
      // None if traffic enforcement is disabled
      trafficEnforcementBackendContainerO: Option[
        LifeCycleContainer[TrafficEnforcementBackendImpl]
      ],
      // None if traffic enforcement is disabled
      trafficEnforcementAppContainerO: Option[LifeCycleContainer[TrafficEnforcementApp]],
      cantonSyncService: CantonSyncService,
      ledgerApiIndexServiceContainer: LifeCycleContainer[LedgerApiIndexService],
      schedulers: Schedulers,
      acsReplicatorContainerO: Option[LifeCycleContainer[AcsReplicator]],
      partyReplicatorContainerO: Option[LifeCycleContainer[PartyReplicator]],
      ledgerApiServerContainer: LifeCycleContainer[LedgerApiServer],
      startableStoppableLedgerApiDependentServices: StartableStoppableLedgerApiDependentServices,
      participantTopologyDispatcher: ParticipantTopologyDispatcher,
      acsCommitmentProcessorManager: LifeCycleContainer[AcsCommitmentProcessorManager],
  )
}

class ParticipantNode(
    val id: ParticipantId,
    val metrics: ParticipantMetrics,
    val config: ParticipantNodeConfig,
    nodeParameters: ParticipantNodeParameters,
    val storage: Storage,
    override protected val clock: Clock,
    val cryptoPureApi: CryptoPureApi,
    private[canton] val participantServices: ParticipantServices,
    override val adminTokenDispenser: CantonAdminTokenDispenser,
    val recordSequencerInteractions: AtomicReference[Option[RecordingConfig]],
    val replaySequencerConfig: AtomicReference[Option[ReplayConfig]],
    val loggerFactory: NamedLoggerFactory,
    healthData: => Seq[ComponentStatus],
) extends CantonNode
    with NamedLogging
    with HasUptime {

  override type Status = ParticipantStatus

  // Stop ingestion before the bootstrap closes the Ledger API; early registrations own failed startup.
  override def close(): Unit =
    LifeCycle.close(
      participantServices.trafficEnforcementBackendContainerO
        .map(_.currentAutoCloseable())
        .toList ++
        participantServices.trafficEnforcementAppContainerO.map(_.currentAutoCloseable()).toList
    )(logger)

  private[canton] def sync: CantonSyncService = participantServices.cantonSyncService

  def readySynchronizers: Map[PhysicalSynchronizerId, SubmissionReady] =
    sync.readySynchronizers.values.toMap

  private def supportedProtocolVersions: Seq[ProtocolVersion] = {
    val supportedPvs = ProtocolVersionCompatibility.supportedProtocols(nodeParameters)
    nodeParameters.protocolConfig.minimumProtocolVersion match {
      case Some(pv) => supportedPvs.filter(p => p >= pv)
      case None => supportedPvs
    }
  }

  override def status: ParticipantStatus = {
    val ports = Map("ledger" -> config.ledgerApi.port, "admin" -> config.adminApi.port) ++
      Option.when(config.httpLedgerApi.enabled)("json" -> config.httpLedgerApi.port)
    val synchronizers = readySynchronizers
    val topologyQueues = participantServices.participantTopologyDispatcher.queueStatus

    ParticipantStatus(
      id.uid,
      uptime(),
      ports,
      synchronizers,
      sync.isActive(),
      topologyQueues,
      healthData,
      version = ReleaseVersion.current,
      supportedProtocolVersions = supportedProtocolVersions,
    )

  }

  override def isActive: Boolean = storage.isActive

  /** @param isTriggeredManually
    *   True if the call of this method is triggered by an explicit call to the connectivity
    *   service, false if the call of this method is triggered by a node restart or transition to
    *   active
    */
  def reconnectSynchronizersIgnoreFailures(isTriggeredManually: Boolean)(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    if (sync.isActive())
      sync
        .reconnectSynchronizers(
          ignoreFailures = true,
          isTriggeredManually = isTriggeredManually,
          mustBeActive = true,
        )
        .map(_ => ())
    else {
      logger.info("Not reconnecting to synchronizers as instance is passive")
      EitherTUtil.unitUS
    }

}
