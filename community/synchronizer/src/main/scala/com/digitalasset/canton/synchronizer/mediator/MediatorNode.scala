// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.mediator

import cats.Eval
import cats.data.{EitherT, OptionT}
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.admin.mediator.v30.MediatorStatusServiceGrpc.MediatorStatusService
import com.digitalasset.canton.auth.CantonAdminTokenDispenser
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.connection.GrpcApiInfoService
import com.digitalasset.canton.connection.v30.ApiInfoServiceGrpc
import com.digitalasset.canton.crypto.{
  Crypto,
  CryptoHandshakeValidator,
  SynchronizerCrypto,
  SynchronizerCryptoClient,
  SynchronizerCryptoPureApi,
}
import com.digitalasset.canton.environment.*
import com.digitalasset.canton.health.*
import com.digitalasset.canton.health.admin.data.{WaitingForExternalInput, WaitingForInitialization}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.UnlessShutdown.Outcome
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, HasCloseContext, LifeCycle}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.mediator.admin.v30.MediatorInitializationServiceGrpc
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, CantonMutableHandlerRegistry}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.Storage
import com.digitalasset.canton.sequencing.SequencerConnections
import com.digitalasset.canton.sequencing.client.pool.{
  GrpcSequencerConnectionPoolFactory,
  SequencerConnectionPool,
}
import com.digitalasset.canton.sequencing.client.{
  BftTopologyForInitDownloader,
  RecordingConfig,
  ReplayConfig,
  RequestSigner,
  SequencerClient,
  SequencerClientConfig,
  SequencerClientFactory,
}
import com.digitalasset.canton.store.*
import com.digitalasset.canton.synchronizer.Synchronizer
import com.digitalasset.canton.synchronizer.mediator.VerdictSenderParameters
import com.digitalasset.canton.synchronizer.mediator.admin.data.MediatorNodeStatus
import com.digitalasset.canton.synchronizer.mediator.admin.gprc.{
  InitializeMediatorRequest,
  InitializeMediatorResponse,
}
import com.digitalasset.canton.synchronizer.mediator.service.{
  GrpcMediatorInitializationService,
  GrpcMediatorStatusService,
}
import com.digitalasset.canton.synchronizer.mediator.store.{
  MediatorSynchronizerConfiguration,
  MediatorSynchronizerConfigurationStore,
}
import com.digitalasset.canton.synchronizer.metrics.MediatorMetrics
import com.digitalasset.canton.synchronizer.service.GrpcSequencerConnectionService
import com.digitalasset.canton.time.{Clock, HasUptime, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreInitializationStatus.Initialized
import com.digitalasset.canton.topology.admin.grpc.{PsidLookup, TopologyStoreInitializationStatus}
import com.digitalasset.canton.topology.client.SynchronizerTopologyClient
import com.digitalasset.canton.topology.processing.{
  InitialTopologySnapshotValidator,
  TopologyTransactionProcessor,
}
import com.digitalasset.canton.topology.store.TopologyStore
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, MonadUtil}
import com.digitalasset.canton.version.{
  ProtocolVersion,
  ProtocolVersionCompatibility,
  ReleaseVersion,
}
import com.google.common.annotations.VisibleForTesting
import io.grpc.ServerServiceDefinition
import monocle.macros.syntax.lens.*
import org.apache.pekko.actor.ActorSystem

import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.util.Success

/** configuration parameters for the delayed verdict sender
  *
  * In order to reduce the load on the sequencer, we can configure the mediators to delay the
  * sending of the verdicts to the sequencer. For every verdict, threshold + immediateExtra
  * mediators will send the verdict immediately.
  *
  * The rest will start to send verdicts after an initial delay plus an incremental delay based on
  * their priority in the queue. The priority is determined rotating the order of the mediators in
  * the topology state using the request-id as an offset (modulo the number of active mediators).
  *
  * @param enabled
  *   if true (default), then verdicts will be sent with a delay
  * @param livenessMargin
  *   how many verdicts will be sent immediately in excess of threshold
  * @param immediateBeforeDeadline
  *   immediately send the verdict if we are approaching the deadline
  * @param initialDelay
  *   how long should a mediator wait before sending
  * @param delay
  *   incremental delay between senders
  */
final case class DelayedVerdictSenderConfig(
    enabled: Boolean = true,
    livenessMargin: NonNegativeInt = DelayedVerdictSenderConfig.DefaultLivenessMargin,
    immediateBeforeDeadline: config.NonNegativeFiniteDuration =
      DelayedVerdictSenderConfig.DefaultImmediateBeforeDeadline,
    initialDelay: config.NonNegativeFiniteDuration = DelayedVerdictSenderConfig.DefaultInitialDelay,
    delay: config.NonNegativeFiniteDuration = DelayedVerdictSenderConfig.DefaultDelay,
)

object DelayedVerdictSenderConfig {
  private val DefaultLivenessMargin = NonNegativeInt.three
  private val DefaultImmediateBeforeDeadline = config.NonNegativeFiniteDuration.ofSeconds(5)
  private val DefaultInitialDelay = config.NonNegativeFiniteDuration.ofSeconds(3)
  private val DefaultDelay = config.NonNegativeFiniteDuration.ofSeconds(1)
}

/** Various parameters for non-standard mediator settings
  *
  * @param dontWarnOnDeprecatedPV
  *   if true, then this mediator will not emit a warning when connecting to a sequencer using a
  *   deprecated protocol version.
  */
final case class MediatorNodeParameterConfig(
    override val devVersionSupport: Boolean = false,
    override val alphaVersionSupport: Boolean = false,
    override val betaVersionSupport: Boolean = false,
    override val dontWarnOnDeprecatedPV: Boolean = false,
    override val batching: MediatorBatchingConfig = MediatorBatchingConfig(),
    override val caching: MediatorCachingConfigs = MediatorCachingConfigs(),
    override val watchdog: Option[WatchdogConfig] = None,
    delayedVerdictSender: DelayedVerdictSenderConfig = DelayedVerdictSenderConfig(),
) extends ProtocolConfig
    with LocalNodeParametersConfig

final case class MediatorNodeParameters(
    general: CantonNodeParameters.General,
    protocol: CantonNodeParameters.Protocol,
    delayedVerdictSender: DelayedVerdictSenderConfig,
    override val batchingConfig: MediatorBatchingConfig = MediatorBatchingConfig(),
    override val cachingConfigs: MediatorCachingConfigs = MediatorCachingConfigs(),
) extends CantonNodeParameters
    with HasGeneralCantonNodeParameters
    with HasProtocolCantonNodeParameters {
  def verdictSenderParameters: VerdictSenderParameters = VerdictSenderParameters(
    enableDelay = delayedVerdictSender.enabled,
    livenessMargin = delayedVerdictSender.livenessMargin,
    immediateBeforeDeadline = delayedVerdictSender.immediateBeforeDeadline,
    initialDelay = delayedVerdictSender.initialDelay,
    delay = delayedVerdictSender.delay,
    parallelism = batchingConfig.parallelism,
  )
}

final case class RemoteMediatorConfig(
    adminApi: FullClientConfig,
    token: Option[String] = None,
    httpHealth: Option[HttpHealthServerConfig] = None,
) extends NodeConfig {
  override def clientAdminApi: ClientConfig = adminApi
  override def httpHealthClientConfig: Option[HttpHealthServerConfig] = httpHealth
}

/** Mediator Node configuration that defaults to auto-init
  */
final case class MediatorNodeConfig(
    override val adminApi: AdminServerConfig = AdminServerConfig(),
    override val storage: StorageConfig = StorageConfig.Memory(),
    override val crypto: CryptoConfig = CryptoConfig(),
    replication: Option[ReplicationConfig] = None,
    override val init: InitConfig = InitConfig(),
    timeTracker: SynchronizerTimeTrackerConfig = SynchronizerTimeTrackerConfig(),
    override val sequencerClient: SequencerClientConfig = SequencerClientConfig(),
    caching: MediatorCachingConfigs = MediatorCachingConfigs(),
    override val parameters: MediatorNodeParameterConfig = MediatorNodeParameterConfig(),
    mediator: MediatorConfig = MediatorConfig(),
    override val monitoring: NodeMonitoringConfig = NodeMonitoringConfig(),
    override val topology: TopologyConfig = TopologyConfig(),
) extends LocalNodeConfig
    with ConfigDefaults[Option[DefaultPorts], MediatorNodeConfig] {

  override def nodeTypeName: String = "mediator"

  override def clientAdminApi: ClientConfig = adminApi.clientConfig

  def toRemoteConfig: RemoteMediatorConfig = RemoteMediatorConfig(adminApi.clientConfig)

  def replicationEnabled: Boolean = replication.exists(_.isEnabled)

  override def withDefaults(
      ports: Option[DefaultPorts]
  ): MediatorNodeConfig =
    ports
      .fold(this)(ports =>
        this
          .focus(_.adminApi.internalPort)
          .modify(ports.mediatorAdminApiPort.setDefaultPort)
      )
      .focus(_.replication)
      .modify(ReplicationConfig.withDefaultO(storage, _))
}

class MediatorNodeBootstrap(
    arguments: CantonNodeBootstrapCommonArguments[
      MediatorNodeConfig,
      MediatorNodeParameters,
      MediatorMetrics,
    ],
    protected val replicaManager: MediatorReplicaManager,
)(
    implicit executionContext: ExecutionContextIdlenessExecutorService,
    implicit val executionSequencerFactory: ExecutionSequencerFactory,
    scheduler: ScheduledExecutorService,
    actorSystem: ActorSystem,
) extends CantonNodeBootstrapImpl[
      MediatorNode,
      MediatorNodeConfig,
      MediatorNodeParameters,
      MediatorMetrics,
    ](arguments) {

  override protected def member(uid: UniqueIdentifier): Member = MediatorId(uid)
  override def metrics: BaseMetrics = arguments.metrics

  override protected def adminTokenConfig: AdminTokenConfig = config.adminApi.adminTokenConfig

  private def synchronizerTopologyManager: Option[SynchronizerTopologyManager] =
    getNode.flatMap(_.replicaManager.mediatorRuntime).map(_.mediator.topologyManager)

  override protected def sequencedTopologyStores
      : Seq[TopologyStoreInitializationStatus[SynchronizerStore, TopologyStore]] =
    synchronizerTopologyManager.map(_.store).toList.map(Initialized(_))

  override protected def sequencedTopologyManagers
      : Seq[TopologyStoreInitializationStatus[SynchronizerStore, TopologyManager.Aux]] =
    synchronizerTopologyManager.toList.map(Initialized[SynchronizerStore, TopologyManager.Aux](_))

  override protected def lookupTopologyClient(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyClient] =
    replicaManager.mediatorRuntime
      .map(_.mediator.topologyClient)
      .filter(_.psid === psid)

  override protected def lookupSynchronizerTimeTracker(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTimeTracker] =
    replicaManager.mediatorRuntime
      .flatMap(rt => Option.when(rt.mediator.topologyClient.psid === psid)(rt.mediator.timeTracker))

  override protected lazy val lookupActivePsid: PsidLookup =
    synchronizerId =>
      synchronizerTopologyManager
        .map(_.psid)
        .filter(_.logical === synchronizerId)

  private lazy val deferredSequencerClientHealth =
    MutableHealthComponent(loggerFactory, SequencerClient.healthName, timeouts)

  private val deferredSequencerConnectionPoolHealthRef =
    new AtomicReference[() => Seq[HealthQuasiComponent]](() => Seq.empty)

  override protected def mkNodeHealthService(
      storage: Storage
  ): (DependenciesHealthService, LivenessHealthService) = {
    val liveness = LivenessHealthService(
      logger,
      timeouts,
      fatalDependencies = Seq(deferredSequencerClientHealth),
    )
    val readiness =
      DependenciesHealthService(
        "mediator",
        logger,
        timeouts,
        criticalDependencies = Seq(
          storage
        ),
        softDependencies = Eval.always(
          deferredSequencerConnectionPoolHealthRef.get.apply() ++ Seq(deferredSequencerClientHealth)
        ),
        serviceCriticalDependencies = Seq(liveness),
      )

    (readiness, liveness)
  }

  override protected def bindNodeStatusService(): ServerServiceDefinition =
    MediatorStatusService.bindService(
      new GrpcMediatorStatusService(getNodeStatus, loggerFactory),
      executionContext,
    )

  private class WaitForMediatorToSynchronizerInit(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: Crypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      mediatorId: MediatorId,
      authorizedTopologyManager: AuthorizedTopologyManager,
      healthService: DependenciesHealthService,
  ) extends BootstrapStageWithStorage[
        MediatorNode,
        StartupNode,
        (StaticSynchronizerParameters, PhysicalSynchronizerId),
      ](
        "wait-for-mediator-to-synchronizer-init",
        bootstrapStageCallback,
        storage,
        false, // this stage does not have auto-init
      )
      with GrpcMediatorInitializationService.Callback {

    override def getAdminToken: Option[String] = Some(adminTokenDispenser.getCurrentToken.secret)

    adminServerRegistry
      .addServiceU(
        MediatorInitializationServiceGrpc
          .bindService(
            new GrpcMediatorInitializationService(this, loggerFactory),
            executionContext,
          )
      )
    adminServerRegistry.addServiceU(
      ApiInfoServiceGrpc.bindService(
        new GrpcApiInfoService(CantonGrpcUtil.ApiName.AdminApi),
        executionContext,
      )
    )

    private val synchronizerConfigurationStore =
      MediatorSynchronizerConfigurationStore(storage, timeouts, loggerFactory)
    addCloseable(synchronizerConfigurationStore)
    addCloseable(deferredSequencerClientHealth)

    override protected def stageCompleted(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Option[(StaticSynchronizerParameters, PhysicalSynchronizerId)]] =
      OptionT(synchronizerConfigurationStore.fetchConfiguration()).map {
        mediatorSynchronizerConfiguration =>
          (
            mediatorSynchronizerConfiguration.synchronizerParameters,
            mediatorSynchronizerConfiguration.synchronizerId,
          )

      }.value

    override protected def buildNextStage(
        result: (
            StaticSynchronizerParameters,
            PhysicalSynchronizerId,
        )
    ): EitherT[FutureUnlessShutdown, String, StartupNode] = {

      val (staticSynchronizerParameters, psid) = result

      val pv = staticSynchronizerParameters.protocolVersion

      for {

        _ <-
          if (pv.isSupported)
            EitherTUtil.unitUS
          else
            EitherT.liftF(
              FutureUnlessShutdown.failed(
                new IllegalStateException(
                  s"Mediator ${ReleaseVersion.current} does not support protocol version $pv"
                )
              )
            )

        synchronizerTopologyStore <- EitherT
          .right(
            TopologyStore
              .create(
                SynchronizerStore(psid),
                storage,
                indexedStringStore,
                predecessor = None,
                staticSynchronizerParameters.protocolVersion,
                timeouts,
                parameters.batchingConfig,
                loggerFactory,
              )
          )
      } yield {
        addCloseable(synchronizerTopologyStore)

        new StartupNode(
          storage,
          indexedStringStore,
          SynchronizerCrypto(crypto, staticSynchronizerParameters),
          adminServerRegistry,
          adminTokenDispenser,
          mediatorId,
          staticSynchronizerParameters,
          authorizedTopologyManager,
          synchronizerConfigurationStore,
          synchronizerTopologyStore,
          healthService,
        )
      }
    }

    override def waitingFor: Option[WaitingForExternalInput] = Some(
      WaitingForInitialization
    )

    override protected def autoCompleteStage(): EitherT[FutureUnlessShutdown, String, Option[
      (StaticSynchronizerParameters, PhysicalSynchronizerId)
    ]] =
      EitherT.rightT(None) // this stage doesn't have auto-init

    override def initialize(request: InitializeMediatorRequest)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, InitializeMediatorResponse] =
      if (isInitialized) {
        logger.info(
          "Received a request to initialize an already initialized mediator. Skipping initialization!"
        )
        EitherT.pure(InitializeMediatorResponse())
      } else {
        completeWithExternalUS {
          logger.info(
            s"Assigning mediator to ${request.synchronizerId} via sequencers ${request.sequencerConnections}"
          )
          val connectionPoolFactory = new GrpcSequencerConnectionPoolFactory(
            clientProtocolVersions = ProtocolVersionCompatibility.supportedProtocols(parameters),
            minimumProtocolVersion = Some(ProtocolVersion.minimum),
            authConfig = parameters.sequencerClient.authToken,
            params = parameters.sequencerClient.clientChannelParams(parameters.tracing.propagation),
            member = mediatorId,
            clock = clock,
            crypto = crypto,
            seedForRandomnessO = arguments.testingConfig.sequencerTransportSeed,
            metrics = arguments.metrics.sequencerClient.connectionPool,
            metricsContext = MetricsContext("psid" -> request.synchronizerId.toProtoPrimitive),
            futureSupervisor = futureSupervisor,
            timeouts = timeouts,
            loggerFactory = loggerFactory,
          )

          for {
            connectionPool <- EitherT.fromEither[FutureUnlessShutdown](
              connectionPoolFactory
                .createFromOldConfig(
                  request.sequencerConnections,
                  expectedPsidO = Some(request.synchronizerId),
                  tracingConfig = parameters.tracing,
                  name = "temp",
                )
                .leftMap(_.toString)
            )
            _ <- connectionPool.start().leftMap(_.toString)
            staticParameters = connectionPool.staticSynchronizerParametersO.getOrElse(
              ErrorUtil.invalidState(
                "a successfully started connection pool must have the static parameters defined"
              )
            )
            _ = connectionPool.close()
            _ <- CryptoHandshakeValidator
              .validate(staticParameters, cryptoConfig)
              .toEitherT[FutureUnlessShutdown]

            configToStore = MediatorSynchronizerConfiguration(
              request.synchronizerId,
              staticParameters,
              request.sequencerConnections,
            )

            _ <- EitherT.right(synchronizerConfigurationStore.saveConfiguration(configToStore))
          } yield (
            staticParameters,
            request.synchronizerId,
          )
        }.map(_ => InitializeMediatorResponse())
      }

  }

  private class StartupNode(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: SynchronizerCrypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      mediatorId: MediatorId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      authorizedTopologyManager: AuthorizedTopologyManager,
      synchronizerConfigurationStore: MediatorSynchronizerConfigurationStore,
      synchronizerTopologyStore: TopologyStore[SynchronizerStore],
      healthService: DependenciesHealthService,
  ) extends BootstrapStage[MediatorNode, RunningNode[MediatorNode]](
        description = "Startup mediator node",
        bootstrapStageCallback,
      )
      with HasCloseContext {

    private val synchronizerLoggerFactory =
      loggerFactory.append("psid", synchronizerTopologyStore.storeId.psid.toString)

    override protected def attempt()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Option[RunningNode[MediatorNode]]] =
      synchronizeWithClosing("starting up mediator node") {
        for {
          // safety check. normally we shouldn't even be able to get to this point without a configuration,
          // because the previous bootstrap stage only completes if it finds a configuration.
          _ <- fetchSynchronizerConfigOrFail(synchronizerConfigurationStore)

          synchronizerOutboxFactory = new SynchronizerOutboxFactory(
            memberId = mediatorId,
            authorizedTopologyManager = authorizedTopologyManager,
            crypto = crypto,
            topologyConfig = config.topology,
            timeouts = timeouts,
            loggerFactory = synchronizerLoggerFactory,
            futureSupervisor = arguments.futureSupervisor,
          )

          _ <- EitherT.right[String](
            replicaManager.setup(
              adminServerRegistry,
              () =>
                mkMediatorRuntime(
                  mediatorId,
                  synchronizerTopologyStore.storeId.psid,
                  indexedStringStore,
                  synchronizerConfigurationStore,
                  storage,
                  crypto,
                  adminServerRegistry,
                  staticSynchronizerParameters,
                  synchronizerTopologyStore,
                  authorizedTopologyManagerStatus = authorizedTopologyManager,
                  config.topology,
                  synchronizerOutboxFactory,
                ),
              storage.isActive,
            )
          )
        } yield {
          val node = new MediatorNode(
            arguments.config,
            mediatorId,
            synchronizerTopologyStore.storeId.psid,
            replicaManager,
            storage,
            clock,
            adminTokenDispenser,
            synchronizerLoggerFactory,
            healthData = healthService.dependencies.map(_.toComponentStatus),
          )
          addCloseable(node)
          Some(new RunningNode(bootstrapStageCallback, node))
        }
      }
  }

  private def fetchSynchronizerConfigOrFail(
      configStore: MediatorSynchronizerConfigurationStore
  ): EitherT[FutureUnlessShutdown, String, MediatorSynchronizerConfiguration] =
    EitherT.fromOptionF(
      fopt = configStore.fetchConfiguration(),
      ifNone =
        s"Mediator synchronizer config has not been set. Must first be initialized by the synchronizer in order to start.",
    )

  private def mkMediatorRuntime(
      mediatorId: MediatorId,
      psid: PhysicalSynchronizerId,
      indexedStringStore: IndexedStringStore,
      synchronizerConfigurationStore: MediatorSynchronizerConfigurationStore,
      storage: Storage,
      crypto: SynchronizerCrypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      synchronizerTopologyStore: TopologyStore[SynchronizerStore],
      authorizedTopologyManagerStatus: TopologyManagerStatus,
      topologyConfig: TopologyConfig,
      synchronizerOutboxFactory: SynchronizerOutboxFactory,
  ): EitherT[FutureUnlessShutdown, String, MediatorRuntime] = {
    val synchronizerLoggerFactory = loggerFactory.append("psid", psid.toString)
    def getSequencerConnectionFromStore: FutureUnlessShutdown[Option[SequencerConnections]] =
      synchronizerConfigurationStore.fetchConfiguration().map(_.map(_.sequencerConnections))

    val connectionPoolFactory = new GrpcSequencerConnectionPoolFactory(
      clientProtocolVersions = ProtocolVersionCompatibility.supportedProtocols(parameters),
      minimumProtocolVersion = Some(ProtocolVersion.minimum),
      authConfig = parameters.sequencerClient.authToken,
      params = parameters.sequencerClient.clientChannelParams(parameters.tracing.propagation),
      member = mediatorId,
      clock = clock,
      crypto = crypto.crypto,
      seedForRandomnessO = arguments.testingConfig.sequencerTransportSeed,
      metrics = arguments.metrics.sequencerClient.connectionPool,
      metricsContext = MetricsContext("psid" -> psid.toProtoPrimitive),
      futureSupervisor = futureSupervisor,
      timeouts = timeouts,
      loggerFactory = synchronizerLoggerFactory,
    )

    val connectionPoolRef = new AtomicReference[Option[SequencerConnectionPool]](None)

    val mediatorRuntimeET = for {
      physicalSynchronizerIdx <- EitherT
        .right(IndexedPhysicalSynchronizer.indexed(indexedStringStore)(psid))

      sequencedEventStore = SequencedEventStore(
        storage,
        physicalSynchronizerIdx,
        timeouts,
        synchronizerLoggerFactory,
      )
      sendTrackerStore = SendTrackerStore()
      sequencerCounterTrackerStore = SequencerCounterTrackerStore(
        storage,
        physicalSynchronizerIdx,
        timeouts,
        synchronizerLoggerFactory,
      )
      topologyProcessorAndClient <-
        EitherT
          .right(
            TopologyTransactionProcessor
              .createProcessorAndClientForSynchronizer(
                synchronizerTopologyStore,
                upgradeTimeFromPredecessor = None,
                sequencerSnapshotTimestamp = None,
                crypto.pureCrypto,
                arguments.parameterConfig,
                arguments.config.topology,
                arguments.clock,
                staticSynchronizerParameters,
                arguments.metrics.topologyCache,
                arguments.futureSupervisor,
                synchronizerLoggerFactory,
              )
          )
      (topologyProcessor, topologyClient) = topologyProcessorAndClient
      _ = ips.add(topologyClient)

      // Session signing keys are used only if they are configured in Canton's configuration file.
      syncCryptoWithOptionalSessionKeys = SynchronizerCryptoClient.createWithOptionalSessionKeys(
        mediatorId,
        psid,
        topologyClient,
        staticSynchronizerParameters,
        crypto,
        cryptoConfig,
        arguments.metrics.cryptoMetrics,
        parameters.cachingConfigs.publicKeyConversionCache,
        timeouts,
        futureSupervisor,
        synchronizerLoggerFactory,
      )
      sequencerClientFactory = SequencerClientFactory(
        psid,
        syncCryptoWithOptionalSessionKeys,
        parameters.sequencerClient,
        arguments.testingConfig,
        staticSynchronizerParameters,
        timeouts,
        clock,
        topologyClient,
        futureSupervisor,
        member =>
          MediatorNodeBootstrap.recordSequencerInteractions
            .get()
            .lift(member)
            .map(Synchronizer.setMemberRecordingPath(member)),
        member =>
          MediatorNodeBootstrap.replaySequencerConfig
            .get()
            .lift(member)
            .map(Synchronizer.defaultReplayPath(member)),
        arguments.metrics.sequencerClient,
        new BftTopologyForInitDownloader(loggerFactory),
        parameters.loggingConfig,
        parameters.exitOnFatalFailures,
        synchronizerLoggerFactory,
      )

      sequencerClientRef =
        GrpcSequencerConnectionService
          .setup(
            adminServerRegistry,
            synchronizerConfigurationStore,
            connectionPoolFactory,
            parameters.tracing,
            loggerFactory,
          )

      // we wait here until the sequencer becomes active. this allows to reconfigure the
      // sequencer client address
      connectionPoolAndSequencerConnections <-
        GrpcSequencerConnectionService.waitUntilSequencerConnectionIsValidWithPool(
          connectionPoolFactory = connectionPoolFactory,
          psid = psid,
          tracingConfig = parameters.tracing,
          flagCloseable = this,
          loadConfig = getSequencerConnectionFromStore,
        )
      (connectionPool, sequencerConnections) = connectionPoolAndSequencerConnections
      _ = connectionPoolRef.set(Some(connectionPool))

      sequencerClient <- sequencerClientFactory
        .create(
          mediatorId,
          sequencedEventStore,
          sendTrackerStore,
          RequestSigner(
            syncCryptoWithOptionalSessionKeys,
            loggerFactory,
          ),
          sequencerConnections,
          synchronizerPredecessor = None,
          connectionPool,
        )
        .leftMap(error => s"Failed to create sequencer client: $error")

      _ = sequencerClientRef.set(sequencerClient)
      _ = deferredSequencerClientHealth.set(sequencerClient.healthComponent)
      _ = deferredSequencerConnectionPoolHealthRef.set(() =>
        sequencerClient.getConnectionPoolHealthStatus
      )

      timeTracker = SynchronizerTimeTracker(
        config.timeTracker,
        clock,
        sequencerClient,
        timeouts,
        loggerFactory,
      )
      _ = topologyClient.setSynchronizerTimeTracker(timeTracker)

      outboxQueue = new SynchronizerOutboxQueueImpl(timeouts, loggerFactory)

      topologyManager = new SynchronizerTopologyManager(
        nodeId = mediatorId.uid,
        clock = clock,
        crypto = crypto,
        staticSynchronizerParameters = staticSynchronizerParameters,
        topologyCacheAggregatorConfig = parameters.batchingConfig.topologyCacheAggregator,
        topologyConfig = config.topology,
        store = synchronizerTopologyStore,
        outboxQueue = outboxQueue,
        disableOptionalTopologyChecks = config.topology.disableOptionalTopologyChecks,
        dispatchQueueBackpressureLimit =
          parameters.general.topologyConfig.dispatchQueueBackpressureLimit,
        exitOnFatalFailures = parameters.exitOnFatalFailures,
        timeouts = timeouts,
        futureSupervisor = futureSupervisor,
        loggerFactory = loggerFactory,
      )

      // TODO(i12076): Request topology information from all sequencers and reconcile
      _ <- MonadUtil.unlessM(
        EitherT.right[String](synchronizerConfigurationStore.isTopologyInitialized())
      )(
        (new StoreBasedSynchronizerTopologyInitializationCallback)
          .callback(
            new InitialTopologySnapshotValidator(
              new SynchronizerCryptoPureApi(staticSynchronizerParameters, crypto.pureCrypto),
              synchronizerTopologyStore,
              parameters.batchingConfig,
              topologyConfig,
              Some(staticSynchronizerParameters),
              timeouts,
              futureSupervisor = futureSupervisor,
              synchronizerLoggerFactory,
            ),
            topologyClient,
            sequencerClient,
            staticSynchronizerParameters.protocolVersion,
          )
          .semiflatMap(_ => synchronizerConfigurationStore.setTopologyInitialized())
      )

      mediatorRuntime <- MediatorRuntimeFactory.create(
        mediatorId,
        storage,
        sequencerCounterTrackerStore,
        sequencedEventStore,
        sequencerClient,
        syncCryptoWithOptionalSessionKeys,
        topologyClient,
        topologyProcessor,
        topologyManager,
        TopologyManagerStatus.combined(authorizedTopologyManagerStatus, topologyManager),
        synchronizerOutboxFactory,
        timeTracker,
        parameters,
        clock,
        arguments.metrics,
        config.mediator,
        synchronizerLoggerFactory,
        arguments.futureSupervisor,
      )
      _ <- mediatorRuntime.start()
    } yield mediatorRuntime

    mediatorRuntimeET.thereafterF {
      case Success(Outcome(Right(_))) => Future.unit
      // In case of error or exception, ensure the pool is closed
      case _ => Future.successful(connectionPoolRef.get.foreach(_.close()))
    }

  }

  override protected def customNodeStages(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: Crypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      nodeId: UniqueIdentifier,
      authorizedTopologyManager: AuthorizedTopologyManager,
      healthServer: GrpcHealthReporter,
      healthService: DependenciesHealthService,
  ): BootstrapStageOrLeaf[MediatorNode] =
    new WaitForMediatorToSynchronizerInit(
      storage,
      indexedStringStore,
      crypto,
      adminServerRegistry,
      adminTokenDispenser,
      MediatorId(nodeId),
      authorizedTopologyManager,
      healthService,
    )

  override protected def onClosed(): Unit =
    super.onClosed()
}

object MediatorNodeBootstrap {
  val LoggerFactoryKeyName: String = "mediator"

  /** If the function maps `member` to `recordConfig`, the sequencer client for `member` will record
    * all sends requested and events received to the directory specified by the recording config. A
    * new recording starts whenever the synchronizer is restarted.
    */
  private[canton] val recordSequencerInteractions
      : AtomicReference[PartialFunction[Member, RecordingConfig]] =
    new AtomicReference(PartialFunction.empty)

  /** If the function maps `member` to `path`, the sequencer client for `member` will replay events
    * from `path` instead of pulling them from the sequencer. A new replay starts whenever the
    * synchronizer is restarted.
    */
  @VisibleForTesting
  val replaySequencerConfig: AtomicReference[PartialFunction[Member, ReplayConfig]] =
    new AtomicReference(PartialFunction.empty)
}

class MediatorNode(
    config: MediatorNodeConfig,
    mediatorId: MediatorId,
    psid: PhysicalSynchronizerId,
    protected[canton] val replicaManager: MediatorReplicaManager,
    storage: Storage,
    override val clock: Clock,
    override val adminTokenDispenser: CantonAdminTokenDispenser,
    override val loggerFactory: NamedLoggerFactory,
    healthData: => Seq[ComponentStatus],
) extends CantonNode
    with NamedLogging
    with HasUptime {

  override type Status = MediatorNodeStatus

  def isActive: Boolean = replicaManager.isActive

  def status: MediatorNodeStatus = {
    val ports = Map("admin" -> config.adminApi.port)

    MediatorNodeStatus(
      mediatorId.uid,
      psid,
      uptime(),
      ports,
      replicaManager.isActive,
      replicaManager.getTopologyQueueStatus,
      healthData,
      ReleaseVersion.current,
    )
  }

  override def close(): Unit = LifeCycle.close(replicaManager, storage)(logger)
}
