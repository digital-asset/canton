// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.sequencing

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.metrics.ExecutorServiceMetrics
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{HashOps, SynchronizerCryptoClient}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.networking.grpc.CantonServerBuilder
import com.digitalasset.canton.protocol.SynchronizerLimits
import com.digitalasset.canton.resource.{Storage, StorageSingleSetup}
import com.digitalasset.canton.sequencer.admin.v30
import com.digitalasset.canton.sequencer.api.v30.SequencerAuthenticationServiceGrpc
import com.digitalasset.canton.sequencer.api.v31.SequencerAuthenticationServiceGrpc as VerifierBoundAuthenticationServiceGrpc
import com.digitalasset.canton.sequencing.authentication.MemberAuthentication
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.block.BlockFormat.{AcknowledgeTag, SendTag}
import com.digitalasset.canton.synchronizer.config.PublicServerConfig
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.Sequencer.SignedSubmissionRequest
import com.digitalasset.canton.synchronizer.sequencer.block.BlockSequencerFactory.OrderingTimeFixMode
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.admin.{
  BftOrderingSequencerAdminService,
  GrpcBftOrderingSequencerPruningAdminService,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.{
  CantonOrderingTopologyProvider,
  SequencerNodeId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.P2PEndpoint
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.PekkoP2PGrpcNetworking.PekkoP2PGrpcNetworkManager
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication.P2PAddAuthTokenHeaderGrpcServerInterceptor
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.standalone.P2PGrpcStandaloneBftOrderingService
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.transport.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.{
  PekkoEnv,
  PekkoFutureUnlessShutdown,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.{
  CloseableActorSystem,
  PekkoModuleSystem,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.standalone.topology.StandaloneOrderingTopologyProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  DefaultAuthenticationTokenManagerConfig,
  DefaultP2PAuthenticationCallbackConfig,
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftOrderingModuleSystemInitializer.BftOrderingStores
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.OrderingTopologyProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.OutputModule.RequestInspector
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.OutputMetadataStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.{
  OutputModule,
  PekkoBlockSubscription,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PNetworkOutModule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.P2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.pruning.data.BftOrdererPruningSchedulerStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.pruning.{
  BftOrdererPruningScheduler,
  PartitionManager,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.{
  BftBlockOrdererConfig,
  BftOrderingModuleSystemInitializer,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.Module.SystemInitializer
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.OrderingRequest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.snapshot.SequencerSnapshotAdditionalInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.PrePrepare
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Mempool,
  Output,
  SequencerNode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PConnectionEventListener,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.{
  FiniteDurationDistribution,
  Probability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.{
  BlockOrderer,
  BlockOrdererHealthStatus,
  RawLedgerBlock,
}
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerNodeParameters
import com.digitalasset.canton.synchronizer.sequencer.errors.SequencerError
import com.digitalasset.canton.synchronizer.sequencer.{AuthenticationServices, SequencerSnapshot}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.standalone.v1.{
  SendRequest,
  SendResponse,
  StandaloneBftOrderingServiceGrpc,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.{
  BftOrderingMessage,
  BftOrderingServiceGrpc,
}
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.{Member, PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.{DelayUtil, MaxBytesToDecompress, PekkoUtil, SingleUseCell}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import io.grpc.protobuf.services.ProtoReflectionServiceV1
import io.grpc.stub.StreamObserver
import io.grpc.{ServerInterceptor, ServerInterceptors, ServerServiceDefinition}
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.scaladsl.{Keep, Sink, Source}
import org.apache.pekko.stream.{KillSwitch, KillSwitches, Materializer}

import java.security.SecureRandom
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{Executors, ThreadLocalRandom}
import scala.concurrent.{ExecutionContextExecutor, Future, Promise}
import scala.util.Random

final class BftBlockOrderer(
    config: BftBlockOrdererConfig,
    publicApi: PublicServerConfig,
    sharedLocalStorage: Storage,
    cryptoApi: SynchronizerCryptoClient,
    sequencerId: SequencerId,
    clock: Clock,
    // Owned and managed by the sequencer runtime, absent in some tests
    authenticationServicesO: Option[AuthenticationServices],
    nodeParameters: SequencerNodeParameters,
    sequencerSubscriptionInitialHeight: Long,
    override val orderingTimeFixMode: OrderingTimeFixMode,
    sequencerSnapshotInfo: Option[SequencerSnapshot.ImplementationSpecificInfo],
    exitOnFatalFailures: Boolean,
    metrics: BftOrderingMetrics,
    executorServiceMetrics: ExecutorServiceMetrics,
    override val loggerFactory: NamedLoggerFactory,
    queryCostMonitoring: Option[QueryCostMonitoringConfig],
    executionContext: ExecutionContextExecutor,
)(implicit materializer: Materializer, tracer: Tracer)
    extends BlockOrderer
    with NamedLogging
    with FlagCloseableAsync
    with HasCloseContext {

  private val initTraceContext: TraceContext = TraceContext.createNew("BftBlockOrderer.new")

  import BftBlockOrderer.*

  implicit val ec: ExecutionContextExecutor =
    config.dedicatedExecutionContextDivisor.fold(executionContext) { divisor =>
      Threading.newExecutionContext(
        "bft-orderer-dedicated-ec",
        noTracingLogger,
        PositiveInt.tryCreate(
          Threading.detectNumberOfThreads(noTracingLogger).value / divisor
        ),
        executorServiceMetrics,
      )
    }

  require(
    sequencerSubscriptionInitialHeight >= BlockNumber.First,
    s"The sequencer subscription initial height must be non-negative, but was $sequencerSubscriptionInitialHeight",
  )

  private val standalonePostOrderingDelay: Option[() => Future[Unit]] =
    config.standalone.flatMap { standaloneConfig =>
      implicit val traceContext: TraceContext = initTraceContext
      standaloneConfig.testSlowdown.flatMap(_.postOrderingDelay).map { delayDistribution =>
        val delay = delayDistribution.generateRandomDuration(ThreadLocalRandom.current())
        logger.info(s"Standalone mode: adding post-ordering delay of $delay")
        () =>
          Future(logger.info("Starting post-ordering delay"))
            .flatMap(_ => DelayUtil.delay(delay))
            .map(_ => logger.info("Completed post-ordering delay, resuming processing"))
      }
    }
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  @volatile private var standalonePostOrderingDelayApplied = false

  private val longRunningExecutor = Executors.newCachedThreadPool()

  private val psId: PhysicalSynchronizerId = cryptoApi.psid

  private implicit val protocolVersion: ProtocolVersion = psId.protocolVersion

  private val thisNode =
    config.standalone.fold(SequencerNodeId.toBftNodeId(sequencerId)) { standaloneConfig =>
      BftNodeId(standaloneConfig.thisSequencerId)
    }

  private implicit val metricsContext: MetricsContext = MetricsContext.Empty

  metrics.performance.enabled = config.enablePerformanceMetrics

  override val timeouts: ProcessingTimeout = nodeParameters.processingTimeouts

  private val standaloneServiceRef = new SingleUseCell[P2PGrpcStandaloneBftOrderingService]

  override def firstBlockHeight: Long = sequencerSubscriptionInitialHeight

  checkConfigSecurity()(initTraceContext)

  private val p2pServerGrpcExecutor =
    Threading.newExecutionContext(
      loggerFactory.threadName + "-dp2p-server-grpc-executor-context",
      noTracingLogger,
      executorServiceMetrics = executorServiceMetrics,
    )

  // Optional server-side HTTP/2- and TCP-level transport instrumentation for incoming P2P connections.
  private val transportMetricsConfig =
    config.initialNetwork.map(_.transportMetrics).getOrElse(P2PTransportMetricsConfig())

  private val serverTransportInstrumentationO: Option[P2PNettyServerInstrumentation] =
    Option.when(transportMetricsConfig.enabled)(
      new P2PNettyServerInstrumentation(transportMetricsConfig.preferEpoll, loggerFactory)
    )

  private val transportMetricsServerInterceptorO: Option[ServerInterceptor] =
    Option.when(transportMetricsConfig.enabled)(new P2PTransportMetricsServerInterceptor)

  // Standalone mode doesn't support authentication
  private val maybeAuthenticationServices =
    Option
      .when(
        config.initialNetwork
          .exists(_.endpointAuthentication.enabled && config.standalone.isEmpty)
      )(
        authenticationServicesO
      )
      .flatten

  private val authenticationTokenManagerConfig =
    config.initialNetwork
      .map(_.endpointAuthentication.authToken)
      .getOrElse(DefaultAuthenticationTokenManagerConfig)

  private val p2pAddAuthTokenHeaderGrpcServerInterceptorO =
    maybeAuthenticationServices.map { authenticationServices =>
      new P2PAddAuthTokenHeaderGrpcServerInterceptor(
        psId,
        sequencerId,
        authenticationServices.syncCryptoForAuthentication.crypto,
        Seq(protocolVersion),
        authenticationTokenManagerConfig,
        config.initialNetwork
          .map(_.endpointAuthentication.callback)
          .getOrElse(DefaultP2PAuthenticationCallbackConfig),
        requireTls = config.initialNetwork.exists(network =>
          network.serverEndpoint.tls.nonEmpty ||
            network.serverEndpoint.externalTlsConfig.exists(_.enabled)
        ),
        getEndpointConfigurationGeneration = endpointId =>
          p2pNetworkManager.connectionManager.getEndpointConfigurationGeneration(endpointId),
        timeouts,
        loggerFactory,
      )
    }

  private val p2pGrpcServerManager = {
    implicit val traceContext: TraceContext = initTraceContext
    new P2PGrpcServerManager(
      config.initialNetwork.map(_.serverEndpoint).map(createServer),
      timeouts,
      loggerFactory,
    )
  }

  private val localStorage = {
    implicit val traceContext: TraceContext = initTraceContext
    config.storage match {
      case Some(storageConfig) =>
        logger.info("Using a dedicated storage configuration for BFT ordering tables")
        StorageSingleSetup.tryCreateAndMigrateStorage(
          storageConfig,
          queryCostMonitoring,
          clock,
          timeouts,
          loggerFactory,
          nodeParameters.devVersionSupport,
        )
      case _ =>
        logger.info("Re-using the existing sequencer storage for BFT ordering tables as well")
        sharedLocalStorage
    }
  }

  private val p2pGrpcConnectionState = new P2PGrpcConnectionState(
    thisNode,
    loggerFactory,
    // Without authentication, even an outgoing connection cannot verify the claimed node ID,
    //  so it doesn't make sense to reject conflicting endpoint associations.
    rejectConflictingEndpointAssociations =
      maybeAuthenticationServices.isDefined && config.initialNetwork
        .map(_.connectionManagementConfig.rejectConflictingEndpointAssociations)
        .getOrElse(P2PConnectionManagementConfig().rejectConflictingEndpointAssociations),
  )

  private val p2pEndpointsStore = setupP2PEndpointsStore(localStorage)(initTraceContext)
  private val availabilityStore =
    AvailabilityStore(
      config.batchAggregator,
      nodeParameters.cachingConfigs,
      metrics,
      localStorage,
      protocolVersion,
      timeouts,
      loggerFactory,
    )

  private val sequencerSnapshotAdditionalInfo = sequencerSnapshotInfo.map { snapshot =>
    implicit val traceContext: TraceContext = initTraceContext
    SequencerSnapshotAdditionalInfo
      .fromProto(protocolVersion, snapshot.info)
      .fold(
        error =>
          sys.error(
            s"BFT ordering bootstrap failed: can't deserialize additional info from sequencer snapshot " +
              s"due to: ${error.message}"
          ),
        additionalInfo => {
          logger.info(s"Received sequencer snapshot additional info: $additionalInfo")
          additionalInfo
        },
      )
  }

  val partitionManager: Option[
    (PartitionManager.PartitionCreator[PekkoEnv], PartitionManager.PartitionPruner[PekkoEnv])
  ] = {
    implicit val traceContext: TraceContext = initTraceContext
    // If this is a newly onboarded node, the partition manager needs to be initialized knowing the initial epochNumber
    // to start partitions from. Otherwise, it will start from the beginning.
    val onboardedSequencerEpochNumberO = for {
      info <- sequencerSnapshotAdditionalInfo
      nodeActiveAt <- info.nodeActiveAt.get(thisNode)
      epochNumber <- nodeActiveAt.startEpochNumber
    } yield epochNumber
    awaitFuture(
      PartitionManager
        .create(
          localStorage,
          timeouts,
          loggerFactory,
          onboardedSequencerEpochNumberO,
          manualVacuumEnabled = config.manualVacuumEnabled,
        ),
      "Initializing partition management",
    )
  }

  private val epochStore = EpochStore(
    config.batchAggregator,
    localStorage,
    protocolVersion,
    timeouts,
    loggerFactory,
  )
  private val outputStore = OutputMetadataStore(localStorage, timeouts, loggerFactory)
  private val pruningSchedulerStore =
    BftOrdererPruningSchedulerStore(localStorage, timeouts, loggerFactory)

  private val isOrdererHealthy = new AtomicBoolean(true)

  private val outputPreviousStoredBlock = new OutputModule.PreviousStoredBlock

  private val PekkoModuleSystem.PekkoModuleSystemInitResult(
    actorSystem,
    initResult,
  ) = createModuleSystem()

  private val mempoolRef = initResult.inputModuleRef
  private val p2pNetworkInModuleRef = initResult.p2pNetworkInModuleRef
  private val p2pNetworkOutAdminModuleRef = initResult.p2pNetworkOutAdminModuleRef
  private val outputModuleRef = initResult.outputModuleRef
  private val p2pNetworkManager = initResult.p2pNetworkManager

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  @volatile private var warnedAboutStandaloneSend = false

  // Start the gRPC server only now because it needs the modules to be available before serving requests,
  //  else creating a peer receiver could end up with a `null` input module.
  p2pGrpcServerManager.startServer()(initTraceContext)

  private def createModuleSystem()
      : PekkoModuleSystem.PekkoModuleSystemInitResult[Mempool.Message] = {
    implicit val traceContext: TraceContext = initTraceContext
    PekkoModuleSystem.tryCreate(
      "bftOrderingPekkoModuleSystem",
      createSystemInitializer(),
      createNetworkManager,
      exitOnFatalFailures,
      isOrdererHealthy,
      config.initTimeout,
      metrics,
      loggerFactory,
    )
  }

  private lazy val blockSubscription =
    new PekkoBlockSubscription[PekkoEnv](
      BlockNumber(sequencerSubscriptionInitialHeight),
      // Passing the output module reference as a closure because, due to Scala init shenanigans with lazy vals,
      //  else it would be _often_ `null`.
      () => outputModuleRef,
      timeouts,
      loggerFactory,
      metrics,
      config.sequencerCoreSubscriptionConfig,
      config.outputEnqueueMaxRetries,
      config.outputEnqueueMaxRetryDelay,
    )(
      abort = sys.error
    )

  private val standaloneSubscriptionKillSwitchF = Option.when(config.standalone.isDefined) {
    implicit val traceContext: TraceContext = initTraceContext
    PekkoUtil
      .runSupervised(
        blockSubscription
          .subscription()
          .async
          .mapAsync(parallelism = 1) { b =>
            implicit val traceContext: TraceContext = b.traceContext
            val standaloneService = standaloneServiceRef.get
            def pushBlock(): Unit = {
              logger.debug(
                s"Standalone mode: pushing block ${b.value.blockHeight} to the standalone service"
              )(b.traceContext)
              standaloneService.foreach(_.push(b.value))
            }
            standalonePostOrderingDelay.fold(Future(pushBlock())) { lazyFuture =>
              // The server is started earlier if standalone mode is enabled
              if (!standalonePostOrderingDelayApplied) {
                standalonePostOrderingDelayApplied = true
                lazyFuture.apply().map(_ => pushBlock())
              } else {
                Future(pushBlock())
              }
            }
          }
          .toMat(Sink.ignore)(Keep.both),
        errorLogMessagePrefix = "Failed to handle state changes",
      )
  }

  private def setupP2PEndpointsStore(
      storage: Storage
  )(implicit traceContext: TraceContext): P2PEndpointsStore[PekkoEnv] = {
    val store = P2PEndpointsStore(storage, timeouts, loggerFactory)
    config.initialNetwork.foreach { network =>
      val overwrite = network.overwriteStoredEndpoints
      awaitFuture(
        for {
          size <-
            if (overwrite) store.clearAllEndpoints().map(_ => 0)
            else store.listEndpoints().map(_.size)
          _ <-
            if (size === 0)
              PekkoFutureUnlessShutdown.sequence(
                network.peerEndpoints
                  .map(e => store.addEndpoint(P2PEndpoint.fromEndpointConfig(e)))
                  .map(_.map(_ => ()))
              )
            else PekkoFutureUnlessShutdown.pure(())
        } yield (),
        "Storing P2P endpoints",
      )
      if (overwrite) {
        logger.info("BFT P2P endpoints from configuration written to the store (overwriting mode)")
      } else {
        logger.info(
          "Using initial BFT network endpoints already present in the store (populated with the configuration " +
            "if the store is empty) instead of the configuration"
        )
      }
    }
    store
  }

  private def createSystemInitializer()(implicit traceContext: TraceContext): SystemInitializer[
    PekkoEnv,
    PekkoP2PGrpcNetworkManager,
    BftOrderingMessage,
    Mempool.Message,
  ] = {
    val stores =
      BftOrderingStores(
        p2pEndpointsStore,
        availabilityStore,
        epochStore,
        epochStoreReader = epochStore,
        outputStore,
        pruningSchedulerStore,
        partitionManager,
      )
    val topologyProvider =
      config.standalone.fold[OrderingTopologyProvider[PekkoEnv]](
        new CantonOrderingTopologyProvider(
          cryptoApi,
          publicApi,
          loggerFactory,
          metrics,
        )
      ) { standaloneConfig =>
        standaloneConfig.testSlowdown
          .flatMap(_.computeDelay)
          .fold {
            new StandaloneOrderingTopologyProvider(
              standaloneConfig,
              cryptoApi.pureCrypto,
              metrics,
              psId,
            )
          } { computeSlowdownConfig =>
            new StandaloneOrderingTopologyProvider(
              standaloneConfig,
              cryptoApi.pureCrypto,
              metrics,
              psId,
              delaySignMessageO = {
                case _: PrePrepare =>
                  computeSlowdownConfig.nextSignPrePrepareDelay
                case _ => None
              },
            )
          }
      }

    new BftOrderingModuleSystemInitializer(
      thisNode,
      config,
      BlockNumber(sequencerSubscriptionInitialHeight),
      stores,
      topologyProvider,
      blockSubscription,
      sequencerSnapshotAdditionalInfo,
      bootstrapMembership =>
        new P2PNetworkOutModule.State(p2pGrpcConnectionState, bootstrapMembership),
      clock,
      new Random(new SecureRandom()),
      metrics,
      loggerFactory,
      timeouts,
      cryptoApi.pureCrypto,
      cryptoApi.ips.getSynchronizerLimits,
      requestInspector =
        config.standalone.fold[RequestInspector](new OutputModule.DefaultRequestInspector)(
          standaloneConfig =>
            StandaloneRequestInspector(
              standaloneConfig.testSlowdown
                .flatMap(_.topologyDelay)
                .flatMap(_.broadcastRequestProbability)
                .map(Probability(_)),
              standaloneConfig.testSlowdown
                .flatMap(_.topologyDelay)
                .flatMap(_.possibleOrderingTopologyChangeInRequestProbability)
                .map(Probability(_)),
              standaloneConfig.testSlowdown
                .flatMap(_.topologyDelay)
                .flatMap(_.requestInspectionDelay),
            )
        ),
      outputPreviousStoredBlock = outputPreviousStoredBlock,
    )
  }

  private val pruningScheduler: BftOrdererPruningScheduler = {
    implicit val traceContext: TraceContext = initTraceContext
    val scheduler = new BftOrdererPruningScheduler(
      pruningSchedulerStore,
      initResult.pruningModuleRef,
      loggerFactory,
      timeouts,
    )
    timeouts.default.await(s"${getClass.getSimpleName} starting pruning scheduler")(
      scheduler
        .start()
        // Recovered in BftSequencerFactory.createBlockOrderer
        .failOnShutdownToAbortException("BftOrdererPruningScheduler")
    )
    scheduler
  }

  private def createNetworkManager(
      connectionEventListener: P2PConnectionEventListener,
      p2pNetworkIn: ModuleRef[BftOrderingMessage],
  )(implicit traceContext: TraceContext) =
    new PekkoP2PGrpcNetworkManager(
      createConnectionManager(connectionEventListener, p2pNetworkIn),
      config,
      timeouts,
      loggerFactory,
      metrics,
    )

  private def createConnectionManager(
      p2pConnectionEventListener: P2PConnectionEventListener,
      p2pNetworkIn: ModuleRef[BftOrderingMessage],
  ) = {
    val maybeGrpcNetworkingAuthenticationInitialState =
      maybeAuthenticationServices.map { authenticationServices =>
        P2PGrpcNetworking.AuthenticationInitialState(
          psId,
          sequencerId,
          authenticationServices,
          authenticationTokenManagerConfig,
          getServerToClientAuthenticationEndpoint(config),
          clock,
        )
      }
    new P2PGrpcConnectionManager(
      ProtocolVersionValidation(protocolVersion),
      thisNode,
      config.initialNetwork
        .map(_.connectionManagementConfig)
        .getOrElse(P2PConnectionManagementConfig()),
      p2pGrpcConnectionState,
      p2pEndpointsStore,
      maybeGrpcNetworkingAuthenticationInitialState,
      getServerToClientAuthenticationEndpoint(config),
      p2pConnectionEventListener,
      p2pNetworkIn,
      metrics,
      clock,
      config.initialNetwork
        .map(_.transportMetrics)
        .getOrElse(P2PTransportMetricsConfig()),
      longRunningExecutor,
      timeouts,
      loggerFactory,
    )
  }

  // Called by the Scala gRPC service binding when we receive a request to establish the P2P gRPC streaming channel;
  //  it either returns a new receiver for the gRPC stream or throws, which fails the stream establishment and
  //  is propagated to the peer as an error.
  private def createPeerReceiverForIncomingConnection(
      sendingStreamObserver: StreamObserver[BftOrderingMessage]
  )(implicit
      traceContext: TraceContext
  ): Option[UnlessShutdown[StreamObserver[BftOrderingMessage]]] =
    p2pNetworkManager.connectionManager.createServerSidePeerReceiver(
      p2pNetworkInModuleRef,
      sendingStreamObserver,
    )

  private def createServer(
      serverConfig: ServerConfig
  )(implicit traceContext: TraceContext): UnlessShutdown[LifeCycle.CloseableServer] =
    synchronizeWithClosingSync("start-P2P-server") {
      import scala.jdk.CollectionConverters.*
      val activeServerBuilder =
        CantonServerBuilder
          .forConfig(
            config = serverConfig,
            executor = p2pServerGrpcExecutor,
            loggerFactory = loggerFactory,
            apiLoggingConfig = nodeParameters.loggingConfig.api,
            tracing = nodeParameters.tracing,
            grpcMetrics = metrics.grpcMetrics,
            nettyServerBuilderCustomizer = serverTransportInstrumentationO
              .map(instrumentation =>
                (builder: NettyServerBuilder) => instrumentation.customize(builder).discard
              )
              .getOrElse((_: NettyServerBuilder) => ()),
          )
          .addService(
            ServerInterceptors.intercept(
              BftOrderingServiceGrpc.bindService(
                new P2PGrpcBftOrderingService(
                  { (sendingStreamObserver, tc) =>
                    implicit val traceContext: TraceContext = tc
                    createPeerReceiverForIncomingConnection(sendingStreamObserver)
                  },
                  loggerFactory,
                ),
                executionContext,
              ),
              List( // Filters are applied in reverse order
                p2pAddAuthTokenHeaderGrpcServerInterceptorO,
                maybeAuthenticationServices.map(_.authenticationServerInterceptor),
                transportMetricsServerInterceptorO,
              ).flatten.asJava,
            ),
            withLogging = false,
          )
          .addService(ProtoReflectionServiceV1.newInstance().bindService(), withLogging = false)
      config.standalone.foreach { _ =>
        val standaloneService =
          new P2PGrpcStandaloneBftOrderingService(orderStandaloneModeSendRequest, loggerFactory)
        standaloneServiceRef.putIfAbsent(standaloneService).discard
        activeServerBuilder
          .addService(
            StandaloneBftOrderingServiceGrpc.bindService(
              standaloneService,
              executionContext,
            ),
            withLogging = false,
          )
          .discard
      }
      // Also offer the authentication service on BFT P2P endpoints, so that the BFT orderers don't have to also know the sequencer API endpoints
      maybeAuthenticationServices.fold(
        logger.info("P2P authentication and endpoint identity conflict rejection disabled")
      ) { authenticationServices =>
        logger.info("P2P authentication enabled")
        activeServerBuilder
          .addService(
            SequencerAuthenticationServiceGrpc.bindService(
              authenticationServices.sequencerAuthenticationService,
              executionContext,
            )
          )
          .discard
        getServerToClientAuthenticationEndpoint(config)
          // Do not even bind the new auth service if PV <= 37
          //  (although, even if bound, the service would still reject requests in that case)
          .filter(_ => MemberAuthentication.requiresVerifier(sequencerId, protocolVersion))
          .foreach { configuredExternalServerEndpoint =>
            activeServerBuilder
              .addService(
                VerifierBoundAuthenticationServiceGrpc.bindService(
                  authenticationServices.sequencerAuthenticationService.forVerifier(
                    MemberAuthentication.Verifier(
                      sequencerId,
                      Endpoint(
                        configuredExternalServerEndpoint.address,
                        configuredExternalServerEndpoint.port,
                      ),
                    )
                  ),
                  executionContext,
                )
              )
              .discard
          }
      }
      logger
        .info(s"successfully bound P2P endpoint ${serverConfig.address}:${serverConfig.port}")
      LifeCycle.toCloseableServer(activeServerBuilder.build, logger, "P2PServer")
    }

  override def send(
      signedSubmissionRequest: SignedSubmissionRequest
  )(implicit traceContext: TraceContext): EitherT[Future, SequencerDeliverError, Unit] =
    config.standalone.fold {
      logger.debug(
        "sending submission " +
          s"with message ID ${signedSubmissionRequest.content.messageId} " +
          s"from ${signedSubmissionRequest.content.sender} " +
          s"to ${signedSubmissionRequest.content.batch.allRecipients} "
      )
      sendToMempool(
        SendTag,
        signedSubmissionRequest.content.messageId.unwrap,
        signedSubmissionRequest.content.sender,
        signedSubmissionRequest.toByteString,
        Some(signedSubmissionRequest.content.maxSequencingTime),
      )
    } { _ =>
      if (!warnedAboutStandaloneSend) {
        logger.warn(
          "BFT standalone mode enabled: ignoring send requests and not sending anything to the mempool"
        )
        warnedAboutStandaloneSend = true
      }
      EitherT.rightT(())
    }

  override def acknowledge(signedAcknowledgeRequest: SignedContent[AcknowledgeRequest])(implicit
      traceContext: TraceContext
  ): EitherT[Future, SequencerDeliverError, Unit] = {
    val request = signedAcknowledgeRequest.content
    logger.debug(s"member ${request.member} acknowledging timestamp ${request.timestamp}")
    sendToMempool(
      AcknowledgeTag,
      "ACK-" + request.timestamp,
      signedAcknowledgeRequest.content.member,
      signedAcknowledgeRequest.toByteString,
      maxSequencingTime = None,
    )
  }

  override def health(implicit traceContext: TraceContext): Future[BlockOrdererHealthStatus] = {
    val isStorageInactive = !localStorage.isActive
    val isOrdererUnhealthy = !isOrdererHealthy.get

    val description =
      if (isStorageInactive) Some("BFT orderer can't connect to database")
      else if (isOrdererUnhealthy)
        Some("BFT orderer encountered a problem, check the logs for errors")
      else None

    Future.successful(
      BlockOrdererHealthStatus(
        isActive = description.isEmpty,
        description,
      )
    )
  }

  override def subscribe(
  )(implicit traceContext: TraceContext): Source[Traced[RawLedgerBlock], KillSwitch] =
    config.standalone.fold(
      blockSubscription
        .subscription()
        .map(tracedBlock => tracedBlock.map(BlockFormat.blockOrdererBlockToRawLedgerBlock(logger)))
    ) { _ =>
      logger.info("BFT standalone mode enabled: not subscribing to any blocks")
      Source
        .empty[Traced[RawLedgerBlock]]
        .viaMat(KillSwitches.single)(
          Keep.right
        ) // In non-standalone mode, the block subscription is not used
    }

  override def sequencingTime(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[CantonTimestamp]] =
    FutureUnlessShutdown.pure(outputPreviousStoredBlock.getBlockNumberAndBftTime.map(_._2))

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  override protected def closeAsync(): Seq[AsyncOrSyncCloseable] = {
    implicit val traceContext: TraceContext = TraceContext.createNew("BftBlockOrderer.closeAsync")

    logger.info("Beginning async BFT block orderer shutdown")

    // Shutdown the P2P network client portion and module system
    SyncCloseable(
      "p2pNetworkManager.close()",
      p2pNetworkManager.close(),
    ) +:
      // Shutdown the server-authenticating server-side filter early (as it's also a client of the auth service),
      //  if authentication is enabled.
      (p2pAddAuthTokenHeaderGrpcServerInterceptorO.map(_.closeAsync()).getOrElse(Seq.empty) ++
        blockSubscription.closeAsync() ++
        Seq[AsyncOrSyncCloseable](
          // Shut down the actors so they stop processing and release resources thereafter
          SyncCloseable("shutdownPekkoActorSystem()", shutdownPekkoActorSystem()),
          SyncCloseable("epochStore.close()", epochStore.close()),
          SyncCloseable("outputStore.close()", outputStore.close()),
          SyncCloseable("availabilityStore.close()", availabilityStore.close()),
          SyncCloseable("p2pEndpointsStore.close()", p2pEndpointsStore.close()),
          SyncCloseable("pruningScheduler.close()", pruningScheduler.close()),
          SyncCloseable("pruningSchedulerStore.close()", pruningSchedulerStore.close()),
          SyncCloseable("PartitionCreator.close()", partitionManager.map(_._1).foreach(_.close())),
          SyncCloseable("PartitionPruner.close()", partitionManager.map(_._2).foreach(_.close())),
        ) ++
        // Shutdown the dedicated local storage if present
        Option
          .when(localStorage ne sharedLocalStorage)(
            SyncCloseable("dedicatedLocalStorage.close()", localStorage.close())
          )
          .toList ++
        // Shutdown the P2P server + connection manager and associated executor
        Seq[AsyncOrSyncCloseable](
          SyncCloseable(
            "p2pGrpcServerManager.close()",
            p2pGrpcServerManager.close(),
          ),
          SyncCloseable(
            "serverTransportInstrumentation.close()",
            serverTransportInstrumentationO.foreach(_.close()),
          ),
          SyncCloseable("p2pServerGrpcExecutor.shutdown()", p2pServerGrpcExecutor.shutdown()),
        ) ++
        // The kill switch ensures that we don't process the remaining contents of the queue buffer
        standaloneSubscriptionKillSwitchF
          .map(ks =>
            SyncCloseable(
              "standaloneSubscriptionKillSwitch.shutdown()",
              ks._1.shutdown(),
            )
          )
          .toList ++
        standaloneServiceRef.get.toList
          .map(s => SyncCloseable("standaloneServiceRef.close()", s.close())) ++
        Seq(
          SyncCloseable(
            "longRunningExecutor.shutdown()",
            longRunningExecutor.shutdown(),
          )
        ))
  }

  override def adminServices: Seq[ServerServiceDefinition] =
    Seq(
      v30.SequencerBftAdministrationServiceGrpc.bindService(
        new BftOrderingSequencerAdminService(
          mempoolRef,
          p2pNetworkOutAdminModuleRef,
          outputModuleRef,
          loggerFactory,
        ),
        executionContext,
      ),
      v30.SequencerBftPruningAdministrationServiceGrpc.bindService(
        new GrpcBftOrderingSequencerPruningAdminService(
          initResult.pruningModuleRef,
          pruningScheduler,
          loggerFactory,
        )(
          executionContext,
          metricsContext,
          initTraceContext,
        ),
        executionContext,
      ),
    )

  override def sequencerSnapshotAdditionalInfo(
      timestamp: CantonTimestamp
  ): EitherT[Future, SequencerError, Option[v30.BftSequencerSnapshotAdditionalInfo]] = {
    implicit val traceContext: TraceContext =
      TraceContext.createNew("BftBlockOrderer.sequencerSnapshotAdditionalInfo")
    val replyPromise = Promise[SequencerNode.SnapshotMessage]()
    val replyRef = new ModuleRef[SequencerNode.SnapshotMessage] {
      override def asyncSend(msg: SequencerNode.SnapshotMessage)(implicit
          traceContext: TraceContext,
          metricsContext: MetricsContext,
      ): Unit =
        replyPromise.success(msg)
    }
    outputModuleRef.asyncSend(
      Output.SequencerSnapshotMessage.GetAdditionalInfo(timestamp, replyRef)
    )
    EitherT(replyPromise.future.map {
      case SequencerNode.SnapshotMessage.AdditionalInfo(info) =>
        Right(Some(info))
      case SequencerNode.SnapshotMessage.AdditionalInfoRetrievalError(errorMessage) =>
        Left(SequencerError.SnapshotNotFound.CouldNotRetrieveSnapshot(errorMessage))
    })
  }

  private def shutdownPekkoActorSystem()(implicit traceContext: TraceContext): Unit = {
    logger.info(s"shutting down the actor system")
    LifeCycle.close(
      new CloseableActorSystem(
        actorSystem,
        logger,
        timeouts.shutdownProcessing,
      )
    )(logger)
  }

  private def sendToMempool(
      tag: String,
      messageId: String,
      sender: Member,
      payload: ByteString,
      maxSequencingTime: Option[CantonTimestamp],
  )(implicit traceContext: TraceContext): EitherT[Future, SequencerDeliverError, Unit] =
    sendToMempoolGeneric(tag, messageId, payload, maxSequencingTime, Some(sender))

  private def orderStandaloneModeSendRequest(
      request: SendRequest
  )(implicit traceContext: TraceContext): Future[SendResponse] =
    ProtoValidation.validateAfter(
      request.tag,
      "SendRequest.tag",
      ProtocolVersionValidation(protocolVersion),
      ProtocolVersion.v38,
    ) match {
      case Left(error) => Future.successful(SendResponse(Some(error.message.toProtoUnvalidated)))
      case Right(tag) =>
        sendToMempoolGeneric(tag, "standalone", request.payload, maxSequencingTime = None)
          .fold(e => SendResponse(Some(e.cause.toProtoUnvalidated)), _ => SendResponse(None))
    }

  private def sendToMempoolGeneric(
      tag: String,
      messageId: String,
      payload: ByteString,
      maxSequencingTime: Option[CantonTimestamp],
      sender: Option[Member] = None,
  )(implicit traceContext: TraceContext): EitherT[Future, SequencerDeliverError, Unit] = {
    val orderingRequestTraceContext =
      adaptOrderingRequestTraceContextForBatchValidation(logger, messageId)
    val tracedOrderingRequest =
      Traced(
        OrderingRequest(
          tag,
          messageId,
          payload,
          orderingStartInstant = Some(Instant.now),
        )
      )(orderingRequestTraceContext)
    val replyPromise = Promise[SequencerNode.Message]()
    val replyRef = new ModuleRef[SequencerNode.Message] {
      override def asyncSend(msg: SequencerNode.Message)(implicit
          traceContext: TraceContext,
          metricsContext: MetricsContext,
      ): Unit =
        replyPromise.success(msg)
    }
    mempoolRef.asyncSend(
      Mempool.OrderRequest(
        tracedOrderingRequest,
        Some(replyRef),
        sender,
        maxSequencingTime,
      )
    )
    EitherT(replyPromise.future.map {
      case SequencerNode.RequestAccepted => Either.unit
      case SequencerNode.RequestRejected(reason) =>
        Left(BftBlockOrderer.mapMempoolRejection(reason))
      case _ => Left(SequencerErrors.Internal("wrong response"))
    })
  }

  private def checkConfigSecurity()(implicit traceContext: TraceContext): Unit = {
    val isAuthenticationEnabled = config.initialNetwork.exists(_.endpointAuthentication.enabled)
    if (
      !(isAuthenticationEnabled || config.initialNetwork
        .map(_.peerEndpoints)
        .forall(_.forall(_.tlsConfig.forall(_.enabled))))
    )
      logger.warn(
        "Insecure setup: at least one of P2P endpoint authentication or mTLS must be set up for P2P endpoints to be verifiably associated to sequencer nodes"
      )

    if (config.initialNetwork.forall(_.serverEndpoint.tls.isEmpty))
      logger.info(
        "TLS is not enabled for the P2P server endpoint; make sure that at least TLS termination is correctly set up " +
          "to ensure channel confidentiality and integrity"
      )
  }

  private def awaitFuture[T](f: PekkoFutureUnlessShutdown[T], description: String)(implicit
      traceContext: TraceContext
  ): T = {
    logger.info(description)
    config.initTimeout
      .await(s"${getClass.getSimpleName} $description")(
        f.futureUnlessShutdown()
          // Recovered in the BftSequencerFactory.createBlockOrderer
          .failOnShutdownToAbortException(description)
      )(ErrorLoggingContext.fromTracedLogger(logger))
  }
}

object BftBlockOrderer {

  private final case class StandaloneRequestInspector(
      broadcastRequestProbability: Option[Probability],
      possibleOrderingTopologyChangeInRequestProbability: Option[Probability],
      requestInspectionDelay: Option[FiniteDurationDistribution],
  ) extends RequestInspector {

    override def mayChangeOrderingTopology(
        request: OrderingRequest,
        blockMetadata: BlockMetadata,
        requestNumber: Int,
        maxBytesToDecompress: MaxBytesToDecompress,
        synchronizerLimits: SynchronizerLimits,
        logger: TracedLogger,
        traceContext: TraceContext,
        hashOps: HashOps,
        stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean,
    )(implicit synchronizerProtocolVersion: ProtocolVersion): Boolean =
      broadcastRequestProbability.fold(false) { brp =>
        if (brp.flipCoin(new Random(ThreadLocalRandom.current()))) {
          requestInspectionDelay.foreach { delayDistribution =>
            val delay = delayDistribution.generateRandomDuration(ThreadLocalRandom.current())
            Threading.sleep(delay.toMillis, (delay.toNanos % 1_000_000L).toInt)
          }
          possibleOrderingTopologyChangeInRequestProbability.fold(false)(
            _.flipCoin(new Random(ThreadLocalRandom.current()))
          )
        } else false
      }
  }

  /** Map mempool rejections to sequencer deliver errors.
    *
    * `QueueFull` and `Blacklisted` stay on `SEQUENCER_OVERLOADED` so the sequencer client keeps
    * amplifying / retrying. Permanent request properties (`InvalidTag`, `MaxRequestSizeExceeded`)
    * use `SEQUENCER_SUBMISSION_REQUEST_REFUSED` so clients abort instead of walking the
    * amplification set and penalising healthy connections. `P2PNotReady` stays unavailable.
    */
  @VisibleForTesting
  private[sequencing] def mapMempoolRejection(
      reason: SequencerNode.RequestRejected.Reason
  ): SequencerDeliverError =
    reason match {
      case _: SequencerNode.RequestRejected.P2PNotReady =>
        SequencerErrors.Unavailable(reason.rejectionMessage)
      case SequencerNode.RequestRejected.QueueFull(_) | SequencerNode.RequestRejected.Blacklisted =>
        SequencerErrors.Overloaded(reason.rejectionMessage)
      case SequencerNode.RequestRejected.InvalidTag(_) |
          SequencerNode.RequestRejected.MaxRequestSizeExceeded(_, _) =>
        SequencerErrors.SubmissionRequestRefused(reason.rejectionMessage)
    }

  @VisibleForTesting
  private[sequencing] def getServerToClientAuthenticationEndpoint(
      config: BftBlockOrdererConfig
  ): Option[P2PEndpoint] =
    config.initialNetwork.map { initialNetwork =>
      P2PEndpoint.fromEndpointConfig(
        initialNetwork.serverEndpoint.serverToClientAuthenticationEndpointConfig
      )
    }

  private[bftordering] def adaptOrderingRequestTraceContextForBatchValidation(
      logger: TracedLogger,
      messageId: String,
  )(implicit traceContext: TraceContext): TraceContext = {
    // TODO(#34554): we hash the `state` in the trace context as part of the batch hash but we don't serialize it,
    //  so we need to drop it before that.
    lazy val fallbackTraceContext = {
      val newTraceContext = TraceContext.createNew(messageId)
      logger.info(
        s"Trace context missing or broken, (or cannot drop its state), " +
          s"creating a new one ($newTraceContext) instead for inclusion in ordering request $messageId"
      )
      newTraceContext
    }
    val traceContextWithoutStateO =
      traceContext.asW3CTraceContext
        .map(_.copy(state = None).toTraceContext)
    val traceContextWithoutStateSerializedO =
      traceContextWithoutStateO
        .flatMap(OrderingRequest.traceContextToProtoString)
        .flatMap(tcStr => Option.when(tcStr.nonEmpty)(tcStr))
    val orderingRequestTraceContext =
      traceContextWithoutStateSerializedO.fold(fallbackTraceContext)(_ =>
        traceContextWithoutStateO.getOrElse(fallbackTraceContext)
      )
    orderingRequestTraceContext
  }
}
