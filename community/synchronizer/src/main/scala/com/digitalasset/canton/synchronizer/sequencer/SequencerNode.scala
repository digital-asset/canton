// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer

import cats.Eval
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.canton.admin.sequencer.v30.SequencerStatusServiceGrpc
import com.digitalasset.canton.auth.CantonAdminTokenDispenser
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config.AdminTokenConfig
import com.digitalasset.canton.connection.GrpcApiInfoService
import com.digitalasset.canton.connection.v30.ApiInfoServiceGrpc
import com.digitalasset.canton.crypto.{
  Crypto,
  CryptoHandshakeValidator,
  SynchronizerCrypto,
  SynchronizerCryptoClient,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.environment.*
import com.digitalasset.canton.health.*
import com.digitalasset.canton.health.admin.data.{WaitingForExternalInput, WaitingForInitialization}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  FutureUnlessShutdown,
  HasCloseContext,
  LifeCycle,
  PromiseUnlessShutdown,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.ratelimiting.{
  ActiveRequestCounterInterceptor,
  IpAwareRateLimitInterceptor,
}
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, CantonMutableHandlerRegistry}
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.protocol.SynchronizerParametersLookup.SequencerSynchronizerParameters
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParameters,
  DynamicSynchronizerParametersLookup,
  StaticSynchronizerParameters,
  SynchronizerParametersLookup,
}
import com.digitalasset.canton.resource.Storage
import com.digitalasset.canton.sequencer.admin.v30.SequencerInitializationServiceGrpc
import com.digitalasset.canton.sequencing.client.{
  BftTopologyForInitDownloader,
  RequestSigner,
  SendTracker,
  SequencedEventValidatorFactory,
  SequencerClient,
  SequencerClientImplPekko,
}
import com.digitalasset.canton.sequencing.protocol.DecompressionPolicy
import com.digitalasset.canton.store.SequencedEventStore.SearchCriterion
import com.digitalasset.canton.store.{
  IndexedPhysicalSynchronizer,
  IndexedStringStore,
  SendTrackerStore,
  SequencedEventStore,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.admin.data.{
  SequencerHealthStatus,
  SequencerNodeStatus,
}
import com.digitalasset.canton.synchronizer.sequencer.admin.grpc.{
  InitializeSequencerRequest,
  InitializeSequencerResponse,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.sequencing.BftSequencerFactory
import com.digitalasset.canton.synchronizer.sequencer.config.{
  LsuSequencingBoundsOverride,
  SequencerNodeConfig,
  SequencerNodeParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.store.{
  SequencerSynchronizerConfiguration,
  SequencerSynchronizerConfigurationStore,
}
import com.digitalasset.canton.synchronizer.sequencer.time.LsuSequencingBounds
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.SequencerAuthenticationServerInterceptor
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationServiceFactory,
  MemberAuthenticationStore,
}
import com.digitalasset.canton.synchronizer.sequencing.service.channel.GrpcSequencerChannelService
import com.digitalasset.canton.synchronizer.sequencing.service.{
  GrpcSequencerAuthenticationService,
  GrpcSequencerInitializationService,
  GrpcSequencerService,
  GrpcSequencerStatusService,
}
import com.digitalasset.canton.synchronizer.server.DynamicGrpcServer
import com.digitalasset.canton.time.*
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreInitializationStatus.Initialized
import com.digitalasset.canton.topology.admin.grpc.{PsidLookup, TopologyStoreInitializationStatus}
import com.digitalasset.canton.topology.client.SynchronizerTopologyClient
import com.digitalasset.canton.topology.processing.{
  ApproximateTime,
  EffectiveTime,
  InitialTopologySnapshotValidator,
  SequencedTime,
  TopologyTransactionProcessor,
}
import com.digitalasset.canton.topology.store.StoredTopologyTransaction.GenericStoredTopologyTransaction
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.store.{
  StoreBasedTopologyStateForInitializationService,
  TopologyStore,
}
import com.digitalasset.canton.topology.transaction.{
  MediatorSynchronizerState,
  SequencerSynchronizerState,
  SynchronizerTrustCertificate,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.{
  EitherTUtil,
  ErrorUtil,
  MaxBytesToDecompress,
  MonadUtil,
  SingleUseCell,
}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import com.google.common.annotations.VisibleForTesting
import io.grpc.ServerServiceDefinition
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext
import scala.util.chaining.*

object SequencerNodeBootstrap {

  val LoggerFactoryKeyName: String = "sequencer"

  private[sequencer] def validateLsuSuccessorInitialization(
      isLsuSuccessorInit: Boolean,
      ignoreLsuPsidCheck: Boolean,
      boundsOverrideO: Option[LsuSequencingBoundsOverride],
      psid: PhysicalSynchronizerId,
      synchronizerTopologyStore: TopologyStore[SynchronizerStore],
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    (isLsuSuccessorInit, ignoreLsuPsidCheck, boundsOverrideO) match {
      case (true, true, None) =>
        EitherT.leftT[FutureUnlessShutdown, Unit](
          "Ignoring the LSU PSID check requires an LSU sequencing bounds override"
        )
      case (true, true, Some(boundsOverride)) =>
        // LSU roll forward DR successor init: allow bypassing
        //  the LSU announcement topology snapshot check.
        LsuSequencingBounds
          .create(boundsOverride, synchronizerTopologyStore)
          .map(_ => ())
      case (true, _, boundsOverrideO) =>
        // All other LSU successor init cases require an announcement and
        //  sequencing bounds derived for the initialized successor.
        for {
          _ <- synchronizerTopologyStore
            .requireLsuAnnouncement(psid)
            .leftSemiflatMap(err => FutureUnlessShutdown.failed(err.asGrpcError))
          // Check the store's explicit predecessor-announcement lookup rather than inferring
          //  announcement presence from the optional result of bounds derivation.
          _ <- EitherT.fromOptionF(
            synchronizerTopologyStore.findUpgradeTimeFromPredecessor(),
            s"The topology snapshot does not contain an LSU announcement for successor $psid",
          )
          _ <- boundsOverrideO match {
            case Some(_) =>
              // This path requires an LSU announcement, so a configured override always
              //  conflicts. Reject it before persisting initialization.
              EitherT.leftT[FutureUnlessShutdown, Unit](
                "LsuSequencingBoundsOverride cannot be set if an LSU announcement exists in the topology store"
              )
            case None =>
              // The topology-derived bounds have already been validated above.
              EitherT.rightT[FutureUnlessShutdown, String](())
          }
        } yield ()
      case _ =>
        // Non-LSU: skip the LSU announcement check.
        EitherT.rightT[FutureUnlessShutdown, String](())
    }
}

class SequencerNodeBootstrap(
    arguments: CantonNodeBootstrapCommonArguments[
      SequencerNodeConfig,
      SequencerNodeParameters,
      SequencerMetrics,
    ]
)(implicit
    executionContext: ExecutionContextIdlenessExecutorService,
    executionSequencerFactory: ExecutionSequencerFactory,
    scheduler: ScheduledExecutorService,
    actorSystem: ActorSystem,
) extends CantonNodeBootstrapImpl[
      SequencerNode,
      SequencerNodeConfig,
      SequencerNodeParameters,
      SequencerMetrics,
    ](arguments) {

  override def metrics: BaseMetrics = arguments.metrics
  override protected def member(uid: UniqueIdentifier): Member = SequencerId(uid)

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
  ): BootstrapStageOrLeaf[SequencerNode] =
    new WaitForSequencerToSynchronizerInit(
      storage,
      indexedStringStore,
      crypto,
      adminServerRegistry,
      adminTokenDispenser,
      SequencerId(nodeId),
      manager,
      healthReporter,
      healthService,
    )

  override protected val adminTokenConfig: AdminTokenConfig =
    config.adminApi.adminTokenConfig

  private val synchronizerTopologyManager = new SingleUseCell[SynchronizerTopologyManager]()
  private val topologyClient = new SingleUseCell[SynchronizerTopologyClient]()
  private val synchronizerTimeTracker = new SingleUseCell[SynchronizerTimeTracker]()

  override protected def sequencedTopologyStores
      : Seq[TopologyStoreInitializationStatus[SynchronizerStore, TopologyStore]] =
    synchronizerTopologyManager.get.map(mgr => Initialized(mgr.store)).toList

  override protected def sequencedTopologyManagers
      : Seq[TopologyStoreInitializationStatus[SynchronizerStore, TopologyManager.Aux]] =
    synchronizerTopologyManager.get
      .map(Initialized[SynchronizerStore, TopologyManager.Aux](_))
      .toList

  override protected def lookupTopologyClient(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyClient] = topologyClient.get.filter(_.psid === psid)

  override protected def lookupSynchronizerTimeTracker(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTimeTracker] =
    // The synchronizer time tracker doesn't carry a psid, therefore we substitute the psid check
    // by looking up the topology client. If we find one, we know the psid is correct and
    // we can return the time tracker.
    lookupTopologyClient(psid).flatMap(_ => synchronizerTimeTracker.get)

  override protected lazy val lookupActivePsid: PsidLookup =
    synchronizerId =>
      synchronizerTopologyManager.get
        .map(_.psid)
        .filter(_.logical === synchronizerId)

  private class WaitForSequencerToSynchronizerInit(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: Crypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      sequencerId: SequencerId,
      manager: AuthorizedTopologyManager,
      healthReporter: GrpcHealthReporter,
      healthService: DependenciesHealthService,
  ) extends BootstrapStageWithStorage[SequencerNode, StartupNode, StageResult](
        description = "wait-for-sequencer-to-synchronizer-init",
        bootstrapStageCallback,
        storage,
        false, // has no auto-init
      )
      with GrpcSequencerInitializationService.Callback {

    override def getAdminToken: Option[String] = Some(adminTokenDispenser.getCurrentToken.secret)

    // add initialization service
    private val (initializationServiceDef, _) = adminServerRegistry.addService(
      SequencerInitializationServiceGrpc.bindService(
        new GrpcSequencerInitializationService(this, loggerFactory)(
          executionContext,
          Materializer.matFromSystem(actorSystem),
        ),
        executionContext,
      )
    )
    adminServerRegistry.addServiceU(
      ApiInfoServiceGrpc.bindService(
        new GrpcApiInfoService(CantonGrpcUtil.ApiName.AdminApi),
        executionContext,
      )
    )

    // Holds the gRPC server started when the node is started, even when non initialized
    // If non initialized the server will expose the gRPC health service only
    private val nonInitializedSequencerNodeServer =
      new AtomicReference[Option[DynamicGrpcServer]](None)
    addCloseable(new AutoCloseable() {
      override def close(): Unit =
        nonInitializedSequencerNodeServer.getAndSet(None).foreach(_.publicServer.close())
    })
    addCloseable(sequencerPublicApiHealthService)
    addCloseable(sequencerHealth)
    addCloseable(asyncWriterHealth)

    private def createSequencerFactory(
        protocolVersion: ProtocolVersion
    )(implicit traceContext: TraceContext) = {
      logger.debug(s"Creating sequencer factory with ${config.sequencer}")
      val factory = SequencerMetaFactory.createFactory(
        protocolVersion,
        Some(config.health),
        arguments.metrics,
        arguments.executorServiceMetrics,
        storage,
        sequencerId,
        arguments.parameterConfig,
        config.publicApi,
        loggerFactory,
      )(config.sequencer)
      addCloseable(factory)
      factory
    }

    /** if node is not initialized, create a dynamic synchronizer server such that we can serve a
      * health end-point until we are initialised
      */
    private def initSequencerNodeServer(): Unit =
      if (nonInitializedSequencerNodeServer.get().isEmpty) {
        // Check if the node operator explicitly set an override.
        // If no override exists, fall back to the default.
        val safeMaxRequestSize = config.publicApi.overrideMaxRequestSize
          .map(MaxRequestSize.apply)
          .getOrElse(DynamicSynchronizerParameters.defaultMaxRequestSize)

        // the sequential initialisation queue ensures that this is thread safe
        nonInitializedSequencerNodeServer
          .set(
            Some(
              makeDynamicGrpcServer(
                safeMaxRequestSize,
                healthReporter,
              )
            )
          )
          .discard
      }

    private val synchronizerConfigurationStore =
      SequencerSynchronizerConfigurationStore(storage, timeouts, loggerFactory)

    override protected def stageCompleted(implicit
        traceContext: TraceContext
    ): FutureUnlessShutdown[Option[StageResult]] =
      synchronizerConfigurationStore.fetchConfiguration.toOption.flatMapF {
        case Some(existing) =>
          val pv = existing.synchronizerParameters.protocolVersion

          for {
            _ <-
              if (pv.isSupported)
                FutureUnlessShutdown.unit
              else
                FutureUnlessShutdown.failed(
                  new IllegalStateException(
                    s"Sequencer ${ReleaseVersion.current} does not support protocol version $pv"
                  )
                )
            topologyStore <- createSynchronizerTopologyStore(existing.synchronizerId)
          } yield Some(
            StageResult(
              existing.synchronizerId.logical,
              existing.synchronizerParameters,
              createSequencerFactory(pv),
              topologyStore,
              topologyAndSequencerSnapshot = None,
              ignoreLsuPsidCheck = false,
              isLsuSuccessorInit = false,
            )
          )

        case None =>
          // create sequencer server such that we can expose a health endpoint until initialized
          initSequencerNodeServer()
          FutureUnlessShutdown.pure(None)
      }.value

    private def finalizeInitialization(
        synchronizerId: PhysicalSynchronizerId,
        staticSynchronizerParameters: StaticSynchronizerParameters,
    ): EitherT[FutureUnlessShutdown, String, Unit] = {
      logger.info(s"Finalizing initialization for synchronizer $synchronizerId")
      synchronizerConfigurationStore
        .saveConfiguration(
          SequencerSynchronizerConfiguration(
            synchronizerId,
            staticSynchronizerParameters,
          )
        )
        .leftMap(e => s"Unable to save parameters: ${e.toString}")
    }

    private def createSynchronizerTopologyStore(
        synchronizerId: PhysicalSynchronizerId
    ): FutureUnlessShutdown[TopologyStore[SynchronizerStore]] =
      TopologyStore
        .create(
          SynchronizerStore(synchronizerId),
          storage,
          indexedStringStore,
          predecessor = None,
          synchronizerId.protocolVersion,
          timeouts,
          parameters.batchingConfig,
          loggerFactory,
        )
        .map { store =>
          addCloseable(store)
          store
        }

    override protected def buildNextStage(
        result: StageResult
    ): EitherT[FutureUnlessShutdown, String, StartupNode] = {
      adminServerRegistry.removeServiceU(initializationServiceDef)
      EitherT.rightT(
        new StartupNode(
          storage,
          indexedStringStore,
          SynchronizerCrypto(crypto, result.staticSynchronizerParameters),
          adminServerRegistry,
          adminTokenDispenser,
          sequencerId,
          result.sequencerFactory,
          result.synchronizerId,
          result.staticSynchronizerParameters,
          manager,
          result.synchronizerTopologyStore,
          nonInitializedSequencerNodeServer.getAndSet(None),
          result.topologyAndSequencerSnapshot,
          ignoreLsuPsidCheck = result.ignoreLsuPsidCheck,
          isLsuSuccessorInit = result.isLsuSuccessorInit,
          () =>
            finalizeInitialization(
              result.synchronizerTopologyStore.storeId.psid,
              result.staticSynchronizerParameters,
            ),
          healthReporter,
          healthService,
        )
      )
    }

    override def waitingFor: Option[WaitingForExternalInput] =
      Some(WaitingForInitialization)

    override protected def autoCompleteStage()
        : EitherT[FutureUnlessShutdown, String, Option[StageResult]] =
      EitherT.rightT(None) // this stage doesn't have auto-init

    override def initialize(request: InitializeSequencerRequest)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, InitializeSequencerResponse] =
      if (isInitialized) {
        logger.info(
          "Received a request to initialize an already initialized sequencer. Skipping initialization!"
        )
        EitherT.pure(
          InitializeSequencerResponse(replicated = config.replication.exists(_.isEnabled))
        )
      } else {
        completeWithExternalUS {
          logger.info(
            s"Assigning sequencer to synchronizer ${if (request.sequencerSnapshot.isEmpty) "from beginning"
              else "with existing snapshot"}"
          )
          val sequencerFactory =
            createSequencerFactory(request.synchronizerParameters.protocolVersion)
          for {
            topologyStore <- EitherT.right(
              createSynchronizerTopologyStore(
                PhysicalSynchronizerId(request.synchronizerId, request.synchronizerParameters)
              )
            )
            _ <- CryptoHandshakeValidator
              .validate(request.synchronizerParameters, cryptoConfig)
              .toEitherT[FutureUnlessShutdown]
          } yield StageResult(
            request.synchronizerId,
            request.synchronizerParameters,
            sequencerFactory,
            topologyStore,
            Some(request.topologySnapshot -> request.sequencerSnapshot),
            ignoreLsuPsidCheck = request.ignoreLsuPsidCheck,
            isLsuSuccessorInit = request.isLsuSuccessorInit,
          )
        }.map { _ =>
          InitializeSequencerResponse(replicated = config.replication.exists(_.isEnabled))
        }
      }
  }

  /** Validates and applies the initialization snapshot, then starts the sequencer runtime.
    *
    * Initialization is finalized only after snapshot validation and runtime setup succeed.
    *
    * @param ignoreLsuPsidCheck
    *   whether to skip LSU PSID consistency validation for disaster recovery initialization.
    * @param isLsuSuccessorInit
    *   whether the sequencer is being initialized as an LSU successor.
    */
  private class StartupNode(
      storage: Storage,
      indexedStringStore: IndexedStringStore,
      crypto: SynchronizerCrypto,
      adminServerRegistry: CantonMutableHandlerRegistry,
      adminTokenDispenser: CantonAdminTokenDispenser,
      sequencerId: SequencerId,
      sequencerFactory: SequencerFactory,
      synchronizerId: SynchronizerId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      authorizedTopologyManager: AuthorizedTopologyManager,
      synchronizerTopologyStore: TopologyStore[SynchronizerStore],
      preinitializedServer: Option[DynamicGrpcServer],
      topologyAndSequencerSnapshot: Option[
        (Source[GenericStoredTopologyTransaction, NotUsed], Option[SequencerSnapshot])
      ],
      ignoreLsuPsidCheck: Boolean,
      isLsuSuccessorInit: Boolean,
      finalizeInitialization: () => EitherT[FutureUnlessShutdown, String, Unit],
      healthReporter: GrpcHealthReporter,
      healthService: DependenciesHealthService,
  ) extends BootstrapStage[SequencerNode, RunningNode[SequencerNode]](
        description = "Startup sequencer node",
        bootstrapStageCallback,
      )
      with HasCloseContext {
    override def getAdminToken: Option[String] = Some(adminTokenDispenser.getCurrentToken.secret)
    // save one argument and grab the synchronizerId from the store ...
    private val psid = PhysicalSynchronizerId(synchronizerId, staticSynchronizerParameters)
    private val synchronizerLoggerFactory =
      loggerFactory.append("psid", psid.toString)

    preinitializedServer.foreach(x => addCloseable(x.publicServer))

    override protected def attempt()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Option[RunningNode[SequencerNode]]] = {

      synchronizeWithClosing("starting up runtime") {
        for {
          physicalSynchronizerIdx <- EitherT.right[String](
            IndexedPhysicalSynchronizer.indexed(indexedStringStore)(psid)
          )

          membersToRegister <- {
            topologyAndSequencerSnapshot match {
              case None =>
                EitherT.rightT[FutureUnlessShutdown, String](Set.empty[Member])
              case Some((initialTopologyTransactions, sequencerSnapshot)) =>
                val topologySnapshotValidator = new InitialTopologySnapshotValidator(
                  crypto.pureCrypto,
                  synchronizerTopologyStore,
                  parameters.batchingConfig,
                  config.topology,
                  Some(crypto.staticSynchronizerParameters),
                  timeouts,
                  futureSupervisor = futureSupervisor,
                  loggerFactory,
                )
                for {
                  _ <- topologySnapshotValidator.validateAndApplyInitialTopologySnapshot(
                    initialTopologyTransactions.map { stored =>
                      stored.mapping.restrictedToSynchronizer.foreach(synchronizerIdFromMapping =>
                        if (synchronizerIdFromMapping =!= synchronizerId) {
                          throw TopologyManagerError.InvalidSynchronizer
                            .Failure(synchronizerIdFromMapping)
                            .asGrpcError
                        }
                      )
                      stored
                    }
                  )

                  _ <- SequencerNodeBootstrap.validateLsuSuccessorInitialization(
                    isLsuSuccessorInit = isLsuSuccessorInit,
                    ignoreLsuPsidCheck = ignoreLsuPsidCheck,
                    config.parameters.lsuRepair.lsuSequencingBoundsOverride,
                    psid,
                    synchronizerTopologyStore,
                  )
                  _ <- MonadUtil.when(config.topology.checkInitialTopologySnapshotConsistency)(
                    synchronizerTopologyStore
                      .checkConsistency(
                        staticSynchronizerParameters,
                        ignoreLsuPsidCheck = ignoreLsuPsidCheck,
                      )
                      .leftSemiflatMap(err => FutureUnlessShutdown.failed(err.asGrpcError))
                  )
                  topologyStoreMaxTimestamps <- EitherT
                    .right(
                      synchronizerTopologyStore
                        .maxTimestamp(
                          SequencedTime(CantonTimestamp.MaxValue),
                          includeRejected = true,
                        )
                    )
                    .map(_.map { case (sequenced, effective) =>
                      (sequenced.value, effective.value)
                    }.unzip)
                  (latestSequencerEventTimestamp, initialTopologyEffectiveTimestamp) =
                    topologyStoreMaxTimestamps
                  latestPendingTopologyTransactionTimestamp = sequencerSnapshot.flatMap {
                    snapshot =>
                      val epsilon = crypto.staticSynchronizerParameters.topologyChangeDelay
                      latestSequencerEventTimestamp.flatMap(latestSequencerEventTimestampValue =>
                        // a timestamp beyond the range lies after every snapshot timestamp
                        Option.when(
                          latestSequencerEventTimestampValue
                            .safeAdd(epsilon)
                            .forall(_ > snapshot.lastTs)
                        )(
                          latestSequencerEventTimestampValue
                        )
                      )
                  }
                  _ <- sequencerSnapshot
                    .map { snapshot =>
                      logger.debug("Uploading sequencer snapshot to sequencer driver")
                      val initialState = SequencerInitialState(
                        psid,
                        snapshot,
                        latestSequencerEventTimestamp = latestSequencerEventTimestamp,
                        initialTopologyEffectiveTimestamp = initialTopologyEffectiveTimestamp,
                        latestPendingTopologyTransactionTimestamp =
                          latestPendingTopologyTransactionTimestamp,
                      )
                      logger.debug(
                        s"last sequencer event timestamp = ${initialState.latestSequencerEventTimestamp}, initial topology effective timestamp = ${initialState.initialTopologyEffectiveTimestamp}"
                      )
                      // TODO(#14070) make initialize idempotent to support crash recovery during init
                      sequencerFactory
                        .initialize(initialState, sequencerId)
                    }
                    .getOrElse {
                      logger.debug("No sequencer snapshot provided for initialization")
                      EitherT.rightT[FutureUnlessShutdown, String](())
                    }
                  _ <- finalizeInitialization()

                  // This sequencer node was started for the first time and initialized with a topology state.
                  // Therefore, we fetch all members who have a registered role on the synchronizer and pass them
                  // to the underlying sequencer driver to register them as known members.
                  transactions <- EitherT.right[String](
                    synchronizerTopologyStore
                      .findPositiveTransactions(
                        CantonTimestamp.MaxValue,
                        asOfInclusive = false,
                        isProposal = false,
                        types = Seq(
                          SynchronizerTrustCertificate.code,
                          SequencerSynchronizerState.code,
                          MediatorSynchronizerState.code,
                        ),
                        filterUid = None,
                        filterNamespace = None,
                      )
                  )
                } yield {
                  val participants = transactions
                    .collectOfMapping[SynchronizerTrustCertificate]
                    .collectLatestByUniqueKey
                    .toTopologyState
                    .map(_.participantId)
                    .toSet
                  val sequencers = transactions
                    .collectOfMapping[SequencerSynchronizerState]
                    .collectLatestByUniqueKey
                    .toTopologyState
                    .flatMap(sds => sds.active.forgetNE ++ sds.observers)
                    .toSet
                  val mediators = transactions
                    .collectOfMapping[MediatorSynchronizerState]
                    .collectLatestByUniqueKey
                    .toTopologyState
                    .flatMap(mds => mds.active.forgetNE ++ mds.observers)
                    .toSet
                  participants ++ sequencers ++ mediators
                }
            }
          }

          lsuSequencingBounds <-
            arguments.config.parameters.lsuRepair.lsuSequencingBoundsOverride match {
              case Some(lsuSequencingBoundsOverride) =>
                logger.info(
                  s"Using config override for lsu sequencing bounds: $lsuSequencingBoundsOverride"
                )
                LsuSequencingBounds
                  .create(lsuSequencingBoundsOverride, synchronizerTopologyStore)
                  .map(Option(_))

              case None =>
                EitherT
                  .right[String](LsuSequencingBounds.create(synchronizerTopologyStore))
                  .map(
                    _.tap(lsuSequencingBounds =>
                      logger.info(s"Computed lsu sequencing bounds: $lsuSequencingBounds")
                    )
                  )
            }

          sequencerSnapshotTimestamp = topologyAndSequencerSnapshot
            .flatMap(_._2)
            .map(sequencerSnapshot => SequencedTime(sequencerSnapshot.lastTs))
          processorAndClient <- EitherT
            .right(
              TopologyTransactionProcessor
                .createProcessorAndClientForSynchronizer(
                  synchronizerTopologyStore,
                  upgradeTimeFromPredecessor = lsuSequencingBounds.map(_.upgradeTime),
                  sequencerSnapshotTimestamp = sequencerSnapshotTimestamp,
                  crypto.pureCrypto,
                  parameters,
                  arguments.config.topology,
                  clock,
                  crypto.staticSynchronizerParameters,
                  arguments.metrics.topologyCache,
                  futureSupervisor,
                  synchronizerLoggerFactory,
                )
            )
          (topologyProcessor, topologyClient) = processorAndClient
          _ = addCloseable(topologyProcessor)
          _ = addCloseable(topologyClient)
          _ = ips.add(topologyClient)

          sequencedEventStore = SequencedEventStore(
            storage,
            physicalSynchronizerIdx,
            timeouts,
            loggerFactory,
          )

          // TODO(#29474)
          _ <- sequencerFactory match {
            case _: BftSequencerFactory =>
              EitherT.right[String](
                sequencedEventStore
                  .find(SearchCriterion.Latest)
                  // If events cannot be found, an error is returned. Translate it into an `Option`.
                  .map(Some(_))
                  .getOrElse(None)
                  .map(latestSequencedEventO =>
                    latestSequencedEventO.foreach(latestSequencedEvent =>
                      topologyClient.updateHead(
                        SequencedTime(latestSequencedEvent.timestamp),
                        EffectiveTime(latestSequencedEvent.timestamp),
                        ApproximateTime(latestSequencedEvent.timestamp),
                      )
                    )
                  )
              )
            case _ =>
              EitherT.pure(())
          }

          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            SequencerNodeBootstrap.this.topologyClient.putIfAbsent(topologyClient).isEmpty,
            "Unexpected state during initialization: topology client shouldn't have been set before",
          )
          memberAuthServiceFactory = MemberAuthenticationServiceFactory(
            psid,
            clock,
            config.publicApi.nonceExpirationInterval.asJava,
            config.publicApi.maxTokenExpirationInterval.asJava,
            useExponentialRandomTokenExpiration =
              config.publicApi.useExponentialRandomTokenExpiration,
            parameters.processingTimeouts,
            parameters.batchingConfig,
            synchronizerLoggerFactory,
            topologyProcessor,
            authConfig = config.publicApi.auth,
          )

          // Session signing keys are used only if they are configured in Canton's configuration file.
          syncCryptoWithOptionalSessionKeys = SynchronizerCryptoClient
            .createWithOptionalSessionKeys(
              sequencerId,
              psid,
              topologyClient,
              staticSynchronizerParameters,
              crypto,
              cryptoConfig,
              arguments.metrics.cryptoMetrics,
              parameters.cachingConfigs.publicKeyConversionCache,
              parameters.processingTimeouts,
              futureSupervisor,
              loggerFactory,
            )
          runtimeReadyPromise = PromiseUnlessShutdown.supervised[Unit](
            "sequencer-runtime-ready",
            futureSupervisor,
          )

          // sequencer authentication uses a different set of signing keys and thus should not use session keys
          syncCryptoForAuthentication = SynchronizerCryptoClient.create(
            sequencerId,
            psid.logical,
            topologyClient,
            staticSynchronizerParameters,
            crypto,
            parameters.cachingConfigs.publicKeyConversionCache,
            parameters.processingTimeouts,
            futureSupervisor,
            loggerFactory,
          )
          _ = addCloseable(syncCryptoForAuthentication)

          authenticationConfig = SequencerAuthenticationConfig(
            config.publicApi.nonceExpirationInterval,
            config.publicApi.maxTokenExpirationInterval,
          )

          synchronizerParamsLookup = SynchronizerParametersLookup
            .forSequencerSynchronizerParameters(
              config.publicApi.overrideMaxRequestSize,
              topologyClient,
              loggerFactory,
            )

          topologyStateForInitializationService =
            new StoreBasedTopologyStateForInitializationService(
              synchronizerTopologyStore,
              sequencingTimeLowerBoundExclusive =
                lsuSequencingBounds.map(_.lowerBoundSequencingTimeExclusive),
              synchronizerLoggerFactory,
            )

          memberAuthenticationStore = new MemberAuthenticationStore(
            parameters.maxAuthTokensPerMember,
            loggerFactory,
          )

          sequencerChannelServiceO = for {
            channelsConfig <- parameters.sequencerChannelSupport
            sequencerChannelService <-
              Option.when(psid.protocolVersion >= ProtocolVersion.v38)(
                GrpcSequencerChannelService(
                  authenticationConfig.check,
                  memberAuthenticationStore,
                  clock,
                  staticSynchronizerParameters.protocolVersion,
                  parameters.processingTimeouts,
                  channelsConfig,
                  arguments.metrics.sequencerChannels,
                  loggerFactory,
                )
              )
          } yield sequencerChannelService

          sequencerServiceCell = new SingleUseCell[GrpcSequencerService]

          authenticationServices = {
            val authenticationService = memberAuthServiceFactory.createAndSubscribe(
              syncCryptoForAuthentication,
              memberAuthenticationStore,
              // closing the subscription when the token expires will force the client to try to reconnect
              // immediately and notice it is unauthenticated, which will cause it to also start re-authenticating
              // it's important to disconnect the member AFTER we expired the token, as otherwise, the member
              // can still re-subscribe with the token just before we removed it
              Traced.lift { case (member, tc) =>
                sequencerServiceCell
                  .getOrElse(throw new IllegalStateException("sequencer service not initialized"))
                  .disconnectMember(member)(tc)
                sequencerChannelServiceO.foreach(_.disconnectMember(member)(tc))
              },
              runtimeReadyPromise.futureUS.map(_ =>
                ()
              ), // on shutdown, MemberAuthenticationStore will be closed via closeContext
            )

            val sequencerAuthenticationService =
              new GrpcSequencerAuthenticationService(
                authenticationService,
                staticSynchronizerParameters.protocolVersion,
                disableReleaseVersionHandshakeCheck =
                  parameters.disableReleaseVersionHandshakeCheck,
                minimumClientBinaryVersion = parameters.minimumClientBinaryVersion,
                sequencerLimits = config.sequencerLimits,
                loggerFactory,
              )

            val sequencerAuthInterceptor =
              new SequencerAuthenticationServerInterceptor(authenticationService, loggerFactory)

            AuthenticationServices(
              syncCryptoForAuthentication,
              authenticationService,
              sequencerAuthenticationService,
              sequencerAuthInterceptor,
            )
          }

          sequencer <- EitherT
            .right[String](
              sequencerFactory.create(
                sequencerId,
                clock,
                syncCryptoWithOptionalSessionKeys,
                futureSupervisor,
                config.trafficConfig,
                lsuSequencingBounds,
                parameters.drSequencingTimeUpperBound,
                runtimeReadyPromise.futureUS,
                topologyAndSequencerSnapshot.flatMap { case (_, sequencerSnapshot) =>
                  sequencerSnapshot
                },
                Some(authenticationServices),
              )
            )

          sequencerService = GrpcSequencerService(
            sequencer,
            arguments.metrics,
            authenticationConfig.check,
            clock,
            (member, tc) =>
              authenticationServices.memberAuthenticationService.isMemberCurrentlyActive(member)(
                tc
              ),
            topologyClient,
            config.publicApi.overrideMaxRequestSize,
            parameters,
            logEventDetails = parameters.loggingConfig.eventDetails,
            staticSynchronizerParameters.protocolVersion,
            topologyStateForInitializationService,
            loggerFactory,
            config.acknowledgementsConflateWindow,
            futureSupervisor,
          )
          _ = sequencerServiceCell.putIfAbsent(sequencerService)

          _ = addCloseable(sequencedEventStore)
          sequencerClient = {
            val directPool = new DirectSequencerConnectionPool(
              sequencer,
              psid,
              sequencerId,
              staticSynchronizerParameters,
              parameters.processingTimeouts,
              loggerFactory,
            )
            new SequencerClientImplPekko[
              DirectSequencerConnection.SubscriptionError
            ](
              psid,
              sequencerId,
              SequencerClient.wrapConnection(directPool.directConnection),
              SequencerClient.SequencerTransports.default,
              connectionPool = directPool,
              parameters.sequencerClient,
              synchronizerParamsLookup,
              parameters.processingTimeouts,
              // The sequencer trusts its own events (already size-checked), so we skip validation.
              // The decompression limit is just an unused fallback (see `validatePekko`).
              SequencedEventValidatorFactory.noValidation(
                psid,
                implicit traceContext =>
                  if (psid.protocolVersion > ProtocolVersion.v37)
                    synchronizerParamsLookup
                      .getApproximateOrDefaultValue(warnOnUsingDefaults = false)
                      .map(parameters =>
                        DecompressionPolicy.Cumulative(
                          MaxBytesToDecompress(parameters.maxRequestSize.value)
                        )
                      )
                  else FutureUnlessShutdown.pure(DecompressionPolicy.MaxValueUnsafe),
                warn = false,
              ),
              clock,
              RequestSigner(syncCryptoWithOptionalSessionKeys, loggerFactory),
              sequencedEventStore,
              new SendTracker(
                Map(),
                SendTrackerStore(),
                arguments.metrics.sequencerClient,
                loggerFactory,
                timeouts,
                None,
              ),
              arguments.metrics.sequencerClient,
              None,
              replayEnabled = false,
              syncCryptoWithOptionalSessionKeys,
              new BftTopologyForInitDownloader(loggerFactory),
              parameters.loggingConfig,
              None,
              parameters.exitOnFatalFailures,
              loggerFactory,
              futureSupervisor,
            )
          }
          timeTracker = SynchronizerTimeTracker(
            config.timeTracker,
            clock,
            sequencerClient,
            timeouts,
            loggerFactory,
          )
          _ = synchronizerTimeTracker.putIfAbsent(timeTracker).foreach { _ =>
            ErrorUtil.invalidState(
              "Attempted to set the time tracker during startup, but it was already set."
            )
          }
          _ = topologyClient.setSynchronizerTimeTracker(timeTracker)

          synchronizerTopologyManager = new SynchronizerTopologyManager(
            sequencerId.uid,
            clock,
            crypto,
            staticSynchronizerParameters,
            parameters.batchingConfig.topologyCacheAggregator,
            topologyConfig = config.topology,
            store = synchronizerTopologyStore,
            outboxQueue = new SynchronizerOutboxQueueImpl(timeouts, synchronizerLoggerFactory),
            dispatchQueueBackpressureLimit =
              parameters.topologyConfig.dispatchQueueBackpressureLimit,
            disableOptionalTopologyChecks = config.topology.disableOptionalTopologyChecks,
            exitOnFatalFailures = parameters.exitOnFatalFailures,
            timeouts = timeouts,
            futureSupervisor = futureSupervisor,
            loggerFactory = loggerFactory,
          )
          _ = SequencerNodeBootstrap.this.synchronizerTopologyManager.putIfAbsent(
            synchronizerTopologyManager
          )

          sequencerRuntime = new SequencerRuntime(
            sequencerId,
            sequencer,
            sequencerClient,
            staticSynchronizerParameters,
            parameters,
            config.sequencerLimits,
            lsuSequencingBounds,
            timeTracker,
            arguments.metrics,
            physicalSynchronizerIdx,
            syncCryptoWithOptionalSessionKeys,
            syncCryptoForAuthentication,
            synchronizerTopologyManager,
            synchronizerTopologyStore,
            topologyClient,
            topologyProcessor,
            Some(
              TopologyManagerStatus.combined(authorizedTopologyManager, synchronizerTopologyManager)
            ),
            storage,
            clock,
            Seq(sequencerId) ++ membersToRegister,
            authenticationServices,
            sequencerService,
            sequencerChannelServiceO,
            synchronizerOutbox = new SynchronizerOutboxFactory(
              sequencerId,
              authorizedTopologyManager,
              crypto,
              config.topology,
              timeouts,
              arguments.futureSupervisor,
              loggerFactory,
            ).create(
              synchronizerTopologyManager,
              topologyClient,
              sequencerClient,
              timeTracker,
              clock,
              synchronizerLoggerFactory,
            ),
            synchronizerLoggerFactory,
            runtimeReadyPromise,
          )

          _ <- sequencerRuntime.initializeAll()

          _ = addCloseable(sequencer)
          server <- createSequencerServer(
            sequencerRuntime,
            synchronizerParamsLookup,
            preinitializedServer,
            healthReporter,
            adminServerRegistry,
          )
        } yield {
          // if close handle hasn't been registered yet, register it now
          if (preinitializedServer.isEmpty) {
            addCloseable(server.publicServer)
          }
          val node = new SequencerNode(
            config,
            clock,
            storage,
            sequencerRuntime,
            adminTokenDispenser,
            synchronizerLoggerFactory,
            server,
            (healthService.dependencies ++ sequencerPublicApiHealthService.dependencies).map(
              _.toComponentStatus
            ),
          )
          addCloseable(node)
          Some(new RunningNode(bootstrapStageCallback, node))
        }
      }
    }
  }

  private case class StageResult(
      synchronizerId: SynchronizerId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      sequencerFactory: SequencerFactory,
      synchronizerTopologyStore: TopologyStore[SynchronizerStore],
      topologyAndSequencerSnapshot: Option[
        (Source[GenericStoredTopologyTransaction, NotUsed], Option[SequencerSnapshot])
      ],
      ignoreLsuPsidCheck: Boolean,
      isLsuSuccessorInit: Boolean,
  )

  // Deferred health component for the sequencer health, created during initialization
  private lazy val sequencerHealth = new MutableHealthQuasiComponent[Sequencer](
    loggerFactory,
    Sequencer.healthName,
    SequencerHealthStatus(isActive = false),
    timeouts,
    SequencerHealthStatus.shutdownStatus,
  )

  // Deferred health component for the block sequencer's background writer, created during
  // initialization. It is used as a fatal dependency of the liveness health service so that the
  // node transitions to NOT_SERVING and is restarted if the background writer can no longer make
  // progress. Non-block sequencers never set a delegate, so it stays non-fatal.
  private lazy val asyncWriterHealth =
    MutableHealthComponent(loggerFactory, "block-sequencer-async-writer", timeouts)

  // The service exposed by the gRPC health endpoint of sequencer public API
  // This will be used by sequencer clients who perform client-side load balancing to determine sequencer health
  private lazy val sequencerPublicApiHealthService = DependenciesHealthService(
    CantonGrpcUtil.sequencerHealthCheckServiceName,
    logger,
    timeouts,
    criticalDependencies = Seq(sequencerHealth),
  )

  override protected def mkNodeHealthService(
      storage: Storage
  ): (DependenciesHealthService, LivenessHealthService) = {
    // We use the storage as a fatal dependency so that we transition liveness to NOT_SERVING if
    // the storage fails continuously for longer than `failedToFatalDelay`.
    // The background writer health is fatal as well: once a background write fails, the writer can
    // no longer make progress, so the node must be restarted.
    val liveness = LivenessHealthService(
      logger,
      timeouts,
      fatalDependencies = Seq(storage, asyncWriterHealth),
    )
    val readiness = DependenciesHealthService(
      "sequencer",
      logger,
      timeouts,
      // we keep `storage` here, since Admin API calls are useless if storage is not ready,
      // even though a fatal `storage` failure transitively affects readiness via liveness.
      criticalDependencies = Seq(storage),
      softDependencies = Eval.now(Seq(sequencerHealth)),
      // liveness initially is "serving", even though its dependencies may not yet be "serving"
      serviceCriticalDependencies = Seq(liveness),
    )
    (readiness, liveness)
  }

  override protected def bindNodeStatusService(): ServerServiceDefinition =
    SequencerStatusServiceGrpc.bindService(
      new GrpcSequencerStatusService(getNodeStatus, loggerFactory),
      executionContext,
    )

  // Creates a dynamic GRPC server that initially only exposes a health endpoint, and can later be
  // setup with the sequencer runtime to provide the full sequencer API
  private def makeDynamicGrpcServer(
      maxRequestSize: MaxRequestSize,
      grpcHealthReporter: GrpcHealthReporter,
  ) =
    new DynamicGrpcServer(
      loggerFactory,
      maxRequestSize,
      arguments.parameterConfig,
      config.publicApi,
      arguments.metrics.grpcMetrics,
      arguments.metrics.openTelemetryMetricsFactory,
      grpcHealthReporter,
      sequencerPublicApiHealthService,
    )

  private def createSequencerServer(
      runtime: SequencerRuntime,
      synchronizerParamsLookup: DynamicSynchronizerParametersLookup[
        SequencerSynchronizerParameters
      ],
      server: Option[DynamicGrpcServer],
      healthReporter: GrpcHealthReporter,
      adminServerRegistry: CantonMutableHandlerRegistry,
  ): EitherT[FutureUnlessShutdown, String, DynamicGrpcServer] = {
    runtime.registerAdminGrpcServices(service => adminServerRegistry.addServiceU(service))
    for {
      synchronizerParameters <- EitherT.right[String](
        // capture the limit from the topology transactions if available
        // otherwise, use the configured default
        synchronizerParamsLookup.getApproximateOrDefaultValue()
      )

      maxRequestSize = synchronizerParameters.maxRequestSize

      // Note: limits obtained from the topology transactions are active
      // on Netty only after a node restart, since it is not possible
      // to change the configured maxRequestSize on a running instance
      // of Netty. However, the application-layer size checks
      // (in GrpcSequencerService) are immediately active after an update.

      // Thus, in combination, decreased limits are immediately
      // enforced, but increased limits require a node restart to update.
      sequencerNodeServer = server
        .getOrElse(
          makeDynamicGrpcServer(maxRequestSize, healthReporter)
        )
        .initialize(runtime)

      // wait for the server to be initialized before reporting a serving health state
      _ = sequencerHealth.set(runtime.sequencer)
      // bind the background writer health (block sequencers only) into the liveness fatal dependency
      _ = runtime.sequencer.backgroundWriterHealth.foreach(asyncWriterHealth.set)
    } yield sequencerNodeServer
  }
}

class SequencerNode(
    config: SequencerNodeConfig,
    override protected val clock: Clock,
    storage: Storage,
    val sequencer: SequencerRuntime,
    override val adminTokenDispenser: CantonAdminTokenDispenser,
    protected val loggerFactory: NamedLoggerFactory,
    sequencerNodeServer: DynamicGrpcServer,
    healthData: => Seq[ComponentStatus],
) extends CantonNode
    with NamedLogging
    with HasUptime {

  // Provide access such that it can be modified in tests
  @VisibleForTesting
  def activeRequestCounter: Option[ActiveRequestCounterInterceptor] =
    sequencerNodeServer.activeRequestCounter

  @VisibleForTesting
  def rateLimiter: Option[IpAwareRateLimitInterceptor] = sequencerNodeServer.rateLimiter

  override type Status = SequencerNodeStatus

  logger.info(s"Creating sequencer server with public api ${config.publicApi}")(TraceContext.empty)

  override def isActive = storage.isActive

  override def status: SequencerNodeStatus = {
    val healthStatus = sequencer.health
    val activeMembers = sequencer.fetchActiveMembers()

    val ports = Map("public" -> config.publicApi.port, "admin" -> config.adminApi.port)

    SequencerNodeStatus(
      sequencer.sequencerId.uid,
      sequencer.psid,
      uptime(),
      ports,
      activeMembers,
      healthStatus,
      topologyQueue = sequencer.topologyQueue,
      admin = sequencer.adminStatus,
      healthData,
      ReleaseVersion.current,
    )
  }

  override def close(): Unit =
    LifeCycle.close(
      sequencer,
      sequencerNodeServer.publicServer,
    )(logger)
}
