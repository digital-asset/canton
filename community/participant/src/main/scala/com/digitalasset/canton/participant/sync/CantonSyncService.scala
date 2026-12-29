// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.Eval
import cats.data.{EitherT, Nested}
import cats.implicits.toBifunctorOps
import cats.syntax.contravariantSemigroupal.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import cats.syntax.functor.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.config.{ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.{
  CryptoPureApi,
  HashOps,
  RandomOps,
  SyncCryptoApiParticipantProvider,
  SynchronizerCrypto,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.error.*
import com.digitalasset.canton.error.TransactionRoutingError.{
  MalformedInputErrors,
  RoutingInternalError,
}
import com.digitalasset.canton.health.HealthStatus
import com.digitalasset.canton.ledger.api.{
  EnrichedVettedPackages,
  ListVettedPackagesOpts,
  UpdateVettedPackagesOpts,
  UploadDarVettingChange,
  VetAllPackages,
  VettedPackagesPage,
}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.*
import com.digitalasset.canton.ledger.participant.state.SyncService.{
  CostEstimateWithReassignments,
  ReassignmentCostEstimation,
  SubmissionCostEstimation,
}
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.GrpcErrors
import com.digitalasset.canton.participant.*
import com.digitalasset.canton.participant.Pruning.*
import com.digitalasset.canton.participant.admin.*
import com.digitalasset.canton.participant.admin.data.{
  LateLsuRequest,
  ManualLsuRequest,
  UploadDarData,
}
import com.digitalasset.canton.participant.admin.grpc.PruningServiceError
import com.digitalasset.canton.participant.admin.inspection.SyncStateInspection
import com.digitalasset.canton.participant.admin.party.PartyReplicationTriggers
import com.digitalasset.canton.participant.admin.repair.{CommitmentsService, RepairService}
import com.digitalasset.canton.participant.commitment.AcsCommitmentProcessorManager
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.protocol.ProtocolProcessor
import com.digitalasset.canton.participant.protocol.TransactionProcessor.SubmissionErrors.SubmissionDuringShutdown
import com.digitalasset.canton.participant.protocol.TransactionProcessor.{
  TransactionSubmissionFailure,
  TransactionSubmissionUnknown,
  TransactionSubmitted,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.ReassignmentProcessorError
import com.digitalasset.canton.participant.protocol.reassignment.{
  ReassignmentOrigin,
  ReassignmentSubmissionInfo,
}
import com.digitalasset.canton.participant.protocol.submission.PartyVettingMapComputation
import com.digitalasset.canton.participant.protocol.submission.routing.{
  AdmissibleSynchronizersComputation,
  RoutingSynchronizerStateFactory,
  TransactionRoutingProcessor,
}
import com.digitalasset.canton.participant.protocol.validation.ExternalCallValidator
import com.digitalasset.canton.participant.pruning.PruningProcessor
import com.digitalasset.canton.participant.replica.ParticipantReplicaManager
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.Active
import com.digitalasset.canton.participant.store.memory.PackageMetadataView
import com.digitalasset.canton.participant.sync.CantonSyncService.SyncServiceHandle
import com.digitalasset.canton.participant.sync.ConnectedSynchronizer.SubmissionReady
import com.digitalasset.canton.participant.sync.LogicalSynchronizerUpgrade.FinishAutomaticLsuRequest
import com.digitalasset.canton.participant.sync.SyncServiceError.{
  PartyAllocationCannotDetermineSynchronizer,
  PartyAllocationNoSynchronizerError,
  SyncServicePurgeSynchronizerError,
}
import com.digitalasset.canton.participant.sync.SynchronizerConnectionsManager.{
  ConnectSynchronizer,
  ConnectionListener,
  ConnectionListenerHandle,
}
import com.digitalasset.canton.participant.synchronizer.*
import com.digitalasset.canton.participant.topology.*
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.platform.apiserver.services.command.interactive.CostEstimationHints
import com.digitalasset.canton.platform.apiserver.services.command.{
  SubmissionAccounting,
  SubmittedExercises,
  TrafficEnforcementBackend,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.WellFormedTransaction.WithoutSuffixes
import com.digitalasset.canton.replica.ReplicaState
import com.digitalasset.canton.resource.Storage
import com.digitalasset.canton.scheduler.SafeToPruneCommitmentState
import com.digitalasset.canton.sequencing.SequencerConnectionValidation
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.store.{GenericPendingOperationStore, PendingOperationStore}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.PsidLookupAt
import com.digitalasset.canton.topology.client.{
  SynchronizerTopologyClientWithInit,
  TopologySnapshot,
}
import com.digitalasset.canton.topology.store.TopologyStore
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.{SynchronizerTrustCertificate, VettedPackage}
import com.digitalasset.canton.tracing.{Spanning, TraceContext, Traced}
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.PackageConsumer.PackageResolver
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseProtocolVersion}
import com.digitalasset.daml.lf.archive.DamlLf
import com.digitalasset.daml.lf.data.Ref.{PackageId, Party, SubmissionId}
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.engine.Engine
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import io.grpc.Status
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer
import org.slf4j.event.Level

import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.util.{Failure, Right, Success}

/** The Canton-based synchronization service.
  *
  * A single Canton sync service can connect to multiple synchronizers.
  *
  * @param participantId
  *   The participant node id hosting this sync service.
  * @param synchronizerRegistry
  *   registry for connecting to synchronizers.
  * @param synchronizerConnectionConfigStore
  *   Storage for synchronizer connection configs
  * @param packageService
  *   Underlying package management service.
  * @param syncCrypto
  *   Synchronisation crypto utility combining IPS and Crypto operations.
  * @param isActive
  *   Returns true if the node is the active replica
  */
class CantonSyncService(
    val participantId: ParticipantId,
    private[participant] val synchronizerRegistry: SynchronizerRegistry,
    private[canton] val synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    private[canton] val aliasManager: SynchronizerAliasManager,
    private[canton] val participantNodePersistentState: Eval[ParticipantNodePersistentState],
    participantNodeEphemeralState: ParticipantNodeEphemeralState,
    private[canton] val syncPersistentStateManager: SyncPersistentStateManager,
    private[canton] val packageService: PackageService,
    identityPusher: ParticipantTopologyDispatcher,
    val syncCrypto: SyncCryptoApiParticipantProvider,
    val pruningProcessor: PruningProcessor,
    engine: Engine,
    private[canton] val commandProgressTracker: CommandProgressTracker,
    syncEphemeralStateFactory: SyncEphemeralStateFactory,
    clock: Clock,
    resourceManagementService: ResourceManagementService,
    parameters: ParticipantNodeParameters,
    connectedSynchronizerFactory: ConnectedSynchronizer.Factory[ConnectedSynchronizer],
    metrics: ParticipantMetrics,
    override val isActive: () => Boolean,
    declarativeChangeTrigger: () => Unit,
    futureSupervisor: FutureSupervisor,
    protected val loggerFactory: NamedLoggerFactory,
    testingConfig: TestingConfigInternal,
    val ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    trafficEnforcementBackendO: Option[Eval[TrafficEnforcementBackend]],
    connectedSynchronizersLookupContainer: ConnectedSynchronizersLookupContainer,
    externalCallValidator: ExternalCallValidator,
)(implicit ec: ExecutionContextExecutor, mat: Materializer, val tracer: Tracer)
    extends state.SyncService
    with ParticipantPruningSyncService
    with FlagCloseable
    with Spanning
    with NamedLogging
    with HasCloseContext
    with SyncServiceHandle {

  /** Creates an offline topology manager for a synchronizer the participant is not connected to.
    *
    * The instance is created on demand, it's the responsibility of the caller to close the instance
    * when it's no longer used.
    */
  private[participant] def createOfflineTopologyManger(
      psid: PhysicalSynchronizerId
  )(implicit traceContext: TraceContext): Option[SynchronizerTopologyManager] = {
    logger.info(s"Creating an offline topology manager for psid $psid")

    for {
      topologyFactory <- syncPersistentStateManager.topologyFactoryFor(psid)
      syncPersistentState <- syncPersistentStateManager.get(psid)
    } yield topologyFactory.createTopologyManager(
      participantId = participantId,
      syncPersistentState = syncPersistentState,
      ledgerApiStore = ledgerApiIndexer.asEval.map(_.ledgerApiStore),
      packageMetadataView = getPackageMetadataView,
      crypto = SynchronizerCrypto(
        syncCrypto.crypto,
        syncPersistentState staticSynchronizerParameters,
      ),
      synchronizerLoggerFactory =
        loggerFactory.append("psid", psid.toString).appendUnnamedKey("offline", "offline"),
      disableOptionalTopologyChecks = parameters.disableOptionalTopologyChecks,
      dispatchQueueBackpressureLimit =
        parameters.general.topologyConfig.dispatchQueueBackpressureLimit,
      disableUpgradeValidation = parameters.disableUpgradeValidation,
      useThrowingQueue = true,
    )
  }

  private[canton] val pendingLsuOperationsStore: PendingLsuOperation.Store =
    PendingOperationStore(
      syncPersistentStateManager.storage,
      timeouts,
      loggerFactory,
      PendingLsuOperation,
      PhysicalSynchronizerId.fromString,
    )

  private[canton] val genericPendingOperationStore: GenericPendingOperationStore =
    GenericPendingOperationStore(
      syncPersistentStateManager.storage,
      timeouts,
      loggerFactory,
    )

  private[canton] val pendingOnboardingTransactionsStore: PendingOnboardingTransactions.Store =
    PendingOperationStore(
      syncPersistentStateManager.storage,
      timeouts,
      loggerFactory,
      PendingOnboardingTransactions,
      SynchronizerId.fromString,
    )

  private[participant] val partyReplicationTriggersO =
    parameters.alphaOnlinePartyReplicationSupport.map(
      new PartyReplicationTriggers(
        this,
        _,
        parameters.batchingConfig,
        parameters.processingTimeouts,
        loggerFactory,
      )
    )

  private val connectionsManager = new SynchronizerConnectionsManager(
    participantId,
    synchronizerRegistry,
    synchronizerConnectionConfigStore,
    aliasManager,
    participantNodePersistentState,
    participantNodeEphemeralState,
    syncPersistentStateManager,
    packageService,
    identityPusher,
    syncCrypto,
    engine,
    commandProgressTracker,
    syncEphemeralStateFactory,
    trafficEnforcementBackendO,
    clock,
    resourceManagementService,
    parameters,
    connectedSynchronizerFactory,
    pendingLsuOperationsStore,
    pendingOnboardingTransactionsStore,
    metrics,
    isActive,
    declarativeChangeTrigger,
    futureSupervisor,
    loggerFactory,
    testingConfig,
    ledgerApiIndexer,
    connectedSynchronizersLookupContainer,
    externalCallValidator,
    partyReplicationTriggersO,
  )

  private def connectedSynchronizersLookup: ConnectedSynchronizersLookup =
    connectionsManager.connectedSynchronizers

  import ShowUtil.*

  /** Health components of every connected synchronizer, keyed by physical synchronizer id. */
  def connectedSynchronizersHealth: ConnectedSynchronizersHealth =
    connectionsManager.connectedSynchronizersHealth

  val maxDeduplicationDuration: NonNegativeFiniteDuration =
    participantNodePersistentState.value.settingsStore.settings.maxDeduplicationDuration
      .getOrElse(throw new RuntimeException("Max deduplication duration is not available"))

  /** @return
    *   a handle that can be closed to unsubscribe the subscriber
    */
  def subscribeToConnections(subscriber: ConnectionListener): ConnectionListenerHandle =
    connectionsManager.subscribeToConnections(subscriber)

  protected def timeouts: ProcessingTimeout = parameters.processingTimeouts

  private val partyAllocation = new PartyAllocation(
    participantId,
    isActive,
    connectedSynchronizersLookup,
    loggerFactory,
  )

  /** Validates that the provided packages are vetted on the currently connected synchronizers. */
  // TODO(i25076) remove this waiting logic once topology events are published on the ledger api
  val synchronizeVettingOnSynchronizer: PackageVettingSynchronization =
    new PackageVettingSynchronization {
      override def sync(packages: Set[VettedPackage], psid: PhysicalSynchronizerId)(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, TopologyManagerError, Unit] =
        // wait for packages to be vetted on the currently connected synchronizers
        EitherT
          .right[TopologyManagerError](
            connectedSynchronizersLookup.get(psid).traverse { connectedSynchronizer =>
              connectedSynchronizer.topologyClient
                .awaitUS(
                  _.vettedPackages(participantId).map(_ === packages),
                  timeouts.network.duration,
                )
                // turn AbortedDuToShutdown into a verdict, as we don't want to turn
                // the overall result into AbortedDueToShutdown, just because one of
                // the synchronizers disconnected in the meantime.
                .transformOnShutdown(false)
                .map(connectedSynchronizer.psid -> _)
            }
          )
          .map {
            _.foreach { case (synchronizerId, successful) =>
              if (!successful)
                logger.info(
                  s"Waiting for vetting of packages $packages on synchronizer $synchronizerId either timed out or the synchronizer got disconnected."
                )
            }
          }
    }

  /** Vets the admin workflow dars on the specified synchronizer */
  private def vetAdminWorkflowsOnSynchronizer(
      lsid: SynchronizerId
  )(implicit traceContext: TraceContext): Unit = {
    def vetPackages(
        packages: Set[PackageId],
        psid: PhysicalSynchronizerId,
    ): FutureUnlessShutdown[Unit] =
      // vet any packages that have not yet been vetted
      EitherTUtil.toFutureUnlessShutdown(
        AdminWorkflowServices.handleDamlErrorDuringPackageLoading(
          AdminWorkflowServices.AdminWorkflowNames.mkString("__")
        )(
          packageService
            .vetPackages(
              packages.toSeq,
              synchronizeVetting = synchronizeVettingOnSynchronizer,
              psid,
            )
        )
      )

    val topologyClientO = connectedSynchronizersLookup.get(lsid).map(_.topologyClient)
    val vettingF = topologyClientO match {
      case Some(topologyClient) =>
        val trafficCreditPackagesIfShouldVet =
          if (parameters.damlTopUpEnabled) AdminWorkflowServices.TrafficCreditPackages.keySet
          else Set.empty
        val packagesToVet =
          AdminWorkflowServices.PingPackages.keySet ++
            AdminWorkflowServices.AcsReplicationPackages.keySet ++
            trafficCreditPackagesIfShouldVet

        logger.info("Checking whether admin workflows need to be vetted still.")

        val snapshot = topologyClient.headSnapshot

        for {
          announcedLsu <- snapshot.announcedLsu()
          packagesNotVetted <- snapshot
            .determinePackagesWithNoVettingEntry(participantId, packagesToVet)

          _ <-
            if (packagesNotVetted.nonEmpty)
              announcedLsu match {
                case None =>
                  logger.info("Vetting missing admin packages")
                  vetPackages(packagesNotVetted, topologyClient.psid)

                case Some((successor, _)) =>
                  logger.info(
                    s"Some packages should be vetted but topology is frozen due to ongoing LSU to ${successor.psid}. Skipping vetting."
                  )
                  FutureUnlessShutdown.unit
              }
            else {
              logger.info("Admin workflow packages are already vetted. Skipping vetting.")
              FutureUnlessShutdown.unit
            }
        } yield ()

      case None =>
        logger.info(
          s"Unable to vet admin workflows on $lsid, because no active configuration was found."
        )
        FutureUnlessShutdown.unit
    }
    parameters.processingTimeouts.unbounded.awaitUS_(s"Vet admin workflow packages")(vettingF)
  }

  subscribeToConnections(_.withTraceContext { implicit traceContext => lsid =>
    logger.debug(s"Received connection notification of $lsid")
    if (parameters.adminWorkflow.autoLoadDar) {
      logger.debug(s"Vetting admin workflows on $lsid")
      vetAdminWorkflowsOnSynchronizer(lsid)
    }
  }).discard // discarding the handle, because this subscription is tied to the lifecycle of the canton sync service anyway

  /** Return the active psid corresponding to the given id, if any. Since at most one synchronizer
    * connection per lsid can be active, this is well-defined.
    */
  def activePsidForLsid(
      id: SynchronizerId
  ): Option[PhysicalSynchronizerId] = activePsidLookup.activePsidFor(id)

  @inline def activePsidLookup: PsidLookupAt = ActivePsidLookup
  private object ActivePsidLookup extends PsidLookupAt {
    override def activePsidFor(synchronizerId: SynchronizerId): Option[PhysicalSynchronizerId] =
      synchronizerConnectionConfigStore
        .getActive(synchronizerId)
        .toOption
        .flatMap(_.configuredPsid.toOption)

    override def activePsidAt(
        synchronizerId: SynchronizerId,
        timestamp: CantonTimestamp,
    ): Either[String, PhysicalSynchronizerId] =
      synchronizerConnectionConfigStore
        .getActiveAt(synchronizerId, timestamp)
        .leftMap(_.message)
        .flatMap {
          _.configuredPsid match {
            case KnownPhysicalSynchronizerId(psid) => Right(psid)
            case UnknownPhysicalSynchronizerId =>
              Left(
                s"Unknown physical synchronizer ID for synchronizer $synchronizerId at $timestamp."
              )
          }
        }
  }

  // A connected synchronizer is ready if recovery has succeeded
  private[canton] def readyConnectedSynchronizerById(
      synchronizerId: SynchronizerId
  ): Option[ConnectedSynchronizer] =
    connectionsManager.readyConnectedSynchronizerById(synchronizerId)

  private[canton] def connectedSynchronizerForAlias(
      alias: SynchronizerAlias
  ): Option[ConnectedSynchronizer] = connectionsManager.connectedSynchronizerForAlias(alias)

  private[canton] def connectedSynchronizerFor(
      psid: PhysicalSynchronizerId
  ): Option[ConnectedSynchronizer] = connectionsManager.connectedSynchronizers.get(psid)

  private val admissibleSynchronizers =
    new AdmissibleSynchronizersComputation(participantId, loggerFactory)
  private val partyVettingMapComputation = new PartyVettingMapComputation(
    admissibleSynchronizersComputation = admissibleSynchronizers,
    loggerFactory = loggerFactory,
  )

  private val transactionRoutingProcessor = TransactionRoutingProcessor(
    connectedSynchronizersLookup = connectedSynchronizersLookup,
    synchronizerConnectionConfigStore = synchronizerConnectionConfigStore,
    participantId = participantId,
    parameters = parameters,
    loggerFactory = loggerFactory,
  )(ec)

  private val packageResolver: PackageResolver = packageService.packageResolver

  private val contractValidator: ContractValidator =
    ContractValidator(syncCrypto.pureCrypto, engine, packageResolver)

  // Keep the concrete connectQueue.type private so connectionsManager does not escape into
  // the public repairService signature, while letting migrationService pass its ExecutionHandle.
  private val repairServiceWithQueue = new RepairService[connectionsManager.connectQueue.type](
    participantId,
    syncCrypto,
    packageService.getPackageMetadataView,
    participantNodePersistentState.map(_.contractStore),
    ledgerApiIndexer.asEval(TraceContext.empty),
    aliasManager,
    parameters,
    syncPersistentStateManager,
    connectedSynchronizersLookup,
    contractValidator,
    connectionsManager.connectQueue,
    loggerFactory,
  )
  val repairService: RepairService[?] = repairServiceWithQueue

  private val migrationService =
    new SynchronizerMigration(
      aliasManager,
      connectionsManager,
      synchronizerConnectionConfigStore,
      stateInspection,
      repairServiceWithQueue,
      parameters.processingTimeouts,
      loggerFactory,
    )

  val commitmentsService: CommitmentsService = new CommitmentsService(
    ledgerApiIndexer.asEval(TraceContext.empty),
    parameters,
    syncPersistentStateManager,
    connectedSynchronizersLookup,
    loggerFactory,
  )

  val dynamicSynchronizerParameterGetter =
    new CantonDynamicSynchronizerParameterGetter(
      syncCrypto,
      aliasManager,
      synchronizerConnectionConfigStore,
      loggerFactory,
    )

  private def trackSubmission(
      submitterInfo: SubmitterInfo,
      transaction: LfSubmittedTransaction,
  ): Unit =
    commandProgressTracker
      .findHandle(
        submitterInfo.commandId,
        submitterInfo.userId,
        submitterInfo.actAs,
        submitterInfo.submissionId,
      )
      .recordTransactionImpact(transaction)

  // Submit a transaction (write service implementation)
  override def submitTransaction(
      transaction: LfSubmittedTransaction,
      synchronizerRank: SynchronizerRank,
      routingSynchronizerState: RoutingSynchronizerState,
      submitterInfo: SubmitterInfo,
      transactionMeta: TransactionMeta,
      _estimatedInterpretationCost: Long,
      processedDisclosedContracts: ImmArray[LfFatContractInst],
  )(implicit
      traceContext: TraceContext
  ): Future[SubmissionResult] =
    withSpan("CantonSyncService.submitTransaction") { implicit traceContext => span =>
      span.setAttribute("command_id", submitterInfo.commandId)
      logger.debug(s"Received submit-transaction ${submitterInfo.commandId} from ledger-api server")

      trackSubmission(submitterInfo, transaction)
      submitTransactionF(
        synchronizerRank = synchronizerRank,
        routingSynchronizerState = routingSynchronizerState,
        transaction = transaction,
        submitterInfo = submitterInfo,
        transactionMeta = transactionMeta,
        explicitlyDisclosedContracts = processedDisclosedContracts,
      )
    }.map(result =>
      result.map { _ =>
        // It's OK to throw away the asynchronous result because its errors were already logged in `submitTransactionF`.
        // We merely retain it until here so that the span ends only after the asynchronous computation
        SubmissionResult.Acknowledged
      }.merge
    )

  lazy val stateInspection = new SyncStateInspection(
    syncPersistentStateManager,
    participantNodePersistentState,
    synchronizerConnectionConfigStore,
    parameters.processingTimeouts,
    connectedSynchronizersLookup,
    syncCrypto,
    participantId,
    futureSupervisor,
    loggerFactory,
  )

  override def prune(
      pruneUpToInclusive: Offset,
      safeToPruneCommitmentState: Option[SafeToPruneCommitmentState],
  )(implicit traceContext: TraceContext): Future[PruningResult] =
    pruneInternally(pruneUpToInclusive, safeToPruneCommitmentState)
      .fold(
        err => PruningResult.NotPruned(err.asGrpcStatus),
        _ => PruningResult.ParticipantPruned,
      )
      .onShutdown(
        PruningResult.NotPruned(GrpcErrors.AbortedDueToShutdown.Error().asGrpcStatus)
      )

  def pruneInternally(
      pruneUpToInclusive: Offset,
      safeToPruneCommitmentState: Option[SafeToPruneCommitmentState],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit] =
    pruningProcessor
      .pruneLedgerEvents(pruneUpToInclusive, safeToPruneCommitmentState)
      .transform(pruningErrorToCantonError)

  private def pruningErrorToCantonError(pruningResult: Either[LedgerPruningError, Unit])(implicit
      traceContext: TraceContext
  ): Either[PruningServiceError, Unit] = pruningResult match {
    case Left(err @ LedgerPruningNothingToPrune) =>
      logger.info(
        s"Could not locate pruning point: ${err.message}. Considering success for idempotency"
      )
      Either.unit
    case Left(err: LedgerPruningOffsetUnsafeToPrune) =>
      logger.info(s"Unsafe to prune: ${err.message}")
      Left(
        PruningServiceError.UnsafeToPrune.Error(
          err.cause,
          err.message,
          err.lastSafeOffset.fold("")(_.toDecimalString),
        )
      )
    case Left(err: LedgerPruningOffsetUnsafeSynchronizer) =>
      logger.info(s"Unsafe to prune ${err.synchronizerId}: ${err.message}")
      Left(
        PruningServiceError.UnsafeToPrune.Error(
          s"no suitable offset for synchronizer ${err.synchronizerId}",
          err.message,
          "none",
        )
      )
    case Left(err: LedgerPruningRegisteredSynchronizerWithoutConfig) =>
      logger.info(s"Unsafe to prune: ${err.message}")
      Left(PruningServiceError.UnsafeToPrune.Error(err.message, err.message, "none"))
    case Left(LedgerPruningCancelledDueToShutdown) =>
      logger.info(s"Pruning interrupted due to shutdown")
      Left(PruningServiceError.ParticipantShuttingDown.Error())
    case Left(err) =>
      logger.warn(s"Internal error while pruning: $err")
      Left(PruningServiceError.InternalServerError.Error(err.message))
    case Right(()) => Right(())
  }

  private def submitTransactionF(
      synchronizerRank: SynchronizerRank,
      routingSynchronizerState: RoutingSynchronizerState,
      transaction: LfSubmittedTransaction,
      submitterInfo: SubmitterInfo,
      transactionMeta: TransactionMeta,
      explicitlyDisclosedContracts: ImmArray[LfFatContractInst],
  )(implicit
      traceContext: TraceContext
  ): Future[Either[SubmissionResult, FutureUnlessShutdown[?]]] = {

    def rejected(error: TransactionError): SubmissionResult = {
      error.logWithContext(
        Map("commandId" -> submitterInfo.commandId, "userId" -> submitterInfo.userId)
      )
      SubmissionResult.SynchronousError(error.rpcStatus())
    }

    def processSubmissionError(
        error: TransactionError
    ): Either[SubmissionResult, FutureUnlessShutdown[?]] =
      Left(rejected(error))

    if (isClosing) {
      Future.successful(processSubmissionError(SubmissionDuringShutdown.Rejection()))
    } else if (!isActive()) {
      // this is the only error we can not really return with a rejection, as this is the passive replica ...
      val err = SyncServiceInjectionError.PassiveReplica.Error(
        submitterInfo.userId,
        submitterInfo.commandId,
      )
      err.logWithContext(
        Map("commandId" -> submitterInfo.commandId, "userId" -> submitterInfo.userId)
      )
      Future.successful(Left(SubmissionResult.SynchronousError(err.rpcStatus())))
    } else if (!routingSynchronizerState.existsReadySynchronizer()) {
      Future.successful(
        processSubmissionError(SyncServiceInjectionError.NotConnectedToAnySynchronizer.Error())
      )
    } else {
      val accounting = SubmissionAccounting.forSubmitter(
        accountId = submitterInfo.accountId,
        actAs = submitterInfo.actAs.toSet,
        adminParty = participantId.adminParty.toLf,
      )

      val validatedTransaction
          : EitherT[FutureUnlessShutdown, TransactionError, WellFormedTransaction[
            WithoutSuffixes
          ]] = for {
        metadata <- EitherT
          .fromEither[FutureUnlessShutdown](
            TransactionMetadata.fromTransactionMeta(
              metaLedgerEffectiveTime = transactionMeta.ledgerEffectiveTime,
              metaPreparationTime = transactionMeta.preparationTime,
              metaOptNodeSeeds = transactionMeta.optNodeSeeds,
            )
          )
          .leftMap(RoutingInternalError.IllformedTransaction.apply)

        // TODO(#25385):: Consider removing this check as it is redundant
        //                      (performed as well in normalizeAndCheck)
        // do some sanity checks for invalid inputs (to not conflate these with broken nodes)
        _ <- EitherT.fromEither[FutureUnlessShutdown](
          WellFormedTransaction.sanityCheckInputs(transaction).leftMap {
            case WellFormedTransaction.InvalidInput.InvalidParty(err) =>
              MalformedInputErrors.InvalidPartyIdentifier.Error(err)
          }
        )

        // TODO(#25385):: Consider moving before SyncService, so that the result of command interpretation
        //                      is already sanity checked wrt Canton TX normalization rules
        wfTransaction <- EitherT.fromEither[FutureUnlessShutdown](
          WellFormedTransaction
            .check(transaction, metadata, WithoutSuffixes)
            .leftMap(RoutingInternalError.IllformedTransaction.apply)
            .leftWiden[TransactionError]
        )
      } yield wfTransaction

      val submittedFF = for {
        wfTransaction <- validatedTransaction.leftMap(rejected)
        _ <- checkAccountSynchronizerPermissions(
          accounting,
          synchronizerRank.synchronizers,
          psid => routingSynchronizerState.getTopologySnapshotFor(psid).leftMap(_.cause),
        ).leftMap(error => SubmissionResult.SynchronousError(error.asGrpcStatus): SubmissionResult)
        submitted <- withRoutingBudget(
          accounting,
          synchronizerRank,
          transaction,
          submitterInfo,
          transactionMeta,
          explicitlyDisclosedContracts,
        ) { routedAccounting =>
          transactionRoutingProcessor
            .submitTransaction(
              submitterInfo = submitterInfo,
              accounting = routedAccounting,
              synchronizerRankTarget = synchronizerRank,
              synchronizerState = routingSynchronizerState,
              wfTransaction = wfTransaction,
              transactionMeta = transactionMeta,
              explicitlyDisclosedContracts = explicitlyDisclosedContracts,
            )
            .leftMap(rejected)
        }
      } yield submitted

      submittedFF.value.unwrap.transform { result =>
        val loggedResult = result match {
          case Success(UnlessShutdown.Outcome(Right(sequencedF))) =>
            // Reply with ACK as soon as the submission has been registered as in-flight,
            // and asynchronously send it to the sequencer.
            logger.debug(s"Command ${submitterInfo.commandId} is now in-flight.")
            val loggedF = sequencedF.transformIntoSuccess { result =>
              result match {
                case Success(UnlessShutdown.Outcome(submissionResult)) =>
                  submissionResult match {
                    case TransactionSubmitted =>
                      logger.debug(
                        s"Successfully submitted transaction ${submitterInfo.commandId}."
                      )
                    case TransactionSubmissionFailure =>
                      logger.info(
                        s"Failed to submit transaction ${submitterInfo.commandId}"
                      )
                    case TransactionSubmissionUnknown(maxSequencingTime) =>
                      logger.info(
                        s"Unknown state of transaction submission ${submitterInfo.commandId}. Please wait until the max sequencing time $maxSequencingTime has elapsed."
                      )
                  }
                case Success(UnlessShutdown.AbortedDueToShutdown) =>
                  logger.debug(
                    s"Transaction submission aborted due to shutdown ${submitterInfo.commandId}."
                  )
                case Failure(ex) =>
                  logger.error(s"Command submission for ${submitterInfo.commandId} failed", ex)
              }
              UnlessShutdown.unit
            }
            Right(loggedF)
          case Success(UnlessShutdown.Outcome(Left(submissionError))) =>
            Left(submissionError)
          case Success(UnlessShutdown.AbortedDueToShutdown) =>
            val err = SyncServiceInjectionError.PassiveReplica.Error(
              submitterInfo.userId,
              submitterInfo.commandId,
            )
            Left(SubmissionResult.SynchronousError(err.rpcStatus()))
          case Failure(exception) =>
            val err = SyncServiceInjectionError.InjectionFailure.Failure(exception)
            err.logWithContext()
            Left(SubmissionResult.SynchronousError(err.rpcStatus()))
        }
        Success(loggedResult)
      }
    }
  }

  private type RoutingResult[A] =
    EitherT[FutureUnlessShutdown, SubmissionResult, FutureUnlessShutdown[A]]

  private def checkAccountSynchronizerPermissions(
      accounting: SubmissionAccounting,
      synchronizers: => Set[PhysicalSynchronizerId],
      topologySnapshot: PhysicalSynchronizerId => Either[String, TopologySnapshot],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, RpcError, Unit] =
    trafficEnforcementBackendO.fold(EitherT.rightT[FutureUnlessShutdown, RpcError](()))(
      _.value.checkAccountSynchronizerPermissions(
        accounting,
        synchronizers,
        TrafficEnforcementBackend.trafficControlEnabled(topologySnapshot),
      )
    )

  /** Reserves the estimated request cost of the transaction and its reassignments before routing
    * starts. This prevents us from starting reassignments we can't afford and prevents concurrent
    * submissions from spending the same funds.
    */
  private def withRoutingBudget[A](
      accounting: SubmissionAccounting,
      synchronizerRank: SynchronizerRank,
      transaction: LfSubmittedTransaction,
      submitterInfo: SubmitterInfo,
      transactionMeta: TransactionMeta,
      explicitlyDisclosedContracts: ImmArray[LfFatContractInst],
  )(
      route: SubmissionAccounting => RoutingResult[A]
  )(implicit traceContext: TraceContext): RoutingResult[A] = {
    def reserve(backend: TrafficEnforcementBackend) = {
      // Start both so that they run in parallel.
      val transactionCostET = estimateTrafficCost(
        synchronizerRank.synchronizerId.logical,
        transaction,
        transactionMeta,
        submitterInfo,
        explicitlyDisclosedContracts.toSeq.map(c => c.contractId -> c).toMap,
        CostEstimationHints(),
      )
      val reassignmentCostsET = estimateReassignmentCosts(
        synchronizerRank,
        submitterInfo,
        synchronizerRank.synchronizerId,
      )
      (transactionCostET, reassignmentCostsET)
        .mapN(CostEstimateWithReassignments.from)
        .leftMap(TrafficEnforcementErrors.CostEstimationFailed.Reject(_))
        .flatMap(backend.reserveRoutingBudget(accounting, _, Some(SubmittedExercises(transaction))))
        .leftMap(error => SubmissionResult.SynchronousError(error.asGrpcStatus))
    }

    trafficEnforcementBackendO.map(_.value) match {
      case Some(backend)
          if backend.checksBalance(accounting) && synchronizerRank.reassignments.nonEmpty =>
        reserve(backend).flatMap { budgetId =>
          // Without Nested, thereafterF would release the budget as soon as routing accepts
          // the submission, even though the reassignments and transaction may still need it.
          Nested(route(accounting.copy(routingBudget = Some(budgetId))))
            .thereafterF(_ => backend.releaseRoutingBudget(budgetId).onShutdown(()))
            .value
        }
      case _ => route(accounting)
    }
  }

  override def physicalSynchronizerIdForSynchronizerId(
      synchronizerId: SynchronizerId
  ): Option[PhysicalSynchronizerId] =
    connectedSynchronizersLookup
      .psidFor(synchronizerId)

  override def allocateParty(
      partyId: PartyId,
      rawSubmissionId: LedgerSubmissionId,
      synchronizerIdO: Option[SynchronizerId],
      externalPartyOnboardingDetails: Option[ExternalPartyOnboardingDetails],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SubmissionResult] = {
    lazy val onlyConnectedSynchronizer =
      connectedSynchronizersLookup.snapshot.toSeq match {
        case Seq((synchronizerId, _)) => Right(synchronizerId)
        case Seq() =>
          Left(
            SubmissionResult.SynchronousError(
              PartyAllocationNoSynchronizerError.Error(rawSubmissionId).asGrpcStatus
            )
          )
        case _otherwise =>
          Left(
            SubmissionResult.SynchronousError(
              PartyAllocationCannotDetermineSynchronizer
                .Error(partyId.toLf)
                .asGrpcStatus
            )
          )
      }

    val specifiedSynchronizer =
      synchronizerIdO.map(lsid =>
        connectedSynchronizersLookup
          .psidFor(lsid)
          .toRight(
            SubmissionResult.SynchronousError(
              SyncServiceInjectionError.NotConnectedToSynchronizer
                .Error(lsid.toProtoPrimitive)
                .rpcStatus()
            )
          )
      )

    val synchronizerIdOrDetectionError =
      specifiedSynchronizer.getOrElse(onlyConnectedSynchronizer)

    synchronizerIdOrDetectionError
      .map(partyAllocation.allocate(partyId, rawSubmissionId, _, externalPartyOnboardingDetails))
      .leftMap(FutureUnlessShutdown.pure)
      .merge
  }

  override def uploadDar(
      dars: Seq[ByteString],
      submissionId: Ref.SubmissionId,
      vettingChange: UploadDarVettingChange,
      synchronizerIdO: Option[SynchronizerId],
  )(implicit
      traceContext: TraceContext
  ): Future[SubmissionResult] =
    withSpan("CantonSyncService.uploadPackages") { implicit traceContext => span =>
      if (!isActive()) {
        logger.debug(s"Rejecting package upload on passive replica.")
        Future.successful(SyncServiceError.Synchronous.PassiveNode)
      } else {
        span.setAttribute("submission_id", submissionId)

        val synchronizerIdOrError =
          if (vettingChange === VetAllPackages) {
            autoDetectSynchronizer(synchronizerIdO).map(Some(_))
          } else { // no packages should be vetted, therefore don't autodetect the synchronizer
            Right(None)
          }

        val resultET =
          synchronizerIdOrError
            .toEitherT[Future]
            .flatMap(psidO =>
              packageService
                .upload(
                  dars = dars.map(UploadDarData(_, Some("uploaded-via-ledger-api"), None)),
                  submissionIdO = Some(submissionId),
                  vettingInfo = psidO.map(_ -> synchronizeVettingOnSynchronizer),
                )
                .onShutdown(Left(GrpcErrors.AbortedDueToShutdown.Error()))
                .leftMap(err => SubmissionResult.SynchronousError(err.asGrpcStatus))
            )
            .map(_ => SubmissionResult.Acknowledged)

        EitherTUtil.toFuture(resultET.leftMap(_.exception))
      }
    }

  private def autoDetectSynchronizer(
      synchronizerIdO: Option[SynchronizerId]
  )(implicit
      traceContext: TraceContext
  ): Either[SubmissionResult.SynchronousError, PhysicalSynchronizerId] =
    synchronizerIdO match {
      case Some(desiredSynchronizerId) =>
        readyConnectedSynchronizerById(desiredSynchronizerId) match {
          case Some(connected) => Right(connected.psid)
          case None =>
            Left(
              SubmissionResult.SynchronousError(
                CantonPackageServiceError.NotConnectedToSynchronizer
                  .Error(
                    desiredSynchronizerId.toProtoPrimitive
                  )
                  .asGoogleGrpcStatus
              )
            )
        }
      case None =>
        // all packages should be vetted, but no synchronizer was specified, therefore automatically
        // detect a single connected synchronizer
        readySynchronizers.valuesIterator.map { case (psid, _submissionReady) =>
          psid
        }.toSeq match {
          case Seq(singleSynchronizer) => Right(singleSynchronizer)
          case synchronizers =>
            Left(
              SubmissionResult.SynchronousError(
                CantonPackageServiceError.CannotAutodetectSynchronizer
                  .Failure(
                    synchronizers.map(_.logical)
                  )
                  .asGoogleGrpcStatus
              )
            )

        }
    }

  override def validateDar(
      dar: ByteString,
      darName: String,
      synchronizerId: Option[SynchronizerId],
  )(implicit
      traceContext: TraceContext
  ): Future[SubmissionResult] =
    withSpan("CantonSyncService.validateDar") { implicit traceContext => _ =>
      if (!isActive()) {
        logger.debug(s"Rejecting DAR validation request on passive replica.")
        Future.successful(SyncServiceError.Synchronous.PassiveNode)
      } else {
        autoDetectSynchronizer(synchronizerId) match {
          case Left(err) => Future(err)
          case Right(psid) =>
            packageService
              .validateDar(dar, darName, psid)
              .map(_ => SubmissionResult.Acknowledged)
              .onShutdown(Left(GrpcErrors.AbortedDueToShutdown.Error()))
              .valueOr(err => SubmissionResult.SynchronousError(err.asGrpcStatus))
        }
      }
    }

  override def updateVettedPackages(
      opts: UpdateVettedPackagesOpts
  )(implicit
      traceContext: TraceContext
  ): Future[(Option[EnrichedVettedPackages], Option[EnrichedVettedPackages])] =
    EitherTUtil.toFuture(
      EitherT
        .fromEither[Future](autoDetectSynchronizer(opts.synchronizerIdO).leftMap(_.exception))
        .flatMap(synchronizerId =>
          packageService
            .updateVettedPackages(opts, synchronizerId, synchronizeVettingOnSynchronizer)
            .failOnShutdownTo(GrpcErrors.AbortedDueToShutdown.Error().asGrpcError)
            .leftMap(_.asGrpcError)
        )
    )

  override def listVettedPackages(
      opts: ListVettedPackagesOpts
  )(implicit
      traceContext: TraceContext
  ): Future[VettedPackagesPage[EnrichedVettedPackages]] =
    EitherTUtil.toFuture(
      packageService
        .listVettedPackages(opts)
        .failOnShutdownTo(GrpcErrors.AbortedDueToShutdown.Error().asGrpcError)
        .leftMap(_.asGrpcError)
    )

  override def getLfArchive(packageId: PackageId)(implicit
      traceContext: TraceContext
  ): Future[Option[DamlLf.Archive]] =
    packageService
      .getLfArchive(packageId)
      .failOnShutdownTo(GrpcErrors.AbortedDueToShutdown.Error().asGrpcError)

  override def listLfPackages()(implicit
      traceContext: TraceContext
  ): Future[Seq[PackageDescription]] =
    packageService
      .listPackages()
      .failOnShutdownTo(GrpcErrors.AbortedDueToShutdown.Error().asGrpcError)

  def getPackageMetadataView: PackageMetadataView = packageService.getPackageMetadataView

  override def getPackageMetadataSnapshot(implicit
      errorLoggingContext: ErrorLoggingContext
  ): PackageMetadata = getPackageMetadataView.getSnapshot

  /** Returns the ready synchronizers this sync service is connected to. */
  def readySynchronizers: Map[SynchronizerAlias, (PhysicalSynchronizerId, SubmissionReady)] =
    connectionsManager.readySynchronizers

  /** Returns the synchronizers this sync service is configured with. */
  def registeredSynchronizers: Seq[StoredSynchronizerConnectionConfig] =
    synchronizerConnectionConfigStore.getAll()

  /** Returns the pure crypto operations used for the sync protocol */
  def pureCryptoApi: CryptoPureApi = syncCrypto.pureCrypto

  /** Lookup a time tracker for the given `synchronizer`. A time tracker will only be returned if
    * the synchronizer is registered and connected.
    */
  def lookupSynchronizerTimeTracker(
      synchronizer: Synchronizer
  ): Either[String, SynchronizerTimeTracker] =
    connectionsManager.lookupSynchronizerTimeTracker(synchronizer)

  def lookupTopologyClient(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyClientWithInit] =
    connectionsManager.lookupTopologyClient(psid)

  def lookupTopologyManager(psid: PhysicalSynchronizerId): Option[SynchronizerTopologyManager] =
    connectionsManager.lookupTopologyManager(psid)

  /** Adds a new synchronizer to the sync service's configuration.
    *
    * NOTE: Does not automatically connect the sync service to the new synchronizer.
    *
    * @param config
    *   The synchronizer configuration.
    * @param onboardingTransactions
    *   Optional topology transactions provided by the operator to be used for onboarding to the
    *   synchronizer. They are persisted as a pending operation and used when the actual onboarding
    *   happens (at handshake or at a subsequent connect/reconnect).
    * @return
    *   Error or unit.
    */
  def addSynchronizer(
      config: SynchronizerConnectionConfig,
      sequencerConnectionValidation: SequencerConnectionValidation,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    for {
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        onboardingTransactions
          .traverse_(validateOnboardingTransactions(config, _))
          .leftMap(err =>
            SyncServiceError.SynchronizerRegistration
              .Error(config.synchronizerAlias, err): SyncServiceError
          )
      )
      _ <- connectionsManager.validateSequencerConnection(config, sequencerConnectionValidation)
      configToStore = config.copy(disableAuthorizedStoreDispatching =
        config.disableAuthorizedStoreDispatching || onboardingTransactions.isDefined
      )
      _ <- EitherT
        .rightT[FutureUnlessShutdown, SyncServiceError](
          synchronizerConnectionConfigStore
            .getAllFor(config.synchronizerAlias)
            .fold(_ => Seq.empty[StoredSynchronizerConnectionConfig], _.forgetNE)
        )
        .flatMap { configs =>
          // A HardMigratingTarget config is the target of a migration that did not complete:
          // registering the target again updates it, so that the next migration attempt finds a
          // single config.
          val activeOrHardMigratingTargetForAlias = configs.filter(stored =>
            stored.status === SynchronizerConnectionConfigStore.Active ||
              stored.status === SynchronizerConnectionConfigStore.HardMigratingTarget
          )
          activeOrHardMigratingTargetForAlias match {
            case Seq() =>
              synchronizerConnectionConfigStore
                .put(
                  configToStore,
                  SynchronizerConnectionConfigStore.Active,
                  configuredPsid = UnknownPhysicalSynchronizerId,
                  synchronizerPredecessor = None,
                )
                .leftMap(e =>
                  SyncServiceError.SynchronizerRegistration
                    .Error(config.synchronizerAlias, e.message): SyncServiceError
                )

            case Seq(storedConfig) =>
              EitherT
                .fromEither[FutureUnlessShutdown](
                  configToStore
                    .subsumeMerge(storedConfig.config)
                    .leftMap(err =>
                      SyncServiceError.SynchronizerRegistration
                        .Error(config.synchronizerAlias, err): SyncServiceError
                    )
                )
                .flatMap(
                  synchronizerConnectionConfigStore
                    .replace(storedConfig.configuredPsid, _)
                    .leftMap(err =>
                      SyncServiceError.SynchronizerRegistration
                        .Error(config.synchronizerAlias, err.message): SyncServiceError
                    )
                )

            case many =>
              EitherT.leftT[FutureUnlessShutdown, Unit](
                SyncServiceError.SynchronizerRegistration
                  .Error(
                    config.synchronizerAlias,
                    s"Unexpectedly found several active connections for alias: ${many.map(_.configuredPsid)}",
                  ): SyncServiceError
              )
          }
        }
      _ <- onboardingTransactions.fold(EitherTUtil.unitUS[SyncServiceError])(
        persistOnboardingTransactions(config, _)
      )
    } yield ()

  private def persistOnboardingTransactions(
      config: SynchronizerConnectionConfig,
      transactions: NonEmpty[Seq[GenericSignedTopologyTransaction]],
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    for {
      synchronizerId <- EitherT.fromEither[FutureUnlessShutdown] {
        val synchronizerIds = transactions
          .map(_.mapping)
          .collect { case cert: SynchronizerTrustCertificate => cert.synchronizerId }
          .distinct
        synchronizerIds match {
          case Seq(single) => Right(single)
          case Seq() =>
            Left(
              SyncServiceError.SynchronizerRegistration
                .Error(
                  config.synchronizerAlias,
                  "Provided onboarding transactions do not contain a synchronizer trust certificate",
                ): SyncServiceError
            )
          case several =>
            Left(
              SyncServiceError.SynchronizerRegistration
                .Error(
                  config.synchronizerAlias,
                  s"Provided onboarding transactions target several synchronizers: ${several.mkString(", ")}",
                ): SyncServiceError
            )
        }
      }
      operation = PendingOnboardingTransactions(
        transactions.sortBy(TopologyStore.initialParticipantDispatchingOrder),
        ReleaseProtocolVersion(ProtocolVersion.latest),
      )
        .toPendingOperation(synchronizerId, config.synchronizerAlias)
      _ <- pendingOnboardingTransactionsStore
        .insert(operation)
        .leftFlatMap { _ =>
          logger.info(
            s"Overwriting the onboarding transactions for ${config.synchronizerAlias} with the newly provided ones"
          )
          EitherT.right[SyncServiceError](
            pendingOnboardingTransactionsStore.updateOperation(
              operation.operation,
              synchronizerId,
              operation.name,
              operation.key,
            )
          )
        }
    } yield ()

  /** Validates onboarding transactions provided at registration, so that obviously unusable
    * transactions are rejected before being persisted. Only cheap, local checks are performed here;
    * signatures and authorization are validated by the synchronizer at onboarding, and the protocol
    * version is validated at connect (when the synchronizer's protocol version is known).
    */
  private def validateOnboardingTransactions(
      config: SynchronizerConnectionConfig,
      transactions: NonEmpty[Seq[GenericSignedTopologyTransaction]],
  ): Either[String, Unit] = {
    val trustCertificates = transactions.map(_.mapping).collect {
      case cert: SynchronizerTrustCertificate => cert
    }

    for {
      _ <- TopologyStore.validateInitialParticipantDispatchingTransactions(
        participantId,
        transactions.forgetNE,
      )
      _ <- trustCertificates.traverse_ { cert =>
        for {
          _ <- Either.cond(
            cert.participantId === participantId,
            (),
            s"Provided synchronizer trust certificate is for participant ${cert.participantId} instead of $participantId",
          )
          _ <- Either.cond(
            config.psid.forall(_.logical === cert.synchronizerId),
            (),
            s"Provided synchronizer trust certificate is for synchronizer ${cert.synchronizerId} which does not match the configured ${config.psid
                .map(_.logical)}",
          )
        } yield ()
      }
    } yield ()
  }

  /** Modifies the settings of an active synchronizer connection
    *
    * @param psidO
    *   If empty, the request will update the single active connection for the alias in `config`
    *   NOTE: This does not automatically reconnect to the synchronizer.
    */
  def modifySynchronizer(
      psidO: Option[PhysicalSynchronizerId],
      config: SynchronizerConnectionConfig,
      sequencerConnectionValidation: SequencerConnectionValidation,
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    for {
      _ <- connectionsManager.validateSequencerConnection(config, sequencerConnectionValidation)

      connectionIdToUpdateE = psidO match {
        case Some(psid) =>
          for {
            configForPsid <- synchronizerConnectionConfigStore
              .get(psid)
              .leftMap(_ =>
                SyncServiceError.SyncServiceUnknownSynchronizer.UnknownPhysicalSynchronizerId(psid)
              )
            _ <- Either.cond(
              configForPsid.status === Active,
              (),
              SyncServiceError.SyncServiceSynchronizerIsNotActive.Error(
                configForPsid.config.synchronizerAlias,
                Seq(configForPsid.configuredPsid -> configForPsid.status),
                operation = "modify synchronizer",
              ),
            )
          } yield KnownPhysicalSynchronizerId(psid)
        case None =>
          synchronizerConnectionConfigStore
            .getActive(config.synchronizerAlias)
            .map(_.configuredPsid)
            .leftMap(err =>
              SyncServiceError.SyncServiceAliasResolution
                .Error(config.synchronizerAlias, err.message)
            )
      }
      connectionIdToUpdate <- EitherT.fromEither[FutureUnlessShutdown](connectionIdToUpdateE)

      storedDisableAuthorizedStoreDispatching = synchronizerConnectionConfigStore
        .get(config.synchronizerAlias, connectionIdToUpdate)
        .exists(_.config.disableAuthorizedStoreDispatching)
      _ <- synchronizerConnectionConfigStore
        .replace(
          connectionIdToUpdate,
          config.copy(disableAuthorizedStoreDispatching =
            config.disableAuthorizedStoreDispatching || storedDisableAuthorizedStoreDispatching
          ),
        )
        .leftMap(_ =>
          SyncServiceError.SyncServiceUnknownSynchronizer
            .Error(config.synchronizerAlias): SyncServiceError
        )

      // If successor exists, will ensure that connections are updated (e.g., if sequencers are added or removed)
      _ <- EitherT.liftF(
        connectionIdToUpdate.toOption
          .flatMap(connectedSynchronizersLookup.get)
          .traverse_(_.sequencerConnectionListener.checkAndCreateSynchronizerConfig())
      )
    } yield ()

  /** Migrates contracts from a source synchronizer to target synchronizer by re-associating them in
    * the participant's persistent store. Prune some of the synchronizer stores after the migration.
    *
    * The migration only starts when certain preconditions are fulfilled:
    *   - the participant is disconnected from the source and target synchronizer
    *   - there are neither in-flight submissions nor dirty requests
    *
    * You can force the migration in case of in-flight transactions but it may lead to a ledger
    * fork. Consider:
    *   - Transaction involving participants P1 and P2 that create a contract c
    *   - P1 migrates (D1 -> D2) when processing is done, P2 when it is in-flight
    *   - Final state:
    *     - P1 has the contract on D2 (it was created and migrated)
    *     - P2 does have the contract because it will not process the mediator verdict
    *
    * Instead of forcing a migration when there are in-flight transactions reconnect all
    * participants to the source synchronizer, halt activity and let the in-flight transactions
    * complete or time out.
    *
    * Using the force flag should be a last resort, that is for disaster recovery when the source
    * synchronizer is unrecoverable.
    */
  def migrateSynchronizer(
      source: Source[SynchronizerAlias],
      target: Target[SynchronizerConnectionConfig],
      force: Boolean,
      forceRepairWhenTopologyTransactionAtLedgerEnd: Boolean,
      commitmentProcessorManager: AcsCommitmentProcessorManager,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] = {
    def allSynchronizersMustBeOffline(): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
      connectedSynchronizersLookup.snapshot.values
        .map(
          _.synchronizerHandle.synchronizerAlias
        )
        .toList match {
        case Nil =>
          EitherT.rightT[FutureUnlessShutdown, SyncServiceError](())

        case aliases =>
          EitherT.leftT[FutureUnlessShutdown, Unit](
            SyncServiceError.SyncServiceSynchronizersMustBeOffline.Error(aliases)
          )
      }
    for {
      _ <- allSynchronizersMustBeOffline()

      targetPsid <- migrationService.isSynchronizerMigrationPossible(
        source,
        target,
        force = force,
      )

      _ <-
        connectionsManager.connectQueue.executeEUS(
          implicit executionHandle =>
            migrationService
              .migrateSynchronizer(
                source,
                target,
                targetPsid,
                forceRepairWhenTopologyTransactionAtLedgerEnd,
                commitmentProcessorManager,
                prepareSynchronizerConnectionForMigration(_),
              )
              .leftMap[SyncServiceError](
                SyncServiceError
                  .SyncServiceMigrationError(source, target.map(_.synchronizerAlias), _)
              ),
          s"migrate-synchronizer-$source-$target",
        )

      _ <- purgeDeactivatedSynchronizer(source.unwrap)
    } yield ()
  }

  def getPsid(config: SynchronizerConnectionConfig)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] =
    connectionsManager.getPsid(config)

  @VisibleForTesting
  def performLsu(
      currentPsid: PhysicalSynchronizerId,
      synchronizerSuccessor: SynchronizerSuccessor,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    connectionsManager.performLsu(currentPsid, synchronizerSuccessor)

  /** Complete unfinished LSUs.
    *
    * An LSU from psid1 to psid2 is unfinished if:
    *   - psid2 is the successor of psid1
    *   - Connection to psid1 is marked as LsuSource
    *   - Connection to psid2 is marked as LsuTarget
    *
    * Such unfinished LSUs need to be finished "manually" because the normal flow is triggered by a
    * connection to the synchronizer. However, `LsuSource` state marks the connection as inactive,
    * thus preventing further connections.
    *
    * Other interrupted states (e.g., missing targets or active sources) are not covered here, as
    * they are resolved automatically during node startup or via manual admin retries.
    */
  def finishLSUs()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    // psid -> successor for all successors that are a LsuTarget
    val psidToSuccessor: Map[PhysicalSynchronizerId, PhysicalSynchronizerId] =
      synchronizerConnectionConfigStore
        .getAll()
        .mapFilter { connection =>
          if (connection.status === SynchronizerConnectionConfigStore.LsuTarget) {
            (connection.predecessor, connection.configuredPsid.toOption).mapN {
              case (predecessor, psid) =>
                predecessor.psid -> psid
            }
          } else None
        }
        .toMap

    val unfinishedLsus = synchronizerConnectionConfigStore.getAll().mapFilter { connectionConfig =>
      if (connectionConfig.status === SynchronizerConnectionConfigStore.LsuSource) {
        connectionConfig.configuredPsid.toOption.flatMap { currentPsid =>
          psidToSuccessor
            .get(currentPsid)
            .map(successorPsid =>
              FinishAutomaticLsuRequest(
                connectionConfig.config.synchronizerAlias,
                currentPsid = currentPsid,
                successorPsid = successorPsid,
              )
            )
        }
      } else None
    }

    logger.info(s"Found unfinished LSUs: $unfinishedLsus")

    MonadUtil.sequentialTraverse_(unfinishedLsus) { finishLsuRequest =>
      val upgrader = new FinishAutomaticLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore,
        ledgerApiIndexer,
        connectionsManager.connectQueue,
        connectionsManager.connectedSynchronizers,
        connectSynchronizer = tc =>
          connectionsManager.connectSynchronizer(
            finishLsuRequest.alias,
            keepRetrying = true,
            connectSynchronizer = ConnectSynchronizer.Connect,
            /*
            After LSU, the likelihood of a failure of the first connection attempt is higher than
            with normal connects. Sequencers might not be ready yet and/or be hammered with requests.
            Hence, we decrease the level from WARN to INFO.
             */
            logLevelFailureInitialAttempt = Level.INFO,
            onboardingTransactions = None,
          )(tc),
        disconnectSynchronizer = disconnectSynchronizer(finishLsuRequest.alias)(_),
        metrics,
        pendingLsuOperationsStore,
        parameters.lsuConfig,
        loggerFactory.append("lsu", finishLsuRequest.successorPsid.suffix),
      )(finishLsuRequest)

      upgrader.finishUpgradeWithoutChecks()
    }
  }

  /** All pending LSU operations (handshake and/or topology copy) are resumed. They are done in
    * parallel, and we don't wait on the result.
    */
  def attemptPendingLsuOperations()(implicit traceContext: TraceContext): Unit = {
    val resF: FutureUnlessShutdown[Unit] = pendingLsuOperationsStore
      .getAll(PendingLsuOperation.operationName)
      .map(_.foreach { pendingOperation =>
        EitherTUtil.doNotAwaitUS(
          connectionsManager.resumePendingLsuOperation(pendingOperation),
          message =
            s"Failed to perform pending LSU operation for ${pendingOperation.operation.successorPsid}",
        )
      })

    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      future = resF,
      failureMessage = "Failed to get the list of pending LSU operations",
    )
  }

  /** Get the values of the LSU metrics to be set after a restart. Splitting the computation and
    * setting the metrics allows for easier testing
    */
  def getLsuStatusMetrics()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Set[
    (OpaquePhysicalSynchronizerId, NonNegativeInt)
  ]] = {
    import ParticipantMetrics.LsuStatus.*

    val topologyLookup = new TopologyLookup(
      clock = clock,
      topologyConfig = parameters.topologyConfig,
      timeouts = timeouts,
      futureSupervisor = futureSupervisor,
      topologyManagerO = lookupTopologyManager,
      psidLookup = activePsidLookup,
      topologyClientO = lookupTopologyClient,
      syncPersistentStateO = syncPersistentStateManager.get,
      cleanSynchronizerRecordTime = lsid =>
        ledgerApiIndexer
          .asEval(TraceContext.empty)
          .value
          .ledgerApiStore
          .cleanSynchronizerIndex(lsid)
          .map(_.recordTime),
      loggerFactory = loggerFactory,
    )

    def getLsuAnnounced(
        state: SyncPersistentState
    ): EitherT[FutureUnlessShutdown, String, Option[SynchronizerSuccessor]] = for {
      snapshot <- topologyLookup
        .maybeOfflineApproximateSnapshot(state.psid)
        .leftMap(err => s"Unable to get topology snapshot for ${state.psid}: $err")

      announcedLsu <- EitherT.liftF(snapshot.announcedLsu())
    } yield announcedLsu.map { case (successor, _) => successor }

    def getSequencerSuccessorsKnown(successorPsid: PhysicalSynchronizerId): Option[NonNegativeInt] =
      synchronizerConnectionConfigStore
        .get(successorPsid)
        .fold(_ => None, _ => Some(SequencerSuccessorsKnown))

    def getHandshakeDone(successorPsid: PhysicalSynchronizerId): Option[NonNegativeInt] =
      syncPersistentStateManager
        .get(successorPsid)
        .map(_ => HandshakeDone)

    def getLocalCopyDone(successorPsid: PhysicalSynchronizerId): Option[NonNegativeInt] =
      syncPersistentStateManager
        .get(successorPsid)
        .flatMap(state =>
          Option.when(state.connectivityStatusStore.isTopologyInitialized)(LocalCopyDone)
        )

    def isLsuDone(successorPsid: PhysicalSynchronizerId): Option[NonNegativeInt] =
      synchronizerConnectionConfigStore
        .get(successorPsid)
        .fold(
          _ => None,
          config =>
            Option.when(
              config.status.isActive || config.status === SynchronizerConnectionConfigStore.LsuSource
            )(LsuDone),
        )

    def getAllLsuStatuses()
        : EitherT[FutureUnlessShutdown, String, Seq[(PhysicalSynchronizerId, NonNegativeInt)]] =
      MonadUtil
        .parTraverseFilterWithLimit(parameters.batchingConfig.parallelism)(
          syncPersistentStateManager.getAll.values.toSeq
        ) { persistentState =>
          getLsuAnnounced(persistentState).map {
            _.flatMap { successor =>
              successor.psid.parseAsPhysical() match {
                case Left(err) =>
                  logger.warn(OpaquePhysicalSynchronizerId.unparseablePSIdMessage(successor, err))
                  None
                case Right(successorPsid) =>
                  val lsuStatus = Seq(
                    getSequencerSuccessorsKnown(successorPsid),
                    getHandshakeDone(successorPsid),
                    getLocalCopyDone(successorPsid),
                    isLsuDone(successorPsid),
                  ).maxOption.flatten.getOrElse(LsuAnnounced)

                  Some((successorPsid, lsuStatus))
              }
            }
          }
        }

    getAllLsuStatuses()
      .map { allLsuStatuses =>
        /*
          We don't want to support report metrics for old LSUs.
          Steps:
          - Group by lsid
          - Sort statuses by psid for each lsid
          - Keep the last two entries only if they are not both LSU done and the last one otherwise
         */
        allLsuStatuses
          .groupBy { case (psid, _) => psid.logical }
          .values
          .view
          .map(_.sortBy { case (psid, _) =>
            psid
          }(implicitly[Ordering[PhysicalSynchronizerId]].reverse))
          .map(_.take(2))
          .flatMap { lsuStatuses =>
            val allDone = lsuStatuses.forall { case (_, status) =>
              status === ParticipantMetrics.LsuStatus.LsuDone
            }

            lsuStatuses.take(if (allDone) 1 else 2).toSet
          }
          .map { case (psid, lsuStatus) =>
            (psid.opaque, lsuStatus)
          }
          .toSet
      }
  }

  /** Set the values for the LSU status metrics after a restart.
    */
  def setLsuStatusMetrics()(implicit traceContext: TraceContext): Unit = {
    val resET = getLsuStatusMetrics().map(_.foreach { case (psid, lsuStatus) =>
      metrics.setLsuStatus(lsuStatus, psid)
    })

    EitherTUtil.doNotAwaitUS(resET, s"Set LSU metrics")
  }

  /* Verify that specified synchronizer has inactive status and prune synchronizer stores.
   */
  def purgeDeactivatedSynchronizer(synchronizerAlias: SynchronizerAlias)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    for {
      synchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        aliasManager
          .synchronizerIdForAlias(synchronizerAlias)
          .toRight(SyncServiceError.SyncServiceUnknownSynchronizer.Error(synchronizerAlias))
      )
      _ = logger.info(
        s"Purging deactivated synchronizer with alias $synchronizerAlias with synchronizer id $synchronizerId"
      )
      _ <-
        pruningProcessor
          .purgeInactiveSynchronizer(synchronizerId)
          .transform(
            pruningErrorToCantonError(_).leftMap(
              SyncServicePurgeSynchronizerError(synchronizerAlias, _): SyncServiceError
            )
          )
    } yield ()

  /** Deletes the connection config of a synchronizer.
    *
    * With `unregister`, it also removes the physical synchronizer id from the registered
    * synchronizers, so that its stores are not loaded again on restart and pruning no longer
    * considers it. The participant must then be disconnected from the synchronizer. The config may
    * already be gone (e.g. deleted earlier without `unregister`), as long as the physical
    * synchronizer id is still registered.
    */
  def deleteSynchronizerConnectionConfig(psid: PhysicalSynchronizerId, unregister: Boolean)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    if (unregister) deleteConfigAndUnregister(psid)
    else
      synchronizerConnectionConfigStore
        .delete(psid)
        .leftMap(err =>
          SyncServiceError.SyncServiceUnknownSynchronizer.UnknownPhysicalSynchronizerId(err.id)
        )
        .leftWiden[SyncServiceError]

  private def deleteConfigAndUnregister(psid: PhysicalSynchronizerId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    // Run on the connect queue, so that a concurrent (re)connect cannot register the synchronizer
    // again between the "disconnected" check and the deletes.
    connectionsManager.connectQueue.executeEUS(
      _ => {
        val configO = synchronizerConnectionConfigStore.get(psid).toOption
        val aliasO = configO
          .map(_.config.synchronizerAlias)
          .orElse(
            Option
              .when(aliasManager.physicalSynchronizerIds.contains(psid))(
                aliasManager.aliasForSynchronizerId(psid.logical)
              )
              .flatten
          )
        for {
          alias <- EitherT.fromOption[FutureUnlessShutdown](
            aliasO,
            SyncServiceError.SyncServiceUnknownSynchronizer.UnknownPhysicalSynchronizerId(
              psid
            ): SyncServiceError,
          )
          _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
            !connectedSynchronizersLookup.isConnected(psid),
            SyncServiceError.SyncServiceSynchronizersMustBeOffline.Error(
              Seq(alias)
            ): SyncServiceError,
          )
          // Remove the mapping first: it is idempotent, so a failed config deletion can be retried.
          _ <- EitherT.right[SyncServiceError](aliasManager.removeMapping(psid))
          _ <- configO.traverse_(_ =>
            synchronizerConnectionConfigStore
              .delete(psid)
              .leftMap(err =>
                SyncServiceError.SyncServiceUnknownSynchronizer.UnknownPhysicalSynchronizerId(
                  err.id
                ): SyncServiceError
              )
          )
        } yield ()
      },
      s"delete-synchronizer-connection-config-$psid",
    )

  /** Reconnect configured synchronizers
    *
    * @param ignoreFailures
    *   If true, a failure will not interrupt reconnects
    * @param isTriggeredManually
    *   True if the call of this method is triggered by an explicit call to the connectivity
    *   service, false if the call of this method is triggered by a node restart or transition to
    *   active
    *
    * @param mustBeActive
    *   If true, only executes if the instance is active
    * @return
    *   The list of connected synchronizers
    */
  def reconnectSynchronizers(
      ignoreFailures: Boolean,
      isTriggeredManually: Boolean,
      mustBeActive: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Seq[SynchronizerAlias]] =
    connectionsManager.reconnectSynchronizers(ignoreFailures, isTriggeredManually, mustBeActive)

  /** Connect the sync service to the given synchronizer. This method makes sure there can only be
    * one connection in progress at a time.
    */
  def connectSynchronizer(
      synchronizerAlias: SynchronizerAlias,
      keepRetrying: Boolean,
      connectSynchronizer: ConnectSynchronizer,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[PhysicalSynchronizerId]] =
    connectionsManager.connectSynchronizer(
      synchronizerAlias,
      keepRetrying,
      connectSynchronizer,
      onboardingTransactions = onboardingTransactions,
    )

  /** Get the synchronizer connection corresponding to the alias. Fail if no connection can be
    * found. If more than one connection is found, takes the highest one.
    *
    * @param synchronizerAlias
    *   Synchronizer alias
    * @param onlyActive
    *   Restrict connection to active ones (default).
    */
  def getSynchronizerConnectionConfigForAlias(
      synchronizerAlias: SynchronizerAlias,
      onlyActive: Boolean,
      operation: String,
  )(implicit
      traceContext: TraceContext
  ): Either[SyncServiceError, StoredSynchronizerConnectionConfig] =
    connectionsManager.getSynchronizerConnectionConfigForAlias(
      synchronizerAlias,
      onlyActive = onlyActive,
      operation = operation,
    )

  /** Perform a handshake with the given synchronizer. Does only the static (protocol version,
    * crypto schemes) unlike `performHandshake` above. In particular: does not download the
    * topology.
    *
    * @param psid
    *   the physical synchronizer id of the synchronizer.
    * @param isLsu
    *   True if the handshake is part of LSU
    */
  def performPureHandshake(
      psid: PhysicalSynchronizerId,
      isLsu: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    connectionsManager.performPureHandshake(psid, isLsu = isLsu).map(_ => ())

  /** Disconnect the given synchronizer from the sync service. */
  def disconnectSynchronizer(
      synchronizerAlias: SynchronizerAlias
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    connectionsManager.disconnectSynchronizer(synchronizerAlias)

  def performLateLsu(
      request: LateLsuRequest
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    connectionsManager.performLateLsu(request)

  def performManualLsu(
      request: ManualLsuRequest
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    connectionsManager.performManualLsu(request)

  def logout(synchronizerAlias: SynchronizerAlias)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Status, Unit] = connectionsManager.logout(synchronizerAlias)

  /** Disconnect from all connected synchronizers. */
  def disconnectSynchronizers()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    connectionsManager.disconnectSynchronizers()

  /** prepares a synchronizer connection for migration: connect and wait until the topology state
    * has been pushed so we don't deploy against an empty synchronizer
    */
  private def prepareSynchronizerConnectionForMigration(
      aliasT: Traced[SynchronizerAlias]
  )(implicit
      executionHandle: connectionsManager.connectQueue.ExecutionHandle
  ): EitherT[FutureUnlessShutdown, SynchronizerMigrationError, Unit] = aliasT.withTraceContext {
    implicit tx => alias =>
      logger.debug(s"Preparing connection to $alias for migration")
      (for {
        psid <-
          connectionsManager.performSynchronizerConnectionOrHandshake(
            alias,
            ConnectSynchronizer.Connect,
            skipStatusCheck = true,
            onboardingTransactions = None,
          )

        success <- identityPusher
          .awaitIdle(psid, timeouts.unbounded.unwrap)
          .leftMap(reg => SyncServiceError.SyncServiceFailedSynchronizerConnection(alias, reg))
        // now, tick the synchronizer so we can be sure to have a tick that includes the topology changes
        syncService <- EitherT.fromEither[FutureUnlessShutdown](
          connectedSynchronizerForAlias(alias).toRight(
            SyncServiceError.SyncServiceUnknownSynchronizer.Error(alias)
          )
        )
        tick = syncService.topologyClient.approximateTimestamp
        _ = logger.debug(s"Awaiting tick at $tick from $alias for migration")
        _ <- EitherT.right(
          FutureUnlessShutdown.outcomeF(
            syncService.timeTracker.awaitTick(tick).getOrElse(Future.unit)
          )
        )
        _ <- repairService
          .awaitCleanSequencerTimestamp(syncService.psid.logical, tick)
          .leftMap(err =>
            SyncServiceError.SyncServiceInternalError.CleanHeadAwaitFailed(alias, tick, err)
          )
        _ = logger.debug(
          s"Received timestamp from $alias for migration and advanced clean-head to it"
        )
        _ <- EitherT.fromEither[FutureUnlessShutdown](
          connectionsManager.performSynchronizerDisconnect(alias)
        )
      } yield success)
        .leftMap[SynchronizerMigrationError](err =>
          SynchronizerMigrationError.MigrationParentError(alias, err)
        )
        .flatMap { success =>
          EitherT.cond[FutureUnlessShutdown](
            success,
            (),
            SynchronizerMigrationError.InternalError.Generic(
              "Failed to successfully dispatch topology state to target synchronizer"
            ): SynchronizerMigrationError,
          )
        }
  }

  // Canton assumes that as long as the CantonSyncService is up we are "read"-healthy. We could consider lack
  // of storage readability as a way to be read-unhealthy, but as participants share the database backend with
  // the ledger-api-server and indexer, database-non-availability is already flagged upstream.
  override def currentHealth(): HealthStatus = HealthStatus.healthy

  // Write health requires the ability to transact, i.e. connectivity to at least one synchronizer and HA-activeness.
  def currentWriteHealth(): HealthStatus =
    connectionsManager.currentWriteHealth()

  def computeTotalLoad: Int = connectionsManager.computeTotalLoad

  def checkOverloaded(traceContext: TraceContext): Option[state.SubmissionResult] =
    connectionsManager.checkOverloaded(traceContext)

  def refreshCaches()(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    for {
      _ <- synchronizerConnectionConfigStore.refreshCache()
      _ <- aliasManager.refreshCache()
      _ <- resourceManagementService.refreshCache()
    } yield ()

  def clearCaches()(implicit traceContext: TraceContext): Unit =
    synchronizerConnectionConfigStore.clearCache()

  override def onClosed(): Unit = {
    val instances = Seq(
      migrationService,
      repairService,
      commitmentsService,
      pruningProcessor,
      syncCrypto,
      connectionsManager,
      LifeCycle.toCloseableOption(partyReplicationTriggersO),
      transactionRoutingProcessor,
      synchronizerRegistry,
      synchronizerConnectionConfigStore,
      pendingLsuOperationsStore,
      genericPendingOperationStore,
      syncPersistentStateManager,
      // As currently we stop the persistent state in here as a next step,
      // and as we need the indexer to terminate before the persistent state and after the sources which are pushing to the indexing queue(connected synchronizers, inFlightSubmissionTracker etc),
      // we need to terminate the indexer right here
      ledgerApiIndexer.currentAutoCloseable(),
      participantNodePersistentState.value,
    )

    LifeCycle.close(instances)(logger)
  }

  override def toString: String = s"CantonSyncService($participantId)"

  override def submitReassignment(
      submitter: Party,
      userId: Ref.UserId,
      commandId: Ref.CommandId,
      submissionId: Option[SubmissionId],
      workflowId: Option[Ref.WorkflowId],
      reassignmentCommands: Seq[ReassignmentCommand],
      accountId: Option[AccountId],
  )(implicit
      traceContext: TraceContext
  ): Future[SubmissionResult] = {
    withSpan("CantonSyncService.submitReassignment") { implicit traceContext => span =>
      span.setAttribute("command_id", commandId)
      logger.debug(s"Received submit-reassignment $commandId from ledger-api server")

      val accounting = SubmissionAccounting.forSubmitter(
        accountId = accountId,
        actAs = Set(submitter),
        adminParty = participantId.adminParty.toLf,
      )

      /* @param synchronizer For unassignment this should be the source synchronizer, for assignment this is the target synchronizer
       */
      def doReassignment[E <: ReassignmentProcessorError, T](
          psid: PhysicalSynchronizerId
      )(
          reassign: (
              ConnectedSynchronizer,
              TopologySnapshot,
          ) => EitherT[FutureUnlessShutdown, E, FutureUnlessShutdown[T]]
      )(implicit traceContext: TraceContext): Future[SubmissionResult] = {
        for {
          connectedSynchronizer <- EitherT.fromOption[Future](
            readyConnectedSynchronizerById(psid.logical),
            ifNone = RequestValidationErrors.InvalidArgument
              .Reject(s"Synchronizer id not found: $psid"): RpcError,
          )
          topologyClient <- EitherT.fromOption[Future](
            syncCrypto.ips.forSynchronizer(psid),
            ifNone = RequestValidationErrors.InvalidArgument
              .Reject(s"Synchronizer id not found: $psid"): RpcError,
          )
          topologySnapshot <- EitherT(
            topologyClient.currentSnapshotApproximation
              .map(Right(_))
              .onShutdown(
                Left(GrpcErrors.AbortedDueToShutdown.Error())
              )
          )
          _ <- checkAccountSynchronizerPermissions(
            accounting,
            Set(psid),
            _ => Right(topologySnapshot),
          )
            .onShutdown(Left(GrpcErrors.AbortedDueToShutdown.Error()))
          _ <- reassign(connectedSynchronizer, topologySnapshot)
            .leftMap {
              case ProtocolProcessor.TrafficEnforcementRejection(reason) => reason
              case rpcError: RpcError =>
                // Pass Canton errors (like PartyCurrentlyOnboarding) straight through
                rpcError
              case error =>
                // Fallback for older ReassignmentProcessorErrors, to be addressed by:
                // TODO(#13240): Improve reassignment-submission Ledger API errors
                RequestValidationErrors.InvalidArgument.Reject(error.message): RpcError
            }
            .semiflatMap(Predef.identity)
            .onShutdown(Left(GrpcErrors.AbortedDueToShutdown.Error()))
        } yield SubmissionResult.Acknowledged
      }
        .leftMap(error => SubmissionResult.SynchronousError(error.asGrpcStatus))
        .merge

      def lookupPsid(
          synchronizerId: SynchronizerId
      ): Either[RequestValidationErrors.InvalidArgument.Reject, PhysicalSynchronizerId] =
        connectedSynchronizersLookup
          .psidFor(synchronizerId)
          .toRight(
            RequestValidationErrors.InvalidArgument
              .Reject(s"Unable to resolve $synchronizerId to a connected physical synchronizer id")
          )

      def lookupAndCheckPsids(
          source: Source[SynchronizerId],
          target: Target[SynchronizerId],
          hasPkgValidationOverrides: Boolean,
      ): Either[
        RequestValidationErrors.InvalidArgument.Reject,
        (Source[PhysicalSynchronizerId], Target[PhysicalSynchronizerId]),
      ] = for {
        sourcePsid <- lookupPsid(source.unwrap).map(Source(_))
        targetPsid <- lookupPsid(target.unwrap).map(Target(_))
        _ <- Either.cond(
          !hasPkgValidationOverrides || (sourcePsid.unwrap.protocolVersion > ProtocolVersion.v36 && targetPsid.unwrap.protocolVersion > ProtocolVersion.v36),
          (),
          RequestValidationErrors.InvalidArgument
            .Reject(
              s"Can only use validation package overrides when both source and target synchronizers are running protocol version ${ProtocolVersion.v37} or later. Source: ${sourcePsid.unwrap.protocolVersion}, Target: ${targetPsid.unwrap.protocolVersion}"
            ),
        )
      } yield (sourcePsid, targetPsid)

      ReassignmentCommandsBatch.create(reassignmentCommands) match {
        case Right(unassigns: ReassignmentCommandsBatch.Unassignments) =>
          lookupAndCheckPsids(
            unassigns.source,
            unassigns.target,
            unassigns.hasPkgValidationOverrides,
          ) match {
            case Right((sourcePsid, targetPsid)) =>
              doReassignment(
                psid = sourcePsid.unwrap
              ) { case (sourceSynchronizer, sourceTopology) =>
                sourceSynchronizer.submitManualUnassignments(
                  submissionInfo = ReassignmentSubmissionInfo(
                    submitter = submitter,
                    userId = userId,
                    submittingParticipant = participantId,
                    commandId = commandId,
                    submissionId = submissionId,
                    workflowId = workflowId,
                    origin = ReassignmentOrigin.Manual,
                  ),
                  contractIds = unassigns.contractIds,
                  targetSynchronizer = targetPsid,
                  sourceTopology = Source(sourceTopology),
                  overrideSourceValidationPkgIds = unassigns.overrideSourceValidationPkgIds,
                  overrideTargetValidationPkgIds = unassigns.overrideTargetValidationPkgIds,
                  accounting = accounting,
                )
              }

            case Left(err) => Future.failed(err.asGrpcError)
          }

        case Right(assigns: ReassignmentCommandsBatch.Assignments) =>
          lookupPsid(assigns.target.unwrap) match {
            case Right(targetPsid) =>
              doReassignment(
                psid = targetPsid
              ) { case (targetSynchronizer, targetTopology) =>
                targetSynchronizer.submitAssignments(
                  submissionInfo = ReassignmentSubmissionInfo(
                    submitter = submitter,
                    userId = userId,
                    submittingParticipant = participantId,
                    commandId = commandId,
                    submissionId = submissionId,
                    workflowId = workflowId,
                    origin = ReassignmentOrigin.Manual,
                  ),
                  reassignmentId = assigns.reassignmentId,
                  targetTopology = Target(targetTopology),
                  accounting = accounting,
                )
              }
            case Left(err) => Future.failed(err.asGrpcError)
          }
        case Left(invalidBatch) =>
          Future.failed(
            RequestValidationErrors.InvalidArgument
              .Reject(s"The batch of reassignment commands was invalid: ${invalidBatch.error}")
              .asGrpcError
          )
      }
    }
  }

  override def getConnectedSynchronizers(
      request: SyncService.ConnectedSynchronizerRequest
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SyncService.ConnectedSynchronizerResponse] =
    connectionsManager.getConnectedSynchronizers(request)

  override def incompleteReassignmentOffsets(
      validAt: Offset,
      stakeholders: Set[LfPartyId],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Vector[Offset]] =
    MonadUtil
      .sequentialTraverse(
        syncPersistentStateManager.allKnownLsids
          .flatMap(syncPersistentStateManager.reassignmentStore)
          .toSeq
      )(
        _.findIncomplete(
          validAt = validAt,
          stakeholders = NonEmpty.from(stakeholders),
          limit = NonNegativeInt.maxValue,
        )
      )
      .map(
        _.flatten
          .map(_.reassignmentEventGlobalOffset.globalOffset)
          .toVector
      )

  override def selectRoutingSynchronizer(
      submitterInfo: SubmitterInfo,
      transaction: LfSubmittedTransaction,
      transactionMeta: TransactionMeta,
      disclosedContractIds: List[LfContractId],
      optSynchronizerId: Option[SynchronizerId],
      transactionUsedForExternalSigning: Boolean,
      synchronizerState: RoutingSynchronizerState,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TransactionError, SynchronizerRank] =
    if (synchronizerState.existsReadySynchronizer()) {
      // Capture the synchronizer state that should be used for the entire phase 1 of the transaction protocol
      transactionRoutingProcessor
        .selectRoutingSynchronizer(
          submitterInfo,
          transaction,
          synchronizerState,
          CantonTimestamp(transactionMeta.ledgerEffectiveTime),
          disclosedContractIds,
          optSynchronizerId,
          transactionUsedForExternalSigning,
        )
        .leftWiden[TransactionError]
    } else
      EitherT.leftT(
        SyncServiceInjectionError.NotConnectedToAnySynchronizer.Error()
      )

  override def computePartyVettingMap(
      submitters: Set[LfPartyId],
      informees: Set[LfPartyId],
      vettingValidityTimestamp: CantonTimestamp,
      prescribedSynchronizer: Option[SynchronizerId],
      routingSynchronizerState: RoutingSynchronizerState,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[PhysicalSynchronizerId, Map[LfPartyId, Set[LfPackageId]]]] =
    partyVettingMapComputation.computePartyVettingMap(
      submitters,
      informees,
      vettingValidityTimestamp,
      prescribedSynchronizer,
      routingSynchronizerState,
    )

  override def computeHighestRankedSynchronizerFromAdmissible(
      submitterInfo: SubmitterInfo,
      transaction: LfSubmittedTransaction,
      transactionMeta: TransactionMeta,
      admissibleSynchronizers: NonEmpty[Set[PhysicalSynchronizerId]],
      disclosedContractIds: List[LfContractId],
      routingSynchronizerState: RoutingSynchronizerState,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TransactionRoutingError, PhysicalSynchronizerId] =
    transactionRoutingProcessor
      .computeHighestRankedSynchronizerFromAdmissible(
        submitterInfo,
        transaction,
        transactionMeta,
        admissibleSynchronizers,
        disclosedContractIds,
        routingSynchronizerState,
      )

  override def getRoutingSynchronizerState(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[RoutingSynchronizerState] = {
    val syncCryptoPureApi: RoutingSynchronizerStateFactory.SyncCryptoPureApiLookup =
      (synchronizerId, staticSyncParameters) =>
        syncCrypto.forSynchronizer(synchronizerId, staticSyncParameters).map(_.pureCrypto)
    RoutingSynchronizerStateFactory
      .create(
        connectedSynchronizersLookup,
        participantNodePersistentState.value.contractStore,
        syncCryptoPureApi,
      )
      .map { routingState =>
        val connectedSynchronizers = routingState.connectedSynchronizers.keySet.mkString(", ")
        val topologySnapshotInfo = routingState.topologySnapshots.view
          .map { case (psid, loader) => s"$psid at ${loader.timestamp}" }
          .mkString(", ")

        logger.debug(
          show"Routing state contains connected synchronizers $connectedSynchronizers and topology $topologySnapshotInfo"
        )

        routingState
      }
  }

  override def estimateTrafficCost(
      synchronizerId: SynchronizerId,
      transaction: LfVersionedTransaction,
      transactionMeta: TransactionMeta,
      submitterInfo: SubmitterInfo,
      disclosedContracts: Map[LfContractId, LfFatContractInst],
      costHints: CostEstimationHints,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, SubmissionCostEstimation] =
    for {
      connectedSynchronizer <- EitherT.fromOption[FutureUnlessShutdown](
        connectedSynchronizersLookupContainer.get(synchronizerId),
        s"Node is not connected to $synchronizerId",
      )
      estimatedTrafficCost <- connectedSynchronizer.estimateTrafficCost(
        transaction,
        transactionMeta,
        submitterInfo,
        disclosedContracts,
        costHints,
      )
    } yield estimatedTrafficCost

  override def estimateReassignmentCosts(
      synchronizerRankTarget: SynchronizerRank,
      submitterInfo: SubmitterInfo,
      targetSynchronizer: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Seq[ReassignmentCostEstimation]] =
    if (synchronizerRankTarget.reassignments.isEmpty)
      EitherT.pure[FutureUnlessShutdown, String](Seq.empty)
    else {
      def sourceSynchronizerOf(
          source: PhysicalSynchronizerId
      ): EitherT[FutureUnlessShutdown, String, ConnectedSynchronizer] =
        EitherT.fromOption[FutureUnlessShutdown](
          connectedSynchronizersLookupContainer.get(source),
          s"Node is not connected to source synchronizer $source",
        )

      val batches = synchronizerRankTarget.reassignments.toSeq

      for {
        // Unbounded parallelism: one estimate per batch, as for the reassignments themselves.
        // The number of batches is not capped here.
        estimates <- MonadUtil.parTraverseUnbounded(
          batches
        ) { case ((submitter, source, stakeholders), cids) =>
          val contractIds = cids.toSeq
          for {
            sourceSynchronizer <- sourceSynchronizerOf(source)
            unassignmentCost <- sourceSynchronizer.estimateUnassignmentCost(
              submitter,
              contractIds,
              Target(targetSynchronizer),
              submitterInfo,
              stakeholders.signatories.toSeq,
            )
            (unassignmentRequestCost, unassignmentResponseCost) = unassignmentCost

            // Unbounded: the lookups must be issued concurrently so that the contract store's batch
            // aggregator can combine them into few DB queries. This holds for the default
            // `Batching` config; with `NoBatching`, each cache miss is its own store query. The
            // contracts of a batch are not capped here.
            // TODO(#39268): load the contracts of a batch with one bulk lookup.
            contracts <- MonadUtil.parTraverseUnbounded(contractIds) { cid =>
              sourceSynchronizer.ephemeral.contractLookup
                .lookup(cid)
                .toRight(s"Cannot find contract with id $cid")
            }

            targetConnected <- EitherT.fromOption[FutureUnlessShutdown](
              connectedSynchronizersLookupContainer.get(targetSynchronizer),
              s"Node is not connected to target synchronizer $targetSynchronizer",
            )

            assignmentCost <- targetConnected.estimateAssignmentCost(
              submitter,
              contracts,
              Source(sourceSynchronizer.psid),
              Source(sourceSynchronizer.topologyClient.headSnapshot),
              submitterInfo,
              stakeholders.signatories.toSeq,
            )

            (assignmentRequestCost, assignmentResponseCost) = assignmentCost
          } yield ReassignmentCostEstimation(
            sourceSynchronizerId = source,
            targetSynchronizerId = targetSynchronizer,
            contractIds = contractIds,
            unassignmentRequestCost = unassignmentRequestCost,
            unassignmentResponseCost = unassignmentResponseCost,
            assignmentRequestCost = assignmentRequestCost,
            assignmentResponseCost = assignmentResponseCost,
          )
        }
      } yield estimates
    }

  override def hashOps: HashOps = this.syncCrypto.pureCrypto

  override def randomOps: RandomOps = this.syncCrypto.pureCrypto

}

object CantonSyncService {

  def create(
      participantId: ParticipantId,
      synchronizerRegistry: SynchronizerRegistry,
      synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
      synchronizerAliasManager: SynchronizerAliasManager,
      participantNodePersistentState: Eval[ParticipantNodePersistentState],
      participantNodeEphemeralState: ParticipantNodeEphemeralState,
      syncPersistentStateManager: SyncPersistentStateManager,
      replicaManager: ParticipantReplicaManager,
      packageService: PackageService,
      identityPusher: ParticipantTopologyDispatcher,
      syncCrypto: SyncCryptoApiParticipantProvider,
      engine: Engine,
      commandProgressTracker: CommandProgressTracker,
      syncEphemeralStateFactory: SyncEphemeralStateFactory,
      storage: Storage,
      clock: Clock,
      resourceManagementService: ResourceManagementService,
      cantonParameterConfig: ParticipantNodeParameters,
      pruningProcessor: PruningProcessor,
      metrics: ParticipantMetrics,
      futureSupervisor: FutureSupervisor,
      loggerFactory: NamedLoggerFactory,
      testingConfig: TestingConfigInternal,
      ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
      connectedSynchronizersLookupContainer: ConnectedSynchronizersLookupContainer,
      triggerDeclarativeChange: () => Unit,
      trafficEnforcementBackendO: Option[Eval[TrafficEnforcementBackend]],
      externalCallValidator: ExternalCallValidator,
  )(implicit ec: ExecutionContextExecutor, mat: Materializer, tracer: Tracer): CantonSyncService = {

    // Set initial replica state
    replicaManager.setInitialState(
      if (storage.isActive) ReplicaState.Active else ReplicaState.Passive
    )

    val syncService =
      new CantonSyncService(
        participantId,
        synchronizerRegistry,
        synchronizerConnectionConfigStore,
        synchronizerAliasManager,
        participantNodePersistentState,
        participantNodeEphemeralState,
        syncPersistentStateManager,
        packageService,
        identityPusher,
        syncCrypto,
        pruningProcessor,
        engine,
        commandProgressTracker,
        syncEphemeralStateFactory,
        clock,
        resourceManagementService,
        cantonParameterConfig,
        ConnectedSynchronizer.DefaultFactory,
        metrics,
        () => storage.isActive && replicaManager.isActive,
        triggerDeclarativeChange,
        futureSupervisor,
        loggerFactory,
        testingConfig,
        ledgerApiIndexer,
        trafficEnforcementBackendO,
        connectedSynchronizersLookupContainer,
        externalCallValidator,
      )
    syncService
  }

  trait SyncServiceHandle {
    def isActive: () => Boolean
    def subscribeToConnections(subscriber: ConnectionListener): ConnectionListenerHandle
  }

}
