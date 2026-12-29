// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.sync

import cats.Eval
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.{ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.SyncCryptoApiParticipantProvider
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerSuccessor}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.*
import com.digitalasset.canton.health.HealthStatus
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.*
import com.digitalasset.canton.ledger.participant.state.SyncService.ConnectedSynchronizerResponse
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.participant.*
import com.digitalasset.canton.participant.admin.*
import com.digitalasset.canton.participant.admin.data.{LateLsuRequest, ManualLsuRequest}
import com.digitalasset.canton.participant.admin.party.{
  FreezingToOnboardingScheduler,
  OnboardingClearanceScheduler,
  PartyReplicationTopologyWorkflow,
  PartyReplicationTriggers,
}
import com.digitalasset.canton.participant.ledger.api.LedgerApiIndexer
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentCoordination
import com.digitalasset.canton.participant.protocol.validation.ExternalCallValidator
import com.digitalasset.canton.participant.pruning.AcsCommitmentProcessor
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.UnknownAlias
import com.digitalasset.canton.participant.sync.ConnectedSynchronizer.SubmissionReady
import com.digitalasset.canton.participant.sync.LogicalSynchronizerUpgrade.FullAutomaticLsuRequest
import com.digitalasset.canton.participant.sync.SyncServiceError.{
  SyncServiceFailedSynchronizerConnection,
  SyncServiceSynchronizerDisabledUs,
  SyncServiceSynchronizerDisconnect,
  SyncServiceUnknownSynchronizer,
}
import com.digitalasset.canton.participant.sync.SynchronizerConnectionsManager.{
  AttemptReconnect,
  ConnectSynchronizer,
  ConnectedSynchronizers,
  ConnectionListener,
  ConnectionListenerHandle,
  NoAutomaticLsuHandler,
  PerformLsuHandler,
}
import com.digitalasset.canton.participant.synchronizer.*
import com.digitalasset.canton.participant.topology.*
import com.digitalasset.canton.participant.topology.client.MissingKeysAlerter
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.DbExceptionRetryPolicy
import com.digitalasset.canton.sequencing.SequencerConnectionValidation
import com.digitalasset.canton.sequencing.client.SequencerClient.CloseReason
import com.digitalasset.canton.store.PendingOperation
import com.digitalasset.canton.store.SequencedEventStore.SearchCriterion
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.{
  SynchronizerTopologyClient,
  SynchronizerTopologyClientWithInit,
}
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.{Spanning, TraceContext, Traced}
import com.digitalasset.canton.util.*
import com.digitalasset.canton.util.retry.Backoff
import com.digitalasset.daml.lf.engine.Engine
import com.digitalasset.nonempty.NonEmpty
import com.google.common.collect.{BiMap, HashBiMap}
import io.grpc.Status
import io.opentelemetry.api.trace.Tracer
import io.scalaland.chimney.dsl.*
import org.apache.pekko.stream.Materializer
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.unused
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, ExecutionContextExecutor}
import scala.jdk.CollectionConverters.*
import scala.util.chaining.*
import scala.util.{Failure, Right, Success, Try}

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
  *   Returns true of the node is the active replica
  */
private[sync] class SynchronizerConnectionsManager(
    participantId: ParticipantId,
    synchronizerRegistry: SynchronizerRegistry,
    synchronizerConnectionConfigStore: SynchronizerConnectionConfigStore,
    aliasManager: SynchronizerAliasManager,
    participantNodePersistentState: Eval[ParticipantNodePersistentState],
    participantNodeEphemeralState: ParticipantNodeEphemeralState,
    syncPersistentStateManager: SyncPersistentStateManager,
    packageService: PackageService,
    identityPusher: ParticipantTopologyDispatcher,
    syncCrypto: SyncCryptoApiParticipantProvider,
    engine: Engine,
    commandProgressTracker: CommandProgressTracker,
    syncEphemeralStateFactory: SyncEphemeralStateFactory,
    trafficEnforcementBackendO: Option[Eval[TrafficEnforcementBackend]],
    clock: Clock,
    resourceManagementService: ResourceManagementService,
    parameters: ParticipantNodeParameters,
    connectedSynchronizerFactory: ConnectedSynchronizer.Factory[ConnectedSynchronizer],
    pendingLsuOperationsStore: PendingLsuOperation.Store,
    pendingOnboardingTransactionsStore: PendingOnboardingTransactions.Store,
    metrics: ParticipantMetrics,
    isActive: () => Boolean,
    declarativeChangeTrigger: () => Unit,
    futureSupervisor: FutureSupervisor,
    protected val loggerFactory: NamedLoggerFactory,
    testingConfig: TestingConfigInternal,
    ledgerApiIndexer: LifeCycleContainer[LedgerApiIndexer],
    connectedSynchronizersLookupContainer: ConnectedSynchronizersLookupContainer,
    externalCallValidator: ExternalCallValidator,
    partyReplicationTriggersO: Option[PartyReplicationTriggers],
)(implicit ec: ExecutionContextExecutor, mat: Materializer, val tracer: Tracer)
    extends FlagCloseable
    with Spanning
    with NamedLogging
    with PerformLsuHandler
    with HasCloseContext {

  import ShowUtil.*

  /** Tracks the health components of every connected synchronizer, keyed by physical synchronizer
    * id.
    */
  val connectedSynchronizersHealth: ConnectedSynchronizersHealth =
    new ConnectedSynchronizersHealth()

  // Listeners to synchronizer connections
  // The listeners are notified only if the connection starts synchronizer processing
  private val connectionListeners = new AtomicReference[List[ConnectionListener]](List.empty)

  /** @return
    *   a handle that can be closed to unsubscribe the subscriber
    */
  def subscribeToConnections(subscriber: ConnectionListener): ConnectionListenerHandle = {
    connectionListeners.updateAndGet(subscriber :: _).discard
    new ConnectionListenerHandle(() =>
      connectionListeners.updateAndGet(_.filter(_ ne subscriber)).discard
    )
  }

  protected def timeouts: ProcessingTimeout = parameters.processingTimeouts

  val connectedSynchronizers: ConnectedSynchronizers = new ConnectedSynchronizers()

  connectedSynchronizersLookupContainer.registerDelegate(connectedSynchronizers)

  private val reassignmentCoordination: ReassignmentCoordination =
    ReassignmentCoordination(
      syncPersistentStateManager = syncPersistentStateManager,
      submissionHandles = connectedSynchronizers.get,
      synchronizerId =>
        connectedSynchronizers
          .get(synchronizerId.unwrap)
          .map(_.ephemeral.reassignmentSynchronizer),
      syncCryptoApi = syncCrypto,
      loggerFactory,
    )(ec)

  /** Used primarily to chain connect and disconnects. Is additionally used to schedule operations
    * that should not be interleaved with a (dis)connect operation (e.g., LSU, repair, ...).
    */
  private[sync] val connectQueue = {
    val queueName = "sync-service-connect-and-repair-queue"

    new SimpleExecutionQueueWithHandle(
      queueName,
      futureSupervisor,
      timeouts,
      loggerFactory,
      crashOnFailure = parameters.exitOnFatalFailures,
    )
  }

  /** Used to chain pure handshakes per physical synchronizer id
    *
    * As the pure handshake is mostly without side effects (except the creation of the persistent
    * state that is guarded by a lock), we avoid using the connectQueue which means that a pure
    * handshake does not block a (dis)connect.
    */
  private val pureHandshakesQueue =
    new NonGarbageCollectedShardedSequentialProcessingQueue[PhysicalSynchronizerId](
      name = "pure-handshakes-queue",
      futureSupervisor = futureSupervisor,
      timeouts = timeouts,
      loggerFactory = loggerFactory,
      logTaskTiming = false,
      failureMode = FailureMode.ContinueAfterFailure,
    )

  // Track synchronizers we would like to "keep on reconnecting until available"
  private val attemptReconnect: TrieMap[SynchronizerAlias, AttemptReconnect] = TrieMap.empty

  private def resolveReconnectAttempts(alias: SynchronizerAlias): Unit =
    attemptReconnect.remove(alias).discard

  // A connected synchronizer is ready if recovery has succeeded
  private[canton] def readyConnectedSynchronizerById(
      synchronizerId: SynchronizerId
  ): Option[ConnectedSynchronizer] =
    connectedSynchronizers.get(synchronizerId).filter(_.ready)

  private[canton] def connectedSynchronizerForAlias(
      alias: SynchronizerAlias
  ): Option[ConnectedSynchronizer] =
    aliasManager
      .synchronizerIdForAlias(alias)
      .flatMap(connectedSynchronizers.get)

  /** Returns the ready synchronizers this sync service is connected to. */
  def readySynchronizers: Map[SynchronizerAlias, (PhysicalSynchronizerId, SubmissionReady)] =
    connectedSynchronizers.snapshot
      .to(LazyList)
      .mapFilter {
        case (id, sync) if sync.ready =>
          aliasManager
            .aliasForSynchronizerId(id.logical)
            .map(_ -> ((sync.psid, sync.readyForSubmission)))
        case _ => None
      }
      .toMap

  /** Lookup a time tracker for the given `synchronizerId`. A time tracker will only be returned if
    * the synchronizer is registered and connected.
    */
  def lookupSynchronizerTimeTracker(
      requestedSynchronizer: Synchronizer
  ): Either[String, SynchronizerTimeTracker] =
    connectedSynchronizers.get(requestedSynchronizer.logical) match {
      case None =>
        s"Not connected to any synchronizer with id ${requestedSynchronizer.logical}".asLeft
      case Some(connectedSynchronizer) =>
        Either.cond(
          requestedSynchronizer.isCompatibleWith(connectedSynchronizer.psid),
          connectedSynchronizer.timeTracker,
          s"Not connected to $requestedSynchronizer but to ${connectedSynchronizer.psid}",
        )
    }

  def lookupTopologyClient(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyClientWithInit] =
    connectedSynchronizers.get(psid).map(_.topologyClient)

  def lookupTopologyManager(
      psid: PhysicalSynchronizerId
  ): Option[SynchronizerTopologyManager] =
    connectedSynchronizers.get(psid).map(_.topologyManager)

  def validateSequencerConnection(
      config: SynchronizerConnectionConfig,
      sequencerConnectionValidation: SequencerConnectionValidation,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    EitherT(synchronizerRegistry.validateConfig(config, sequencerConnectionValidation))
      .leftMap(SyncServiceError.SyncServiceInconsistentConnectivity.Error(_): SyncServiceError)

  def getPsid(config: SynchronizerConnectionConfig)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] =
    EitherT(synchronizerRegistry.getPsid(config))
      .leftMap(SyncServiceError.SyncServiceInconsistentConnectivity.Error(_): SyncServiceError)

  /** Reconnect configured synchronizers
    *
    * @param ignoreFailures
    *   If true, a failure will not interrupt reconnects
    * @param isTriggeredManually
    *   True if the call of this method is triggered by an explicit call to the connectivity
    *   service, false if the call of this method is triggered by a node restart or transition to
    *   active.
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
    if (isActive() || !mustBeActive)
      connectQueue.executeEUS(
        implicit executionHandle =>
          performReconnectSynchronizers(
            ignoreFailures = ignoreFailures,
            isTriggeredManually = isTriggeredManually,
          ),
        "reconnect synchronizers",
      )
    else {
      logger.info("Not reconnecting to synchronizers as instance is passive")
      EitherT.leftT(SyncServiceError.SyncServicePassiveReplica.Error())
    }

  private def performReconnectSynchronizers(ignoreFailures: Boolean, isTriggeredManually: Boolean)(
      implicit
      traceContext: TraceContext,
      executionHandle: connectQueue.ExecutionHandle,
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Seq[SynchronizerAlias]] = {

    // TODO(i2833): do this in parallel to speed up start-up once this is stable enough
    //  This will need additional synchronization in performSynchronizerConnection
    def go(
        connected: List[SynchronizerAlias],
        open: List[SynchronizerAlias],
    ): EitherT[FutureUnlessShutdown, SyncServiceError, List[SynchronizerAlias]] =
      open match {
        case Nil => EitherT.rightT(connected)
        case con :: rest =>
          for {
            // This call is synchronized at the call site
            succeeded <- performSynchronizerConnectionOrHandshake(
              con,
              connectSynchronizer = ConnectSynchronizer.ReconnectSynchronizers,
              skipStatusCheck = false,
              onboardingTransactions = None,
            ).transform {
              case Left(SyncServiceFailedSynchronizerConnection(_, parent)) if ignoreFailures =>
                // if the error is retryable, we'll reschedule an automatic retry so this synchronizer gets connected eventually
                if (parent.retryable.nonEmpty) {
                  logger.warn(
                    s"Skipping failing synchronizer $con after ${parent.code
                        .toMsg(parent.cause, traceContext.traceId, limit = None)}. Will schedule subsequent retry."
                  )
                  attemptReconnect
                    .put(
                      con,
                      AttemptReconnect(
                        con,
                        clock.now,
                        parameters.sequencerClient.startupConnectionRetryDelay.unwrap,
                        traceContext,
                      ),
                    )
                    .discard
                  scheduleReconnectAttempt(
                    clock.now.plus(parameters.sequencerClient.startupConnectionRetryDelay.asJava),
                    ConnectSynchronizer.Connect,
                  )
                } else {
                  logger.warn(
                    s"Skipping failing synchronizer $con after ${parent.code
                        .toMsg(parent.cause, traceContext.traceId, limit = None)}. Will not schedule retry. Please connect it manually."
                  )
                }
                Right(false)
              case Left(err) =>
                // disconnect from pending connections on failure
                // This call is synchronized at the call site

                val failures = connected.mapFilter(performSynchronizerDisconnect(_).left.toOption)
                if (failures.nonEmpty) {
                  logger.error(s"Failed to disconnect from synchronizers: $failures")
                }
                Left(err)
              case Right(_) => Right(true)
            }
            res <- go(if (succeeded) connected :+ con else connected, rest)
          } yield res
      }

    def startConnectedSynchronizers(
        synchronizers: Seq[SynchronizerAlias]
    ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] = {
      // we need to start all synchronizers concurrently in order to avoid the reassignment processing
      // to hang. The fan-out is unbounded because a participant is connected to a few synchronizers.
      val futE = MonadUtil.parTraverseUnbounded(synchronizers)(synchronizer =>
        (for {
          connectedSynchronizer <- EitherT.fromOption[FutureUnlessShutdown](
            connectedSynchronizerForAlias(synchronizer),
            SyncServiceError.SyncServiceUnknownSynchronizer.Error(synchronizer),
          )
          _ <- startConnectedSynchronizer(synchronizer, connectedSynchronizer)
        } yield ()).value.map(v => (synchronizer, v))
      )
      EitherT(futE.map { res =>
        val failed = res.collect { case (_, Left(err)) => err }
        NonEmpty.from(failed) match {
          case None => Right(())
          case Some(lst) =>
            synchronizers.foreach(
              // This call is synchronized at the call site
              performSynchronizerDisconnect(_).discard[Either[SyncServiceError, Unit]]
            )
            Left(SyncServiceError.SyncServiceStartupError.CombinedStartError(lst))
        }
      })
    }

    val connectedAliases: Set[SynchronizerAlias] =
      connectedSynchronizers.snapshot.keys
        .to(LazyList)
        .map(_.logical)
        .mapFilter(aliasManager.aliasForSynchronizerId)
        .toSet

    def shouldConnectTo(config: StoredSynchronizerConnectionConfig): Boolean = {
      val alreadyConnected = connectedAliases.contains(
        config.config.synchronizerAlias
      )

      val manualConnectRequired = config.config.manualConnect

      config.status.isActive && (!manualConnectRequired || isTriggeredManually) && !alreadyConnected
    }

    for {
      configs <- EitherT.pure[FutureUnlessShutdown, SyncServiceError](
        synchronizerConnectionConfigStore
          .getAll()
          .collect {
            case storedConfig if shouldConnectTo(storedConfig) =>
              storedConfig.config.synchronizerAlias
          }
      )

      _ = logger.info(
        s"Reconnecting to synchronizers ${configs.map(_.unwrap)}. Already connected: ${connectedSynchronizers.psids}"
      )
      // step connect
      connected <- go(List(), configs.toList)
      _ = if (configs.nonEmpty) {
        if (connected.nonEmpty)
          logger.info("Starting connected-synchronizer for global reconnect of synchronizers")
        else
          logger.info("Not starting any connected-synchronizer as none can be contacted")
      }
      // step subscribe
      _ <- startConnectedSynchronizers(connected)
    } yield {
      if (connected =!= configs.toList)
        logger.info(
          s"Successfully re-connected to a subset of synchronizers $connected, failed to connect to ${configs.toSet -- connected.toSet}"
        )
      else
        logger.info(s"Successfully re-connected to synchronizers $connected")
      connected
    }
  }

  /** Start processing on the connected synchronizer. */
  private def startConnectedSynchronizer(
      synchronizerAlias: SynchronizerAlias,
      connectedSynchronizer: ConnectedSynchronizer,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] = {
    val started = EitherT(connectedSynchronizer.start())
      .map(_ =>
        aliasManager.synchronizerIdForAlias(synchronizerAlias).foreach { synchronizerId =>
          connectionListeners.get().foreach(_(Traced(synchronizerId)))
        }
      )
      .leftMap[SyncServiceError](error =>
        SyncServiceError.SyncServiceStartupError.InitError(synchronizerAlias, error)
      )
    EitherT(
      started.value.transformOnShutdown(
        Left(
          SyncServiceError.SyncServiceStartupError
            .InitError(synchronizerAlias, AbortedDueToShutdownError("Aborted due to shutdown"))
        )
      )
    )
  }

  /** Connect the sync service to the given synchronizer. This method makes sure there can only be
    * one connection in progress at a time.
    */
  def connectSynchronizer(
      synchronizerAlias: SynchronizerAlias,
      keepRetrying: Boolean,
      connectSynchronizer: ConnectSynchronizer,
      logLevelFailureInitialAttempt: Level = Level.WARN,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[PhysicalSynchronizerId]] = {
    logger.debug(s"Trying to connect $participantId to $synchronizerAlias")

    EitherT
      .fromEither[FutureUnlessShutdown](
        getSynchronizerConnectionConfigForAlias(
          synchronizerAlias,
          onlyActive = true,
          operation = "connect",
        )
      )
      .flatMap { _ =>
        val initial = if (keepRetrying) {
          // we're remembering that we have been trying to reconnect here
          attemptReconnect
            .put(
              synchronizerAlias,
              AttemptReconnect(
                synchronizerAlias,
                clock.now,
                parameters.sequencerClient.startupConnectionRetryDelay.unwrap,
                traceContext,
              ),
            )
            .isEmpty
        } else true

        attemptSynchronizerConnection(
          synchronizerAlias,
          keepRetrying = keepRetrying,
          initial = initial,
          connectSynchronizer = connectSynchronizer,
          logLevelFailureInitialAttempt = logLevelFailureInitialAttempt,
          onboardingTransactions = onboardingTransactions,
        )
      }
  }

  /** Attempt to connect to the synchronizer
    * @return
    *   - Left if connection failed in a non-retriable way
    *   - Right(None) if connection failed and can be retried
    *   - Right(Some(psid)) if connection succeeded
    */
  private def attemptSynchronizerConnection(
      synchronizerAlias: SynchronizerAlias,
      keepRetrying: Boolean,
      initial: Boolean,
      connectSynchronizer: ConnectSynchronizer,
      logLevelFailureInitialAttempt: Level = Level.WARN,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[PhysicalSynchronizerId]] =
    connectQueue.executeEUS(
      implicit executionHandle =>
        if (keepRetrying && !attemptReconnect.isDefinedAt(synchronizerAlias)) {
          EitherT.rightT[FutureUnlessShutdown, SyncServiceError](None)
        } else {
          performSynchronizerConnectionOrHandshake(
            synchronizerAlias,
            connectSynchronizer,
            skipStatusCheck = false,
            onboardingTransactions = onboardingTransactions,
          ).transform {
            case Left(SyncServiceError.SyncServiceFailedSynchronizerConnection(_, err))
                if keepRetrying && err.retryable.nonEmpty =>
              val level = if (initial) logLevelFailureInitialAttempt else Level.INFO

              LoggerUtil.logAtLevel(
                level,
                s"Initial connection attempt to $synchronizerAlias failed with ${err.code
                    .toMsg(err.cause, traceContext.traceId, limit = None)}. Will keep on trying.",
              )

              scheduleReconnectAttempt(
                clock.now.plus(parameters.sequencerClient.startupConnectionRetryDelay.asJava),
                ConnectSynchronizer.Connect,
              )
              Right(None)
            case Right(psid) =>
              resolveReconnectAttempts(synchronizerAlias)
              Right(Some(psid))
            case Left(x) =>
              resolveReconnectAttempts(synchronizerAlias)
              Left(x)
          }
        },
      s"connect to $synchronizerAlias",
    )

  private def scheduleReconnectAttempt(
      timestamp: CantonTimestamp,
      connectSynchronizer: ConnectSynchronizer,
  ): Unit = {
    def mergeLarger(cur: Option[CantonTimestamp], ts: CantonTimestamp): Option[CantonTimestamp] =
      cur match {
        case None => Some(ts)
        case Some(old) => Some(ts.max(old))
      }

    def reconnectAttempt(ts: CantonTimestamp): Unit = {
      val (reconnect, nextO) =
        attemptReconnect.toList.foldLeft(
          (Seq.empty[AttemptReconnect], None: Option[CantonTimestamp])
        ) { case ((reconnect, next), (alias, item)) =>
          // if we can't retry now, remember to retry again
          if (item.earliest > ts)
            (reconnect, mergeLarger(next, item.earliest))
          else {
            // update when we retried
            val nextRetry = item.retryDelay.*(2.0)
            val maxRetry = parameters.sequencerClient.maxConnectionRetryDelay.unwrap
            val nextRetryCapped = if (nextRetry > maxRetry) maxRetry else nextRetry
            attemptReconnect
              .put(alias, item.copy(last = ts, retryDelay = nextRetryCapped))
              .discard
            (reconnect :+ item, mergeLarger(next, ts.plusMillis(nextRetryCapped.toMillis)))
          }
        }
      reconnect.foreach { item =>
        implicit val traceContext: TraceContext = item.trace
        val synchronizerAlias = item.alias
        logger.debug(s"Starting background reconnect attempt for $synchronizerAlias")
        EitherTUtil.doNotAwaitUS(
          attemptSynchronizerConnection(
            item.alias,
            keepRetrying = true,
            initial = false,
            connectSynchronizer = connectSynchronizer,
            onboardingTransactions = None,
          ),
          s"Background reconnect to $synchronizerAlias",
        )
      }
      nextO.foreach(scheduleReconnectAttempt(_, connectSynchronizer))
    }

    clock
      .scheduleAt(
        reconnectAttempt,
        s"${getClass.getName}: scheduling reconnection",
        timestamp,
      )
      .discard
  }

  /** Get the synchronizer connection corresponding to the alias. Fail if no connection can be
    * found. If `onlyActive` is true, enforces that exactly one active connection exists, otherwise
    * throws an invalid state exception. If `onlyActive` is false and multiple connections exist,
    * takes the one with the highest psid.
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
    synchronizerConnectionConfigStore.getAllFor(synchronizerAlias) match {
      case Left(_: UnknownAlias) =>
        SyncServiceError.SyncServiceUnknownSynchronizer.Error(synchronizerAlias).asLeft

      case Right(configs) =>
        if (onlyActive) {
          val (active, inactive) = configs.partition(_.status.isActive)

          active.toList match {
            case Nil =>
              Left(
                SyncServiceError.SyncServiceSynchronizerIsNotActive
                  .Error(
                    synchronizerAlias,
                    inactive.map(c => (c.configuredPsid, c.status)),
                    operation = operation,
                  )
              )
            case single :: Nil =>
              Right(single)
            case multiple =>
              ErrorUtil.invalidState(
                s"Store invariant violated: Multiple physical synchronizers marked as Active for alias $synchronizerAlias: ${multiple
                    .map(_.configuredPsid)}"
              )
          }
        } else {
          Right(configs.maxBy1(_.configuredPsid))
        }
    }

  /** MUST be synchronized using the [[connectQueue]]
    *
    * @param synchronizerAlias
    *   Alias of the synchronizer
    * @param connectSynchronizer
    *   Operation to be performed
    * @param skipStatusCheck
    *   If true, allows to connect/handshake with an inactive synchronizer. Should be false except
    *   for Hard Domain Migration.
    */
  def performSynchronizerConnectionOrHandshake(
      synchronizerAlias: SynchronizerAlias,
      connectSynchronizer: ConnectSynchronizer,
      skipStatusCheck: Boolean,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext,
      executionHandle: connectQueue.ExecutionHandle,
  ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] =
    connectSynchronizer match {
      case ConnectSynchronizer.HandshakeOnly =>
        performHandshake(
          synchronizerAlias,
          skipStatusCheck = skipStatusCheck,
          onboardingTransactions = onboardingTransactions,
        )
      case _ =>
        performSynchronizerConnection(
          synchronizerAlias,
          startConnectedSynchronizerProcessing = connectSynchronizer.startConnectedSynchronizer,
          skipStatusCheck = skipStatusCheck,
          onboardingTransactions = onboardingTransactions,
        )
    }

  /** Checks the node is connected to the synchronizer with the given alias
    * @return
    *   None if the node is not connected and the physical synchronizer id otherwise
    */
  def isConnected(synchronizerAlias: SynchronizerAlias): Option[PhysicalSynchronizerId] =
    for {
      lsid <- aliasManager.synchronizerIdForAlias(synchronizerAlias)
      psid <- connectedSynchronizers.get(lsid).map(_.psid)
    } yield psid

  /** Perform handshake with the given synchronizer:
    *   - static checks (protocol version, crypto schemes)
    *   - download the topology
    *
    * @param synchronizerAlias
    *   Alias of the synchronizer
    * @param skipStatusCheck
    *   If false, check that the connection is active (default).
    */
  private def performHandshake(
      synchronizerAlias: SynchronizerAlias,
      skipStatusCheck: Boolean,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext,
      @unused executionHandle: connectQueue.ExecutionHandle,
  ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] =
    isConnected(synchronizerAlias) match {
      case Some(psid) =>
        logger.debug(s"Synchronizer ${synchronizerAlias.unwrap} already registered")
        EitherT.rightT(psid)

      case None =>
        logger.debug(s"About to perform handshake with synchronizer: ${synchronizerAlias.unwrap}")

        for {
          synchronizerConnectionConfig <- EitherT.fromEither[FutureUnlessShutdown](
            getSynchronizerConnectionConfigForAlias(
              synchronizerAlias,
              onlyActive = !skipStatusCheck,
              operation = "handshake",
            )
          )
          _ = logger.debug(
            s"Performing handshake with synchronizer with id ${synchronizerConnectionConfig.configuredPsid} and config: ${synchronizerConnectionConfig.config}"
          )
          effectiveOnboardingTransactions <- EitherT.right(
            onboardingTransactions.fold(loadPersistedOnboardingTransactions(synchronizerAlias))(
              transactions => FutureUnlessShutdown.pure(Option(transactions))
            )
          )
          // whether the transactions were loaded from the pending store (and thus need clearing)
          loadedFromStore =
            onboardingTransactions.isEmpty && effectiveOnboardingTransactions.isDefined
          synchronizerHandle <- EitherT(
            synchronizerRegistry.connect(
              synchronizerConnectionConfig,
              onboardingTransactions = effectiveOnboardingTransactions,
            )
          )
            .leftMap[SyncServiceError](err =>
              SyncServiceError.SyncServiceFailedSynchronizerConnection(synchronizerAlias, err)
            )

          psid = synchronizerHandle.psid
          _ = logger.debug(
            s"Registering id $psid for synchronizer with alias $synchronizerAlias"
          )
          _ <- synchronizerConnectionConfigStore
            .setPhysicalSynchronizerId(synchronizerAlias, psid)
            .leftMap[SyncServiceError](err =>
              SyncServiceError.SyncServicePhysicalIdRegistration
                .Error(synchronizerAlias, psid, err.message)
            )

          _ <- EitherT.right(
            if (loadedFromStore) clearPersistedOnboardingTransactions(synchronizerAlias, psid)
            else FutureUnlessShutdown.unit
          )

          _ = syncCrypto.remove(psid)
          _ = synchronizerHandle.close()
        } yield psid
    }

  /** Loads the onboarding transactions persisted at registration for the given alias, if any. */
  private def loadPersistedOnboardingTransactions(
      synchronizerAlias: SynchronizerAlias
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]]] =
    // The synchronizer id is not yet known at this point (pre-handshake), so we look up by alias
    // only. The alias uniquely identifies a connection, so at most one entry is expected.
    pendingOnboardingTransactionsStore
      .getAll(
        PendingOnboardingTransactions.operationName,
        operationKey = Some(PendingOnboardingTransactions.operationKey(synchronizerAlias)),
      )
      .map { pending =>
        if (pending.sizeIs > 1)
          ErrorUtil.invalidState(
            s"Found ${pending.size} persisted onboarding transaction entries for alias $synchronizerAlias, expected at most one."
          )
        pending.headOption.map(_.operation.transactions)
      }

  /** Deletes the onboarding transactions persisted at registration, as they are obsolete once the
    * participant connects to the synchronizer.
    */
  private def clearPersistedOnboardingTransactions(
      synchronizerAlias: SynchronizerAlias,
      psid: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    pendingOnboardingTransactionsStore.delete(
      psid.logical,
      PendingOnboardingTransactions.operationKey(synchronizerAlias),
      PendingOnboardingTransactions.operationName,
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
  ): EitherT[FutureUnlessShutdown, SyncServiceError, StaticSynchronizerParameters] =
    pureHandshakesQueue.executeEUS(psid)(
      connectedSynchronizers.get(psid) match {
        case Some(sync) =>
          logger.debug(
            s"Already connected to $psid, skipping pure handshake and returning cached static parameters."
          )
          EitherT.rightT[FutureUnlessShutdown, SyncServiceError](sync.staticSynchronizerParameters)

        case None =>
          logger.debug(s"About to perform pure handshake with synchronizer: $psid")

          for {
            synchronizerConnectionConfig <- EitherT.fromEither[FutureUnlessShutdown](
              synchronizerConnectionConfigStore
                .get(psid)
                .leftMap(e =>
                  SyncServiceError.SynchronizerRegistration
                    .SuccessorInitializationError(psid, e.message): SyncServiceError
                )
            )

            _ = logger.debug(
              s"Performing handshake with synchronizer with id ${synchronizerConnectionConfig.configuredPsid} and config: ${synchronizerConnectionConfig.config}"
            )
            connectionInfo <- EitherT(
              synchronizerRegistry.pureHandshake(
                synchronizerConnectionConfig,
                lsuHandshakeConfig = Option.when(isLsu)(parameters.lsuConfig.handshake),
              )
            )
              .leftMap[SyncServiceError](err =>
                SyncServiceError.SyncServiceFailedSynchronizerConnection(
                  synchronizerConnectionConfig.config.synchronizerAlias,
                  err,
                )
              )

            _ = if (isLsu)
              metrics.setLsuStatus(ParticipantMetrics.LsuStatus.HandshakeDone, psid.opaque)

          } yield connectionInfo.staticSynchronizerParameters
      },
      s"handshake with physical synchronizer $psid",
    )

  /** Recovery path for a pending LSU operation after a crash: handshake, copy topology, clear the
    * pending operation.
    */
  def resumePendingLsuOperation(
      initialPendingOperation: PendingOperation[PendingLsuOperation, PhysicalSynchronizerId]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] = {
    val successorPsid = initialPendingOperation.operation.successorPsid
    synchronizerConnectionConfigStore.get(successorPsid) match {
      case Right(config)
          if config.status.isActive || config.status === SynchronizerConnectionConfigStore.LsuSource =>
        logger.info(
          s"Not resuming pending LSU operation for $successorPsid as its status is already ${config.status}; deleting pending operation"
        )
        EitherT.right[SyncServiceError](
          pendingLsuOperationsStore.delete(
            initialPendingOperation.synchronizer,
            initialPendingOperation.key,
            initialPendingOperation.name,
          )
        )

      case _ =>
        logger.info(s"Resuming pending LSU operations for $successorPsid")

        // return the predecessor psid
        def performTopologyCopy(
            staticParams: StaticSynchronizerParameters
        ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] =
          for {
            synchronizerConnectionConfig <- EitherT.fromEither[FutureUnlessShutdown](
              synchronizerConnectionConfigStore
                .get(successorPsid)
                .leftMap(e =>
                  SyncServiceError.SynchronizerRegistration
                    .SuccessorInitializationError(successorPsid, e.message): SyncServiceError
                )
            )

            predecessor <- EitherT.fromOption[FutureUnlessShutdown](
              synchronizerConnectionConfig.predecessor,
              SyncServiceError.SynchronizerRegistration
                .SuccessorInitializationError(
                  successorPsid,
                  s"No predecessor configured for $successorPsid",
                ): SyncServiceError,
            )

            successorPersistentState <- syncPersistentStateManager
              .lookupOrCreatePersistentState(successorPsid, staticParams, Some(predecessor))
              .leftMap[SyncServiceError](err =>
                SyncServiceError.SynchronizerRegistration
                  .SuccessorInitializationError(successorPsid, err.toString)
              )

            _ <- SynchronizerRegistryHelpers
              .copyTopologyStateFromLocalPredecessorIfNeeded(
                Some(predecessor),
                successorPersistentState,
                syncPersistentStateManager,
                metrics,
              )
              .leftMap[SyncServiceError](err =>
                SyncServiceError.SynchronizerRegistration
                  .SuccessorInitializationError(successorPsid, err.toString)
              )

          } yield predecessor.psid

        for {
          staticParamsO <- performLsuHandshakeWithRetries(initialPendingOperation)

          _ <- staticParamsO match {
            case Some(staticParams) =>
              logger.info("Preparing to perform topology copy")
              for {
                predecessorPsid <- performTopologyCopy(staticParams)
                _ <- EitherT.right[SyncServiceError](
                  pendingLsuOperationsStore.delete(
                    predecessorPsid,
                    PendingLsuOperation.operationKey,
                    PendingLsuOperation.operationName,
                  )
                )
              } yield ()

            case None => EitherTUtil.unitUS[SyncServiceError]
          }

        } yield logger.info(s"Successfully performed pending LSU operation for $successorPsid")
    }
  }

  /** Performs handshake with the successor synchronizer. Retry until the handshake is successful.
    */
  private def performLsuHandshakeWithRetries(
      initialPendingOperation: PendingOperation[PendingLsuOperation, PhysicalSynchronizerId]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[StaticSynchronizerParameters]] = {
    val successorPsid = initialPendingOperation.operation.successorPsid

    /*
       Transform the result to abort if the operation is not needed anymore.
       Recall that retries are stopped on a Right
     */
    def transformError(
        error: SyncServiceError
    ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[StaticSynchronizerParameters]] =
      pendingLsuOperationsStore
        .get(
          initialPendingOperation.synchronizer,
          initialPendingOperation.key,
          initialPendingOperation.name,
        )
        .value
        .map {
          case Some(`initialPendingOperation`) =>
            val isRetryable = error.retryable.isDefined

            // e.g., transient network or pool errors
            if (isRetryable) {
              logger.info(
                s"Unable to perform handshake with $successorPsid: $error. Will retry."
              )
              Left(error) // Retry
            } else {
              logger.warn(
                s"Unable to perform handshake with $successorPsid: $error. Error is not retryable."
              )
              Right(Option.empty[StaticSynchronizerParameters])
            }

          // The pending operation is different. Possibly a cancellation followed by a new LSU.
          case Some(other) =>
            logger.info(
              s"Found $other pending LSU operation that is different from the initial $initialPendingOperation. Not retrying."
            )

            Right(Option.empty[StaticSynchronizerParameters])

          case None => // LSU was cancelled or the operation was completed elsewhere
            logger.info(
              s"No pending LSU operation found for ${initialPendingOperation.synchronizer}. Not retrying."
            )

            Right(Option.empty[StaticSynchronizerParameters])
        }
        .pipe(EitherT(_))

    def task()
        : EitherT[FutureUnlessShutdown, SyncServiceError, Option[StaticSynchronizerParameters]] =
      Backoff
        .fromConfig(
          logger = logger,
          hasSynchronizeWithClosing = this,
          config = parameters.lsuConfig.handshake.retry,
          operationName = s"lsu-handshake-with-$successorPsid",
        )
        .unlessShutdown(
          performPureHandshake(successorPsid, isLsu = true)
            .map(Some(_))
            .leftFlatMap(transformError)
            .value,
          DbExceptionRetryPolicy,
        )
        .pipe(EitherT(_))

    task()
  }

  /** Connect the sync service to the given synchronizer. */
  private def performSynchronizerConnection(
      synchronizerAlias: SynchronizerAlias,
      startConnectedSynchronizerProcessing: Boolean,
      skipStatusCheck: Boolean,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext,
      executionHandle: connectQueue.ExecutionHandle,
  ): EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] = {
    // returns the synchronizer handle and whether the onboarding transactions were loaded from the
    // pending store (and thus need clearing)
    def connect(
        config: StoredSynchronizerConnectionConfig
    ): EitherT[
      FutureUnlessShutdown,
      SyncServiceFailedSynchronizerConnection,
      (SynchronizerHandle, Boolean),
    ] =
      for {
        effectiveOnboardingTransactions <- EitherT.right(
          onboardingTransactions.fold(loadPersistedOnboardingTransactions(synchronizerAlias))(
            transactions => FutureUnlessShutdown.pure(Option(transactions))
          )
        )
        loadedFromStore =
          onboardingTransactions.isEmpty && effectiveOnboardingTransactions.isDefined
        handle <- EitherT(
          synchronizerRegistry.connect(config, effectiveOnboardingTransactions)
        ).leftMap(err =>
          SyncServiceError.SyncServiceFailedSynchronizerConnection(synchronizerAlias, err)
        )
      } yield (handle, loadedFromStore)

    def handleCloseDegradation(connectedSynchronizer: ConnectedSynchronizer, fatal: Boolean)(
        err: RpcError
    ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
      if (fatal && parameters.exitOnFatalFailures) {
        FatalError.exitOnFatalError(err, logger)
      } else {
        // If the error is not fatal or the crash on fatal failures flag is off, then we report the unhealthy state and disconnect from the synchronizer
        connectedSynchronizer.failureOccurred(err)
        disconnectSynchronizer(synchronizerAlias)
      }

    isConnected(synchronizerAlias) match {
      case Some(psid) =>
        logger.debug(s"Already connected to synchronizer: $synchronizerAlias, $psid")
        resolveReconnectAttempts(synchronizerAlias)
        EitherT.rightT(psid)

      case None =>
        logger.debug(s"About to connect to synchronizer: ${synchronizerAlias.unwrap}")
        val connectedSynchronizerMetrics =
          metrics.connectedSynchronizerMetrics(synchronizerAlias, participantId)

        val ret: EitherT[FutureUnlessShutdown, SyncServiceError, PhysicalSynchronizerId] = for {

          synchronizerConnectionConfig <- EitherT.fromEither[FutureUnlessShutdown](
            getSynchronizerConnectionConfigForAlias(
              synchronizerAlias,
              onlyActive = !skipStatusCheck,
              operation = "connect",
            )
          )
          _ = logger.debug(
            s"Connecting to synchronizer with id ${synchronizerConnectionConfig.configuredPsid} config: ${synchronizerConnectionConfig.config}"
          )
          connectResult <- connect(synchronizerConnectionConfig)
          (synchronizerHandle, loadedFromStore) = connectResult
          psid = synchronizerHandle.psid

          _ = logger.debug(
            s"Registering id $psid for synchronizer with alias $synchronizerAlias"
          )
          _ <- synchronizerConnectionConfigStore
            .setPhysicalSynchronizerId(synchronizerAlias, psid)
            .leftMap[SyncServiceError](err =>
              SyncServiceError.SyncServicePhysicalIdRegistration
                .Error(synchronizerAlias, psid, err.message)
            )

          _ <- EitherT.right(
            if (loadedFromStore) clearPersistedOnboardingTransactions(synchronizerAlias, psid)
            else FutureUnlessShutdown.unit
          )

          synchronizerLoggerFactory = loggerFactory.append("psid", psid.toString)
          persistent = synchronizerHandle.syncPersistentState

          synchronizerCrypto = syncCrypto.tryForSynchronizer(
            psid,
            synchronizerHandle.staticParameters,
          )

          // Used to manage (and abort!) all promises related to the synchronizer
          // To be closed by ConnectedSynchronizer
          promiseUSFactory: DefaultPromiseUnlessShutdownFactory =
            new DefaultPromiseUnlessShutdownFactory(timeouts, loggerFactory)

          partyReplicationWorkflow = new PartyReplicationTopologyWorkflow(
            participantId,
            parameters.processingTimeouts,
            loggerFactory,
          )

          clearanceWorkflowContext =
            new PartyReplicationTopologyWorkflow.TopologyWorkflowContext {
              override val psid: PhysicalSynchronizerId = synchronizerHandle.psid
              override val workflow: PartyReplicationTopologyWorkflow = partyReplicationWorkflow

              override def synchronizerContext
                  : Option[PartyReplicationTopologyWorkflow.SynchronizerTopologyContext] =
                readyConnectedSynchronizerById(synchronizerHandle.psid.logical)
                  .map(PartyReplicationTopologyWorkflow.SynchronizerTopologyContext.apply)
            }

          onboardingClearanceScheduler = new OnboardingClearanceScheduler(
            participantId,
            clearanceWorkflowContext,
            loggerFactory,
            persistent.pendingOnboardingClearanceStore,
            timeouts,
          )

          freezingToOnboardingScheduler = new FreezingToOnboardingScheduler(
            participantId,
            clearanceWorkflowContext,
            persistent.pendingFreezingToOnboardingStore,
            persistent.pendingOnboardingClearanceStore,
            clock,
            loggerFactory,
            timeouts,
          )

          lsuHandler =
            if (parameters.lsuConfig.automaticallyPerformLsu) {
              this
            } else {
              NoAutomaticLsuHandler(logger)
            }

          ephemeral <- EitherT.right[SyncServiceError](
            syncEphemeralStateFactory
              .createFromPersistent(
                persistent,
                synchronizerHandle,
                synchronizerCrypto,
                ledgerApiIndexer.asEval,
                participantNodePersistentState.map(_.contractStore),
                participantNodeEphemeralState,
                promiseUSFactory,
                connectedSynchronizerMetrics,
                parameters.cachingConfigs.sessionEncryptionKeyCache,
                parameters.cachingConfigs.transparencyCheckCache,
                synchronizerConnectionConfig,
                onboardingClearanceScheduler,
                freezingToOnboardingScheduler,
                participantId,
                synchronizerLoggerFactory,
                lsuHandler,
              )
          )

          missingKeysAlerter = new MissingKeysAlerter(
            participantId,
            psid.logical,
            synchronizerHandle.topologyClient,
            synchronizerCrypto.crypto.cryptoPrivateStore,
            synchronizerLoggerFactory,
          )

          sequencerConnectionSuccessorListener = new SequencerConnectionSuccessorListener(
            synchronizerAlias,
            synchronizerHandle.topologyClient,
            new HandshakeWithSuccessor {
              override def handshakeWithSuccessor(
                  pendingOperation: PendingOperation[PendingLsuOperation, PhysicalSynchronizerId]
              )(implicit
                  traceContext: TraceContext
              ): EitherT[FutureUnlessShutdown, SyncServiceError, Option[
                StaticSynchronizerParameters
              ]] =
                performLsuHandshakeWithRetries(pendingOperation)
            },
            syncPersistentStateManager,
            parameters.lsuConfig,
            pendingLsuOperationsStore,
            metrics,
            loggerFactory,
          )

          connectedSynchronizer <- EitherT.right(
            connectedSynchronizerFactory.create(
              synchronizerHandle,
              participantId,
              engine,
              parameters,
              synchronizerConnectionConfigStore,
              participantNodePersistentState,
              persistent,
              ephemeral,
              packageService,
              synchronizerCrypto,
              identityPusher,
              synchronizerHandle.topologyFactory
                .createTopologyProcessorFactory(
                  missingKeysAlerter,
                  sequencerConnectionSuccessorListener,
                  onboardingClearanceScheduler,
                  freezingToOnboardingScheduler,
                  synchronizerHandle.topologyClient,
                  ephemeral.recordOrderPublisher,
                  ephemeral.ledgerApiIndexer,
                  pendingLsuOperationsStore = pendingLsuOperationsStore,
                  synchronizerConnectionConfigStore = synchronizerConnectionConfigStore,
                  persistent.pendingOnboardingClearanceStore,
                  synchronizerHandle.syncPersistentState.sequencedEventStore,
                  synchronizerConnectionConfig.predecessor,
                  ledgerApiIndexer.asEval.value.ledgerApiStore,
                  partyReplicationTriggersO,
                  SynchronizerConnectionsManager.this,
                  metrics,
                ),
              missingKeysAlerter,
              sequencerConnectionSuccessorListener,
              reassignmentCoordination,
              commandProgressTracker,
              clock,
              trafficEnforcementBackendO,
              promiseUSFactory,
              connectedSynchronizerMetrics,
              futureSupervisor,
              synchronizerLoggerFactory,
              testingConfig,
              externalCallValidator,
            )
          )

          acsCommitmentProcessorHealthComponent =
            connectedSynchronizer.acsCommitmentProcessorO match {
              case Some(acsCommitmentProcessor) => acsCommitmentProcessor.healthComponent
              case None =>
                new com.digitalasset.canton.health.HealthComponent.AlwaysHealthyComponent(
                  AcsCommitmentProcessor.healthName,
                  logger,
                )
            }

          _ = connectedSynchronizer.resolveUnhealthy()

          _ = connectedSynchronizers.tryAdd(connectedSynchronizer)

          // Register the health components after tryAdd: connects and disconnects are serialized
          // through the connectQueue, so there is no concurrent path here; tryAdd additionally
          // rejects a duplicate connection for this psid before it can touch the health entry.
          _ = connectedSynchronizersHealth.set(
            psid,
            ConnectedSynchronizersHealth.SynchronizerHealth(
              connectedSynchronizer = connectedSynchronizer,
              ephemeral = connectedSynchronizer.ephemeral,
              sequencerClient = connectedSynchronizer.sequencerClient.healthComponent,
              sequencerConnectionPool =
                () => connectedSynchronizer.sequencerClient.getConnectionPoolHealthStatus,
              acsCommitmentProcessor = acsCommitmentProcessorHealthComponent,
            ),
          )

          // Start sequencer client subscription only after synchronizer has been added to connectedSynchronizers
          _ <-
            if (startConnectedSynchronizerProcessing) {
              logger.info(
                s"Connected to synchronizer and starting synchronisation: $synchronizerAlias"
              )
              startConnectedSynchronizer(synchronizerAlias, connectedSynchronizer)
            } else {
              logger.info(
                s"Connected to synchronizer: $synchronizerAlias, without starting synchronisation"
              )
              EitherTUtil.unitUS[SyncServiceError]
            }
          _ = synchronizerHandle.sequencerClient.completion.onComplete {
            case Success(UnlessShutdown.Outcome(denied: CloseReason.PermissionDenied)) =>
              handleCloseDegradation(connectedSynchronizer, fatal = false)(
                SyncServiceSynchronizerDisabledUs.Error(synchronizerAlias, denied.cause)
              ).discard
            case Success(UnlessShutdown.Outcome(error: CloseReason.UnrecoverableError)) =>
              if (isClosing)
                disconnectSynchronizer(synchronizerAlias).discard
              else
                handleCloseDegradation(connectedSynchronizer, fatal = true)(
                  SyncServiceSynchronizerDisconnect.UnrecoverableError(
                    synchronizerAlias,
                    error.cause,
                  )
                ).discard
            case Success(UnlessShutdown.Outcome(error: CloseReason.UnrecoverableException)) =>
              handleCloseDegradation(connectedSynchronizer, fatal = true)(
                SyncServiceSynchronizerDisconnect.UnrecoverableException(
                  synchronizerAlias,
                  error.throwable,
                )
              ).discard
            case Success(UnlessShutdown.Outcome(CloseReason.ClientShutdown)) =>
              if (!connectedSynchronizer.isClosing) {
                logger.info(s"$synchronizerAlias disconnected because sequencer client was closed.")
                // Only disconnect from the synchronizer, if the client wasn't shut down because of an explicit disconnect from the synchronizer.
                disconnectSynchronizer(synchronizerAlias).discard
              }
            case Success(UnlessShutdown.AbortedDueToShutdown) =>
              logger.info(s"$synchronizerAlias disconnected because of shutdown")
              disconnectSynchronizer(synchronizerAlias).discard
            case Failure(exception) =>
              handleCloseDegradation(connectedSynchronizer, fatal = true)(
                SyncServiceSynchronizerDisconnect.UnrecoverableException(
                  synchronizerAlias,
                  exception,
                )
              ).discard
          }
        } yield {
          // remove this one from the reconnect attempt list, as we are successfully connected now
          this.resolveReconnectAttempts(synchronizerAlias)
          declarativeChangeTrigger()
          psid
        }

        def disconnectOn(): Unit =
          // only invoke synchronizer disconnect if we actually got so far that the synchronizer id has been read from the remote node
          if (aliasManager.synchronizerIdForAlias(synchronizerAlias).nonEmpty)
            performSynchronizerDisconnect(
              synchronizerAlias
            ).discard // Ignore Lefts because we don't know to what extent the connection succeeded.

        def handleOutcome(
            outcome: UnlessShutdown[Either[SyncServiceError, PhysicalSynchronizerId]]
        ): UnlessShutdown[Either[SyncServiceError, PhysicalSynchronizerId]] = {
          outcome match {
            case UnlessShutdown.Outcome(Right(_: PhysicalSynchronizerId)) =>
            case UnlessShutdown.AbortedDueToShutdown => disconnectOn()
            case UnlessShutdown.Outcome(Left(_: SyncServiceError.SynchronizerRegistration.Error)) =>
            case UnlessShutdown.Outcome(Left(_)) => disconnectOn()
          }
          outcome
        }

        EitherT(
          ret.value.transform(
            handleOutcome,
            err => {
              logger.error(
                s"performing synchronizer connection for ${synchronizerAlias.unwrap} failed with an unhandled error",
                err,
              )
              err
            },
          )
        )
    }
  }

  /** Disconnect the given synchronizer from the sync service. */
  def disconnectSynchronizer(
      synchronizerAlias: SynchronizerAlias
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    connectQueue.executeE(
      implicit executionHandle => {
        resolveReconnectAttempts(synchronizerAlias)
        EitherT.fromEither(performSynchronizerDisconnect(synchronizerAlias))
      },
      s"disconnect from $synchronizerAlias",
    )

  def logout(synchronizerAlias: SynchronizerAlias)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Status, Unit] =
    for {
      synchronizerId <- EitherT.fromOption[FutureUnlessShutdown](
        aliasManager.synchronizerIdForAlias(synchronizerAlias),
        SyncServiceUnknownSynchronizer.Error(synchronizerAlias).asGrpcError.getStatus,
      )
      _ <- connectedSynchronizers
        .get(synchronizerId)
        .fold(EitherT.pure[FutureUnlessShutdown, Status] {
          logger.info(show"Nothing to do, as we are not connected to $synchronizerAlias")
          ()
        })(connectedSynchronizer => connectedSynchronizer.logout())
    } yield ()

  /** MUST be synchronized using the [[connectQueue]]
    */
  def performSynchronizerDisconnect(
      synchronizerAlias: SynchronizerAlias
  )(implicit
      traceContext: TraceContext,
      @unused executionHandle: connectQueue.ExecutionHandle,
  ): Either[SyncServiceError, Unit] = {
    logger.info(show"Disconnecting from $synchronizerAlias")

    aliasManager
      .synchronizerIdForAlias(synchronizerAlias)
      .map { synchronizerId =>
        val removedO = connectedSynchronizers.psidFor(synchronizerId).flatMap { psid =>
          syncCrypto.remove(psid)
          connectedSynchronizersHealth.remove(psid)
          connectedSynchronizers.remove(psid)
        }
        removedO match {
          case Some(connectedSynchronizer) =>
            logger.info(s"Disconnecting connected synchronizer ${connectedSynchronizer.psid}")
            Try(LifeCycle.close(connectedSynchronizer)(logger)) match {
              case Success(_) =>
                logger.info(show"Disconnected from $synchronizerAlias")
              case Failure(ex) =>
                if (parameters.exitOnFatalFailures)
                  FatalError.exitOnFatalError(
                    show"Failed to disconnect from $synchronizerAlias due to an exception",
                    ex,
                    logger,
                  )
                else throw ex
            }
          case None =>
            logger.info(show"Nothing to do, as we are not connected to $synchronizerAlias")
        }
      }
      .toRight(SyncServiceError.SyncServiceUnknownSynchronizer.Error(synchronizerAlias))
  }

  /** Disconnect from all connected synchronizers. */
  def disconnectSynchronizers()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SyncServiceError, Unit] =
    // Unbounded: a participant is connected to a few synchronizers.
    MonadUtil.parTraverseUnbounded_(
      connectedSynchronizers.lsids.toList
        .mapFilter(aliasManager.aliasForSynchronizerId)
        .distinct
    )(disconnectSynchronizer)

  /** Start the upgrade of the participant to the successor (automatic workflow).
    *
    * Prerequisite:
    *   - Time on the current synchronizer has reached the upgrade time.
    *   - Successor is registered.
    *
    * Note: The upgrade involves operations that are retried, so the method can take some time to
    * complete.
    */
  override def performLsu(
      currentPsid: PhysicalSynchronizerId,
      synchronizerSuccessor: SynchronizerSuccessor,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
    logger.info(s"Starting upgrade from $currentPsid to ${synchronizerSuccessor.psid}")

    for {
      persistentState <- EitherT.fromEither[FutureUnlessShutdown](
        syncPersistentStateManager
          .get(currentPsid)
          .toRight(LsuError.Internal.Error(s"Unable to get persistent state for $currentPsid"))
      )

      alias <- EitherT.fromEither[FutureUnlessShutdown](
        syncPersistentStateManager
          .aliasForSynchronizerId(currentPsid.logical)
          .toRight(
            LsuError.Internal.Error(s"Unable to find alias for synchronizer ${currentPsid.logical}")
          )
      )

      event <- persistentState.sequencedEventStore
        .find(SearchCriterion.Latest)
        .leftMap(_ =>
          LsuError.Internal
            .Error("The sequencer event store is empty. Was the upgrade performed already?")
        )

      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        event.timestamp >= synchronizerSuccessor.upgradeTime,
        // Internal error because preconditions of the method have been violated
        LsuError.Internal.Error(
          s"Upgrade time ${synchronizerSuccessor.upgradeTime} not reached: last event in the sequenced event store has timestamp ${event.timestamp}"
        ),
      )

      successorPsid <- EitherT.fromEither[FutureUnlessShutdown](
        synchronizerSuccessor.psid
          .parseAsPhysical()
          .leftMap(err =>
            // Internal error because preconditions of the method have been violated
            LsuError.Internal.Error(
              OpaquePhysicalSynchronizerId.unparseablePSIdMessage(synchronizerSuccessor, err)
            )
          )
      )

      upgrader = new AutomaticLogicalSynchronizerUpgrade(
        synchronizerConnectionConfigStore,
        ledgerApiIndexer,
        syncPersistentStateManager,
        connectQueue,
        connectedSynchronizers,
        connectSynchronizer = tc =>
          connectSynchronizer(
            alias,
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
        disconnectSynchronizer = disconnectSynchronizer(alias)(_),
        metrics,
        pendingLsuOperationsStore,
        parameters.lsuConfig,
        loggerFactory.append("lsu", synchronizerSuccessor.psid.suffix),
        parameters.acsCommitments.doDisableOldAcsCommitmentProcessor,
      )(FullAutomaticLsuRequest(alias, currentPsid, synchronizerSuccessor, successorPsid))

      _ <- upgrader.upgrade()
    } yield ()
  }

  /** Perform a manual LSU. This method should ONLY be used when the following two conditions are
    * met:
    *   - The participant node missed the upgrade on the old synchronizer, and
    *   - The old synchronizer has been decommissioned in the meantime.
    *
    * After the upgrade has been done, other repair operations might need to be done. This includes
    * manually repairing the ACS to account for missed activity on both the old and new
    * synchronizer.
    */
  def performLateLsu(
      request: LateLsuRequest
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    for {
      // Leftover successor state can hold outdated topology, which the late LSU would then use.
      leftover <- EitherT.right[LsuError](
        syncPersistentStateManager.hasStateWithoutConnectionConfig(request.successorPsid)
      )
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        !leftover,
        LsuError.LeftoverSuccessorState.Error(request.successorPsid): LsuError,
      )
      _ <- validateSequencerConnection(
        request.successorConfig,
        request.successorConnectionValidation,
      )
        .leftMap(err => LsuError.SynchronizerConnection.Error(err.toString))
      _ <-
        new UncheckedLateLogicalSynchronizerUpgrade(
          synchronizerConnectionConfigStore,
          connectQueue,
          connectedSynchronizers,
          disconnectSynchronizer =
            disconnectSynchronizer(request.successorConfig.synchronizerAlias)(_),
          metrics,
          pendingLsuOperationsStore,
          parameters.lsuConfig,
          loggerFactory.append("lsu", request.successorPsid.suffix),
        )(request.into[LogicalSynchronizerUpgrade.LateLsuRequest].enableMethodAccessors.transform)
          .upgrade()
    } yield ()

  def performManualLsu(
      manualLsuRequest: ManualLsuRequest
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit] =
    for {
      alias <- EitherT.fromEither[FutureUnlessShutdown](
        syncPersistentStateManager
          .aliasForSynchronizerId(manualLsuRequest.lsid)
          .toRight(
            LsuError.MalformedRequest
              .Error(s"Unable to find alias for synchronizer ${manualLsuRequest.lsid}")
          )
      )

      _ <- ManualLogicalSynchronizerUpgrade.upgrade(
        synchronizerConnectionConfigStore,
        ledgerApiIndexer,
        connectQueue,
        connectedSynchronizers,
        connectSynchronizer = tc =>
          connectSynchronizer(
            alias,
            keepRetrying = true,
            connectSynchronizer = ConnectSynchronizer.Connect,
            onboardingTransactions = None,
          )(tc),
        disconnectSynchronizer = disconnectSynchronizer(alias)(_),
        metrics,
        pendingLsuOperationsStore,
        parameters.lsuConfig,
        loggerFactory,
      )(alias, manualLsuRequest)
    } yield ()

  // Write health requires the ability to transact, i.e. connectivity to at least one synchronizer and HA-activeness.
  def currentWriteHealth(): HealthStatus = {
    val existsReadySynchronizer = connectedSynchronizers.snapshot.exists { case (_, sync) =>
      sync.ready
    }
    if (existsReadySynchronizer && isActive()) HealthStatus.healthy else HealthStatus.unhealthy
  }

  def computeTotalLoad: Int = connectedSynchronizers.snapshot.foldLeft(0) {
    case (acc, (_, connectedSynchronizer)) =>
      acc + connectedSynchronizer.numberOfDirtyRequests()
  }

  private val emitWarningOnDetailLoggingAndHighLoad =
    (parameters.general.loggingConfig.eventDetails || parameters.general.loggingConfig.api.messagePayloads) && parameters.general.loggingConfig.api.warnBeyondLoad.nonEmpty

  def checkOverloaded(traceContext: TraceContext): Option[state.SubmissionResult] = {
    implicit val errorLogger: ErrorLoggingContext =
      ErrorLoggingContext.fromTracedLogger(logger)(traceContext)
    val load = computeTotalLoad
    if (emitWarningOnDetailLoggingAndHighLoad) {
      parameters.general.loggingConfig.api.warnBeyondLoad match {
        case Some(warnBeyondLoad) if load > warnBeyondLoad =>
          logger.warn(
            "Your detailed API event logging is turned on but you are doing quite a few concurrent requests. Please note that detailed event logging comes with a performance penalty."
          )(traceContext)
        case _ =>
      }
    }
    resourceManagementService.checkOverloaded(load)
  }

  override def onClosed(): Unit = {

    connectedSynchronizersHealth.clear()

    val queues = Seq(connectQueue, pureHandshakesQueue)

    val instances = queues ++ connectedSynchronizers.snapshot.values.toSeq

    LifeCycle.close(instances)(logger)
  }

  override def toString: String = s"SynchronizerConnectionsManager($participantId)"

  def getConnectedSynchronizers(
      request: SyncService.ConnectedSynchronizerRequest
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[SyncService.ConnectedSynchronizerResponse] = {
    def connectedSynchronizerInfo(
        synchronizerAlias: SynchronizerAlias,
        synchronizerId: PhysicalSynchronizerId,
        topologyClient: SynchronizerTopologyClient,
    ): FutureUnlessShutdown[Option[ConnectedSynchronizerResponse.ConnectedSynchronizer]] =
      for {
        topology <- topologyClient.currentSnapshotApproximation
        // Find the attributes for the party if one is passed in, and if we can find it in topology
        attributesO <- request.party.flatTraverse(party =>
          topology
            .hostedOn(
              Set(party),
              participantId = request.participantId.getOrElse(participantId),
            )
            .map(_.get(party))
        )
      } yield attributesO
        .map(attributes =>
          ConnectedSynchronizerResponse.ConnectedSynchronizer(
            synchronizerAlias,
            synchronizerId,
            Some(attributes.permission),
          )
        )
        .orElse(
          // Return the connected synchronizer without party information only when no party was requested
          Option.when(request.party.isEmpty) {
            ConnectedSynchronizerResponse.ConnectedSynchronizer(
              synchronizerAlias,
              synchronizerId,
              None,
            )
          }
        )

    val result = readySynchronizers
      // keep only healthy synchronizers
      .collect {
        case (synchronizerAlias, (synchronizerId, submissionReady)) if submissionReady.unwrap =>
          syncCrypto.ips.forSynchronizer(synchronizerId) match {
            case Some(topologyClient) =>
              connectedSynchronizerInfo(synchronizerAlias, synchronizerId, topologyClient)
            case None =>
              // The synchronizer is being disconnected concurrently: its topology client is removed
              // before the synchronizer itself is removed from the connected synchronizers.
              logger.debug(
                s"Skipping synchronizer `$synchronizerId` with alias $synchronizerAlias as it is being disconnected"
              )
              FutureUnlessShutdown.pure(None)
          }
      }.toSeq

    FutureUnlessShutdown.sequence(result).map(_.flatten).map(ConnectedSynchronizerResponse.apply)
  }
}

object SynchronizerConnectionsManager {
  type ConnectionListener = Traced[SynchronizerId] => Unit

  /** A handle to remove/unsubscribe the synchronizer connection listener
    */
  class ConnectionListenerHandle(closeAction: () => Unit) extends AutoCloseable {
    override def close(): Unit = closeAction()
  }

  sealed trait ConnectSynchronizer extends Product with Serializable {

    /** Whether to start processing for a connected synchronizer. */
    def startConnectedSynchronizer: Boolean

    /** Whether the synchronizer is added in the `connectedSynchronizersMap` map */
    def markSynchronizerAsConnected: Boolean
  }

  object ConnectSynchronizer {
    // Normal use case: do everything
    case object Connect extends ConnectSynchronizer {
      override def startConnectedSynchronizer: Boolean = true

      override def markSynchronizerAsConnected: Boolean = true
    }

    /*
    This is used with reconnectSynchronizers.
    Because of the comment
      we need to start all synchronizers concurrently in order to avoid the reassignment processing
    then we need to be able to delay starting the processing on the connected synchronizer.
     */
    case object ReconnectSynchronizers extends ConnectSynchronizer {
      override def startConnectedSynchronizer: Boolean = false

      override def markSynchronizerAsConnected: Boolean = true
    }

    /*
      Used when we only want to do the handshake (get the synchronizer parameters) and do not connect to the synchronizer.
     */
    case object HandshakeOnly extends ConnectSynchronizer {
      override def startConnectedSynchronizer: Boolean = false

      override def markSynchronizerAsConnected: Boolean = false
    }
  }

  private final case class AttemptReconnect(
      alias: SynchronizerAlias,
      last: CantonTimestamp,
      retryDelay: Duration,
      trace: TraceContext,
  ) {
    val earliest: CantonTimestamp = last.plusMillis(retryDelay.toMillis)
  }

  /** Store the connected synchronizers.
    *
    * Updates to this class should be synchronizer via the single execution queue.
    *
    * Invariants:
    *   - Only one psid per lsid
    *   - Throws if invariants do not hold
    */
  final class ConnectedSynchronizers() extends ConnectedSynchronizersLookup {

    /** These two maps should stay private. Read-only interface is provided by
      * [[ConnectedSynchronizersLookup]]
      *
      * Reads and writes are synchronized using the logs. As such, we don't use thread safe
      * collections.
      */
    private val connected: mutable.HashMap[PhysicalSynchronizerId, ConnectedSynchronizer] =
      mutable.HashMap.empty
    private val lsidToPsid: BiMap[SynchronizerId, PhysicalSynchronizerId] = HashBiMap.create
    private val lock = new Mutex()

    def get(psid: PhysicalSynchronizerId): Option[ConnectedSynchronizer] =
      lock.exclusive(connected.get(psid))

    def get(lsid: SynchronizerId): Option[ConnectedSynchronizer] =
      lock.exclusive(Option(lsidToPsid.get(lsid)).flatMap(connected.get))

    override def getAcsInspection(synchronizerId: SynchronizerId): Option[AcsInspection] =
      get(synchronizerId).map(_.persistent.acsInspection)

    override def isConnected(synchronizerId: SynchronizerId): Boolean = get(synchronizerId).nonEmpty

    override def isConnectedToAny: Boolean = lock.exclusive(connected.nonEmpty)

    def lsids: Set[SynchronizerId] = lock.exclusive(lsidToPsid.keySet().asScala.toSet)
    def psids: Set[PhysicalSynchronizerId] = lock.exclusive(lsidToPsid.values().asScala.toSet)
    def snapshot: Map[PhysicalSynchronizerId, ConnectedSynchronizer] =
      lock.exclusive(connected.toMap)

    def tryAdd(connectedSynchronizer: ConnectedSynchronizer): Unit = {
      val lsid = connectedSynchronizer.psid.logical
      val psid = connectedSynchronizer.psid

      lock.exclusive {
        if (connected.isDefinedAt(psid))
          throw new IllegalArgumentException(
            s"Cannot add $psid because the node is already connected to it"
          )

        if (lsidToPsid.containsKey(lsid))
          throw new IllegalArgumentException(
            s"Cannot add $psid because the node is already connected to $lsid"
          )

        connected.addOne(psid -> connectedSynchronizer)
        lsidToPsid.put(lsid, psid).discard
      }
    }

    def remove(psid: PhysicalSynchronizerId): Option[ConnectedSynchronizer] =
      lock.exclusive {
        lsidToPsid.remove(psid.logical)
        connected.remove(psid)
      }
  }

  sealed trait PerformLsuHandler {
    def performLsu(
        psid: PhysicalSynchronizerId,
        successor: SynchronizerSuccessor,
    )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit]
  }

  final case class NoAutomaticLsuHandler(logger: TracedLogger)(implicit ec: ExecutionContext)
      extends PerformLsuHandler {
    override def performLsu(
        psid: PhysicalSynchronizerId,
        successor: SynchronizerSuccessor,
    )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, LsuError, Unit] = {
      logger.info(
        """Automatic logical synchronizer upgrade is disabled, so the upgrade will not be performed automatically.
          |Adjust `<node>.parameters.automatically-perform-lsu = true` and restart the node
          |or consult the documentation to perform manual upgrade.""".stripMargin
      )
      EitherT.pure[FutureUnlessShutdown, LsuError](())
    }
  }
}
