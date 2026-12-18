// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.pool

import cats.Eq
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functorFilter.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeDouble, NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{Crypto, SynchronizerCrypto}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.health.{HealthListener, HealthQuasiComponent}
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle, PromiseUnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.SequencerConnectionPoolMetrics
import com.digitalasset.canton.networking.grpc.ClientChannelParams
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.SequencerConnections
import com.digitalasset.canton.sequencing.authentication.AuthenticationTokenManagerConfig
import com.digitalasset.canton.sequencing.client.pool.Connection.ConnectionConfig
import com.digitalasset.canton.sequencing.client.pool.InternalSequencerConnection.{
  ConnectionAttributes,
  SequencerConnectionState,
}
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool.{
  SequencerConnectionPoolConfig,
  SequencerConnectionPoolError,
  SequencerConnectionPoolHealth,
}
import com.digitalasset.canton.sequencing.client.pool.SequencerPenalties.PenaltyKind
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration, WallClock}
import com.digitalasset.canton.topology.{Member, PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.{TraceContext, TracingConfig}
import com.digitalasset.canton.util.{
  ErrorUtil,
  FutureUnlessShutdownUtil,
  LoggerUtil,
  Mutex,
  SingleUseCell,
}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{SequencerAlias, checked}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import org.apache.pekko.stream.Materializer

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.{immutable, mutable}
import scala.concurrent.ExecutionContextExecutor
import scala.math.Ordering.Implicits.infixOrderingOps
import scala.util.Random

class SequencerConnectionPoolImpl private[sequencing] (
    private val initialConfig: SequencerConnectionPoolConfig,
    connectionFactory: InternalSequencerConnectionFactory,
    clock: Clock,
    authConfig: AuthenticationTokenManagerConfig,
    member: Member,
    crypto: Crypto,
    seedForRandomnessO: Option[Long],
    metrics: SequencerConnectionPoolMetrics,
    override val metricsContext: MetricsContext,
    futureSupervisor: FutureSupervisor,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContextExecutor, esf: ExecutionSequencerFactory, materializer: Materializer)
    extends SequencerConnectionPool {

  import SequencerConnectionPoolImpl.*

  /** Use a wall clock for scheduling restart delays, so that the pool can make progress even in
    * tests that use static time without explicitly advancing the time
    */
  private val wallClock = new WallClock(timeouts, loggerFactory)

  /** Reference to the currently active configuration */
  private val configRef = new AtomicReference[SequencerConnectionPoolConfig](initialConfig)

  /** Flag indicating whether the connection pool has been started */
  private val startedRef = new AtomicBoolean(false)

  /** The pool itself, as a sequence of connections per sequencer ID */
  private val pool = mutable.Map[SequencerId, NonEmpty[Seq[SequencerConnection]]]()

  /** Tracks the configured connections, along with their validated status */
  private val trackedConnections: mutable.Map[InternalSequencerConnection, Boolean] =
    mutable.HashMap[InternalSequencerConnection, Boolean]()

  /** Penalties of the sequencers, used to prefer the sequencers with the lowest penalties in
    * connection selection.
    */
  private val penalties = new SequencerPenalties(loggerFactory)

  @VisibleForTesting
  override def connectionPenalties: Map[SequencerId, NonNegativeDouble] = penalties.snapshot

  /** Bootstrap information once the pool has been initialized */
  private val bootstrapCell = new SingleUseCell[BootstrapInfo]

  /** Used to provide randomness in connection selection */
  private val random = seedForRandomnessO.fold(new Random)(new Random(_))

  /** Used to synchronize access to the mutable structures [[pool]] and [[trackedConnections]]
    */
  private val lock = new Mutex()

  /** Promise that is satisfied when the pool completes initialization, or the
    * [[com.digitalasset.canton.config.ProcessingTimeout.sequencerInfo]] timeout value has elapsed
    */
  private val initializedP = {
    import TraceContext.Implicits.Empty.*
    PromiseUnlessShutdown
      .supervised[Either[SequencerConnectionPoolError, Unit]](
        "connection-pool-initialization",
        futureSupervisor,
      )
  }

  override def config: SequencerConnectionPoolConfig = configRef.get

  override val health: SequencerConnectionPoolHealth = new SequencerConnectionPoolHealth(
    name = "sequencer-connection-pool",
    associatedHasRunOnClosing = this,
    logger = logger,
  )

  override def getConnectionsHealthStatus: Seq[HealthQuasiComponent] =
    lock.exclusive {
      trackedConnections.toSeq.map { case (connection, _) => connection.health }
    }

  @VisibleForTesting
  override def contents: Map[SequencerId, Set[SequencerConnection]] =
    lock.exclusive {
      pool.view.mapValues(_.toSet).toMap
    }

  override def physicalSynchronizerIdO: Option[PhysicalSynchronizerId] =
    bootstrapCell.get.map(_.synchronizerId)

  override def staticSynchronizerParametersO: Option[StaticSynchronizerParameters] =
    bootstrapCell.get.map(_.staticParameters)

  private implicit val mc: MetricsContext = metricsContext

  metrics.trustThreshold.updateValue(config.trustThreshold.value)

  override def start()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SequencerConnectionPoolError, Unit] = {
    if (startedRef.getAndSet(true)) {
      logger.debug("Connection pool already started -- ignoring")
    } else {
      logger.debug(s"Starting connection pool")
      setupInitializationTimeout()
      schedulePenaltyDecay()

      updateTrackedConnections(
        toBeAdded = config.connections,
        toBeRemoved = Set.empty,
      )
    }

    EitherT(initializedP.futureUS)
  }

  private def setupInitializationTimeout()(implicit traceContext: TraceContext): Unit = {
    val initializationTimeout = timeouts.sequencerInfo

    def signalTimeout(): Unit = {
      // Only report connection errors of connections that failed to validate
      // connection name -> failure reason
      val connectionErrors = lock.exclusive {
        trackedConnections.toSeq.mapFilter { case (connection, validated) =>
          Option
            .when(!validated)(
              connection.lastFailureReason.map(connection.config.name -> _)
            )
            .flatten
        }
      }

      val timeoutMessage = {
        val main = s"Connection pool failed to initialize within " +
          s"${LoggerUtil.roundDurationForHumans(initializationTimeout.duration)}"
        val errors = NonEmpty.from(connectionErrors) match {
          case Some(errors) =>
            val lines =
              Seq("", "Connection errors:") ++ errors.map { case (name, error) =>
                s"- $name: $error"
              }
            lines.mkString("\n")
          case None => ""
        }
        s"$main$errors"
      }

      if (initializedP.outcome(Left(SequencerConnectionPoolError.TimeoutError(timeoutMessage)))) {
        logger.info(s"$timeoutMessage -- closing the pool")
        close()
      }
    }

    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      wallClock.scheduleAfter(
        _ => signalTimeout(),
        s"${getClass.getName}: setup timeout",
        initializationTimeout.asJavaApproximation,
      ),
      s"connection-pool-initialization-timeout",
    )
  }

  /** Periodically decay the penalties of the sequencers in the pool. Take parameters from the
    * current configuration, so that updates take effect from the next run.
    */
  private def schedulePenaltyDecay()(implicit traceContext: TraceContext): Unit = {
    def decayPenalties(): Unit =
      if (!isClosing) {
        // Take the lock to ensure that `getConnections` sees a uniformly applied decay
        lock.exclusive {
          val penaltyConfig = config.sequencerConnectionPenaltyConfig
          penalties.decay(
            factor = penaltyConfig.decayFactor,
            zeroThreshold = penaltyConfig.zeroThreshold,
          )
        }

        schedulePenaltyDecay()
      }

    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      wallClock.scheduleAfter(
        _ => decayPenalties(),
        s"${getClass.getName}: penalty decay",
        config.sequencerConnectionPenaltyConfig.decayInterval.duration,
      ),
      "connection-pool-penalty-decay",
    )
  }

  /** Determine whether the connection pool can still reach the given threshold, ignoring the
    * `ignored` connections and considering an additional `extraUndecided` number of undecided
    * connections.
    */
  private def isThresholdStillReachableInternal(
      threshold: PositiveInt,
      ignored: Set[ConnectionConfig] = Set.empty,
      extraUndecided: NonNegativeInt = NonNegativeInt.zero,
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionPoolError.ThresholdUnreachableError, Unit] =
    lock.exclusive {
      // Grab all information at once to prevent a race condition if a connection is validated between the next calls
      val (nonFatalAttributes, fatalErrors) = trackedConnections.toSeq
        .filter { case (connection, _validated) => !ignored.contains(connection.config) }
        .partitionMap { case (connection, _validated) =>
          Either.cond(
            connection.health.getState.isFatal,
            connection.config.name -> connection.lastFailureReason.getOrElse("N/A"),
            connection.attributes,
          )
        }

      // Number of unique sequencer IDs that have been validated at some point, differentiated by bootstrap
      val validatedSequencerIds = nonFatalAttributes.flatten.toSet
        .groupMap(BootstrapInfo.fromAttributes)(_.sequencerId)
        .values
        .map(_.size)
      // Maximum of these
      val maxValidatedSequencerIds = validatedSequencerIds.maxOption.getOrElse(0)
      // Number of connection that have not yet been validated (and therefore have not yet determined their sequencer ID)
      val undecided = nonFatalAttributes.count(_.isEmpty)

      val isReachable =
        maxValidatedSequencerIds + undecided + extraUndecided.unwrap >= threshold.unwrap

      logger.debug(
        s"isThresholdStillReachable = $isReachable: threshold = $threshold; ignored = ${ignored.size} -> "
          + s"validatedSequencerIds = $validatedSequencerIds; undecided = $undecided + $extraUndecided"
      )

      lazy val message = {
        val main = s"Trust threshold of $threshold is no longer reachable"
        val errors = NonEmpty.from(fatalErrors) match {
          case Some(errors) =>
            val lines =
              Seq("", "Fatal errors:") ++ errors.map { case (name, error) => s"- $name: $error" }
            lines.mkString("\n")
          case None => ""
        }
        s"$main$errors"
      }
      Either.cond(
        isReachable,
        (),
        SequencerConnectionPoolError.ThresholdUnreachableError(
          message,
          maxValidatedSequencerIds + undecided + extraUndecided.unwrap,
        ),
      )
    }

  override def isThresholdStillReachable(
      threshold: PositiveInt,
      ignored: Set[SequencerId],
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionPoolError.ThresholdUnreachableError, Unit] = {
    import cats.syntax.functorFilter.*
    lock.exclusive {
      val connectionConfigs = trackedConnections.keys.toSeq.mapFilter(connection =>
        connection.attributes.flatMap(attr =>
          Option.when(ignored.contains(attr.sequencerId))(connection.config)
        )
      )
      isThresholdStillReachableInternal(threshold, connectionConfigs.toSet)
    }
  }

  private def updateTrackedConnections(
      toBeAdded: immutable.Iterable[ConnectionConfig],
      toBeRemoved: Set[ConnectionConfig],
  )(implicit traceContext: TraceContext): Unit =
    lock.exclusive {
      val removedConnections =
        trackedConnections.keySet.filter(connection => toBeRemoved.contains(connection.config))
      val newConnections = toBeAdded.map(connectionFactory.create)

      trackedConnections.filterInPlace { case (connection, _) =>
        !removedConnections.contains(connection)
      }
      removedConnections.foreach { connection =>
        removeConnectionFromPool(connection)
      }
      // Newly created connections are not yet validated
      trackedConnections.addAll(newConnections.map(_ -> false))

      // Clear the penalties of the sequencers that are no longer configured.
      // It is not necessarily all the sequencers referenced in `removedConnections`, because a sequencer
      // can have multiple connections.
      val remainingSequencerIds = trackedConnections.keySet.flatMap(_.attributes.map(_.sequencerId))
      val possiblyRemovedSequencerIds = removedConnections.flatMap(_.attributes.map(_.sequencerId))
      val sequencerIdsToRemove = possiblyRemovedSequencerIds.diff(remainingSequencerIds)
      penalties.remove(sequencerIdsToRemove)
      metrics.removePenaltyMetricForSequencer(
        sequencerIdsToRemove.map(_.uid.toProtoPrimitive).toSet,
        mc.labels.get("psid"),
      )

      metrics.trackedConnections.updateValue(trackedConnections.size)

      // Note that the following calls to `connection.fatal` and `startConnection` can potentially trigger
      // further processing via health state changes and modify the tracked connections or the pool.
      // Even if this happens in the same thread, it does not interfere with our processing.
      removedConnections.foreach { connection =>
        connection.fatal("Removed from configuration")
      }

      metrics.removeMetricsForConnection(toBeRemoved.map(_.name), mc.labels.get("psid"))

      // If start() or updateConfig() is called after the pool has been closed, we don't want to start new connections
      if (!isClosing) {
        newConnections.map(new ConnectionHandler(_)).foreach(_.startConnection())
      }
    }

  private class ConnectionHandler(connection: InternalSequencerConnection) extends NamedLogging {
    protected override val loggerFactory: NamedLoggerFactory =
      SequencerConnectionPoolImpl.this.loggerFactory
        .append("connection", s"${connection.config.name}")

    /** @param scheduled
      *   Indicates that a restart has already been scheduled for this connection
      * @param delay
      *   Current restart delay. It grows exponentially at every restart, and is reset to the
      *   minimum when a connection fails after having been validated for at least the minimum
      *   stable duration (see [[updateRestartData]]).
      * @param initialStartTimeO
      *   Time at which the connection was first started after its last successful validation.
      * @param validatedSinceO
      *   Time at which the connection was last validated, if it is currently validated
      */
    private case class RestartData(
        scheduled: Boolean,
        delay: NonNegativeFiniteDuration,
        initialStartTimeO: Option[CantonTimestamp],
        validatedSinceO: Option[CantonTimestamp],
    )

    private val restartDataRef = new AtomicReference[RestartData](
      RestartData(
        scheduled = false,
        delay = config.minRestartConnectionDelay,
        initialStartTimeO = None,
        validatedSinceO = None,
      )
    )

    private def markValidatedSince(): Unit = {
      // Calling `clock.now` outside `getAndUpdate` to avoid any side effect the actual clock implementation may have
      val now = wallClock.now

      restartDataRef.getAndUpdate {
        case current @ RestartData(_, _, _, None) =>
          current.copy(validatedSinceO = Some(now))
        case other => other
      }.discard
    }

    /** Update the restart delay and clear the timings. The restart delay is reset only if the
      * connection stayed validated for at least `minStableConnectionDuration`. Otherwise, we
      * continue the backoff.
      */
    private def updateRestartData(): Unit = {
      val now = wallClock.now
      val currentConfig = config

      restartDataRef.getAndUpdate { current =>
        val isStable = current.validatedSinceO.forall(validatedSince =>
          (now - validatedSince).compareTo(currentConfig.minStableConnectionDuration.duration) >= 0
        )
        val newDelay = if (isStable) currentConfig.minRestartConnectionDelay else current.delay
        current.copy(delay = newDelay, initialStartTimeO = None, validatedSinceO = None)
      }.discard
    }

    private def scheduleRestart()(implicit traceContext: TraceContext): Unit = {
      val RestartData(restartAlreadyScheduled, delay, initialStartTimeO, _) =
        restartDataRef.getAndUpdate {
          case current @ RestartData(false, delay, _, _) =>
            current.copy(
              scheduled = true,
              // Exponentially backoff the restart delay, bounded by the max
              delay = (delay * NonNegativeInt.two).min(config.maxRestartConnectionDelay),
            )
          case other => other
        }

      initialStartTimeO.foreach { initialStartTime =>
        val durationSinceInitialStart = wallClock.now - initialStartTime
        if (
          durationSinceInitialStart.compareTo(config.warnConnectionValidationDelay.duration) > 0
        ) {
          logger.warn(
            s"Connection has failed validation since $initialStartTime" +
              s" (${LoggerUtil.roundDurationForHumans(durationSinceInitialStart)} ago)." +
              s" Last failure reason: \"${connection.lastFailureReason.getOrElse("N/A")}\""
          )
        }
      }

      if (restartAlreadyScheduled)
        logger.debug("Restart already scheduled -- ignoring")
      else {
        logger.info(
          s"Scheduling restart after ${LoggerUtil.roundDurationForHumans(delay.duration)}"
        )
        FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
          wallClock
            .scheduleAfter(
              _ => restart(),
              s"${getClass.getName}: scheduling restart",
              delay.duration,
            ),
          s"restart-connection-${connection.name}",
        )
      }
    }

    private def restart()(implicit traceContext: TraceContext): Unit =
      if (!isClosing) {
        if (restartDataRef.getAndUpdate(_.copy(scheduled = false)).scheduled) {
          logger.debug("Restarting")
          startConnection()
        }
      }

    def startConnection()(implicit traceContext: TraceContext): Unit = {
      // Calling `clock.now` outside `getAndUpdate` to avoid any side effect the actual clock implementation may have
      val now = wallClock.now

      restartDataRef.getAndUpdate {
        case current @ RestartData(_, _, initialStartTimeO, _) if initialStartTimeO.isEmpty =>
          current.copy(initialStartTimeO = Some(now), validatedSinceO = None)
        case other => other.copy(validatedSinceO = None)
      }.discard

      connection
        .start()
        .valueOr(err => logger.warn(s"Failed to start connection ${connection.name}: $err"))
    }

    private def register(): Unit =
      connection.health
        // We register on high priority to ensure that the pool is notified first of closing connections,
        // before propagating the state to other clients.
        // Indeed, clients of the pool are likely to register on a connection to be notified when it has stopped.
        // As a consequence of the notification, they will request a new connection. If they are notified before the
        // connection pool itself, they may receive the same connection again since the pool has not yet removed it
        // from its contents. Then they will register, be notified that it is bad, request a new one, etc.
        .registerHighPriorityOnHealthChange(new HealthListener {
          override def name: String = s"SequencerConnectionPool-${connection.name}"

          override def poke()(implicit traceContext: TraceContext): Unit = {
            val state = connection.health.getState
            logger.debug(s"Poked with state $state")

            state match {
              case SequencerConnectionState.Validated =>
                markValidatedSince()
                processValidatedConnection(connection)

              case SequencerConnectionState.Stopped(_) =>
                removeConnectionFromPool(connection, actionIfPresent = updateRestartData())
                if (!isClosing) scheduleRestart()

              // For any other state, ensure the connection is not in the pool
              case SequencerConnectionState.Fatal(_) | SequencerConnectionState.Initial |
                  SequencerConnectionState.Starting | SequencerConnectionState.Started |
                  SequencerConnectionState.Stopping(_) =>
                if (state.isFatal)
                  checkIfThresholdIsStillReachable(config.trustThreshold)
                removeConnectionFromPool(connection, actionIfPresent = updateRestartData())
            }
          }
        })
        .discard[Boolean]

    register()
  }

  override def updateConfig(
      newConfig: SequencerConnectionPoolConfig
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerConnectionPoolError.InvalidConfigurationError, Unit] =
    lock.exclusive {
      val currentConfig = config
      val newThreshold = newConfig.trustThreshold
      val poolNotInitialized = bootstrapCell.get.isEmpty

      for {
        _ <- newConfig.validate
        _ <- Either.cond(
          newConfig.expectedPsidO === currentConfig.expectedPsidO,
          (),
          SequencerConnectionPoolError.InvalidConfigurationError(
            "The expected physical synchronizer ID can only be changed during a node restart."
          ),
        )

        changedConnections = currentConfig.changedConnections(newConfig)

        // Check whether the trust threshold is reachable with the new configuration
        _ <-
          isThresholdStillReachableInternal(
            newThreshold,
            // The removed connections don't count
            ignored = changedConnections.removed,
            // The added connections are so far undecided
            extraUndecided = NonNegativeInt.tryCreate(changedConnections.added.size),
          ).leftMap(_ =>
            SequencerConnectionPoolError.InvalidConfigurationError(
              s"Trust threshold $newThreshold cannot be reached"
            )
          )

        // Check whether the new threshold is now reached, which can only happen if it was lowered
        bootstrapIfThresholdReachedO <-
          if (poolNotInitialized && newThreshold < currentConfig.trustThreshold) {
            getBootstrapIfThresholdReached(
              newThreshold,
              // Removed connections must not be counted.
              // We don't remove them yet from the tracked connections in case many bootstraps reach the
              // threshold and the config gets rejected.
              ignored = changedConnections.removed,
            )
              .leftMap(SequencerConnectionPoolError.InvalidConfigurationError.apply)
          } else {
            Right(None)
          }
      } yield {
        configRef.set(newConfig)
        logger.info(s"Configuration updated to: $newConfig")

        metrics.trustThreshold.updateValue(config.trustThreshold.value)

        // If the trust threshold is now reached, process it
        bootstrapIfThresholdReachedO.foreach(initializePool)

        logger.debug(
          s"Configuration update triggers the following connection changes: $changedConnections"
        )
        updateTrackedConnections(
          toBeAdded = changedConnections.added,
          toBeRemoved = changedConnections.removed,
        )
      }
    }

  private def markValidated(
      connection: InternalSequencerConnection
  )(implicit traceContext: TraceContext): Unit = {
    lock.exclusive {
      require(trackedConnections.contains(connection))
      trackedConnections.update(connection, true)
    }
    checkIfThresholdIsStillReachable(config.trustThreshold)
  }

  private def checkIfThresholdIsStillReachable(
      threshold: PositiveInt
  )(implicit traceContext: TraceContext): Unit =
    if (!isClosing) {
      isThresholdStillReachableInternal(threshold).leftMap { error =>
        logger.info(error.error)
        if (initializedP.outcome(Left(error))) {
          // Close if we have not yet initialized
          logger.info("Connection pool failed to initialize -- closing")
          close()
        }
      }.discard
    }

  /** Check whether a group of validated connections reaches the threshold
    *
    * @param ignored
    *   Connection configs which should be ignored for checking the threshold
    * @return
    *   Either an optional bootstrap info if the threshold is reached, or an error if more than one
    *   bootstrap info has reached the threshold.
    */
  private def getBootstrapIfThresholdReached(
      threshold: PositiveInt,
      ignored: Set[ConnectionConfig] = Set.empty,
  ): Either[String, Option[BootstrapInfo]] = {
    // No need to synchronize here as all callers have already acquired the lock

    val attributesOfValidatedConnections = trackedConnections.toSeq.mapFilter {
      case (connection, validated) if validated && !ignored.contains(connection.config) =>
        checked(Some(connection.tryAttributes))
      case _ => None
    }.toSet
    // We build this map for every check as it makes it easier to handle adding and removing connections.
    // If this becomes a concern, we can optimize it in the future.
    val bootstrapToSequencerIds = attributesOfValidatedConnections
      .groupMap(BootstrapInfo.fromAttributes)(_.sequencerId)

    bootstrapToSequencerIds.toSeq.mapFilter {
      case (bootstrapInfo, sequencerIds) if sequencerIds.sizeIs >= threshold.unwrap =>
        Some(bootstrapInfo)
      case _ => None
    } match {
      case Seq() => Right(None)
      case Seq(bootstrapInfo) => Right(Some(bootstrapInfo))
      case many =>
        Left(
          s"Trust threshold of $threshold is reached with multiple bootstrap infos: $many." +
            s" Please configure a higher trust threshold."
        )
    }
  }

  private def initializePool(
      bootstrapInfo: BootstrapInfo
  )(implicit traceContext: TraceContext): Unit =
    // No need to synchronize here as all callers have already acquired the lock
    bootstrapCell.putIfAbsent(bootstrapInfo) match {
      case None =>
        logger.debug(
          s"Trust threshold of ${config.trustThreshold} reached with $bootstrapInfo"
        )
        trackedConnections.foreach {
          case (connection, validated) if validated =>
            val attributes = checked(connection.tryAttributes)
            val bootstrapInfoFromConnection = BootstrapInfo.fromAttributes(attributes)

            if (bootstrapInfoFromConnection === bootstrapInfo) {
              addConnectionToPool(connection, attributes.sequencerId, attributes.staticParameters)
            } else {
              invalidBootstrap(connection, bootstrapInfo, bootstrapInfoFromConnection)
            }
          case _ =>
        }
        initializedP.outcome_(Right(()))

      case _ => ErrorUtil.invalidState("The pool has already been initialized")
    }

  override def nbSequencers: NonNegativeInt =
    lock.exclusive(NonNegativeInt.tryCreate(pool.size))

  override def nbConnections: NonNegativeInt =
    lock.exclusive(NonNegativeInt.tryCreate(pool.values.flatten.size))

  override def onClosed(): Unit = {
    val instances = lock.exclusive(trackedConnections.keySet.toSeq)

    initializedP.shutdown_()
    // We close the connections outside the critical section to avoid shutdown problems in case
    // it triggers health callbacks
    LifeCycle.close(instances)(logger)
    metrics.removeMetricsForAllConnections(mc.labels.get("psid"))
    metrics.removeAllSequencerPenaltyMetrics(mc.labels.get("psid"))
    super.onClosed()
  }

  private def processValidatedConnection(connection: InternalSequencerConnection)(implicit
      traceContext: TraceContext
  ): Unit =
    lock.exclusive {
      if (isClosing) connection.fatal("closing due to shutdown")
      else {
        val currentConfig = config
        val attributes = checked(connection.tryAttributes)
        val bootstrapInfo = BootstrapInfo.fromAttributes(attributes)

        logger.debug(s"Processing validated connection ${connection.name} with $bootstrapInfo")

        bootstrapCell.get match {
          case None =>
            if (currentConfig.expectedPsidO.forall(_ === attributes.physicalSynchronizerId)) {
              markValidated(connection)
              getBootstrapIfThresholdReached(currentConfig.trustThreshold)
                .valueOr(ErrorUtil.invalidState(_)) // We cannot reach the threshold multiple times
                .fold(
                  logger.debug(
                    s"Trust threshold of ${currentConfig.trustThreshold} not yet reached"
                  )
                )(initializePool)
            } else {
              val message =
                s"Invalid synchronizer: expected ${currentConfig.expectedPsidO}, got ${attributes.physicalSynchronizerId}"

              logger.warn(s"Connection ${connection.name}: $message. Closing connection.")
              connection.fatal(reason = message)
            }

          case Some(`bootstrapInfo`) =>
            addConnectionToPool(connection, attributes.sequencerId, attributes.staticParameters)

          case Some(currentBootstrapInfo) =>
            invalidBootstrap(connection, currentBootstrapInfo, bootstrapInfo)
        }
      }
    }

  private def invalidBootstrap(
      connection: InternalSequencerConnection,
      good: BootstrapInfo,
      bad: BootstrapInfo,
  )(implicit
      traceContext: TraceContext
  ): Unit = {
    val message = s"Invalid bootstrap info: expected $good, got $bad"
    logger.warn(s"Connection ${connection.name}: $message. Closing connection.")
    connection.fatal(reason = message)
  }

  private def addConnectionToPool(
      connection: InternalSequencerConnection,
      sequencerId: SequencerId,
      staticParameters: StaticSynchronizerParameters,
  )(implicit traceContext: TraceContext): Unit =
    lock.exclusive {
      logger.debug(s"Adding ${connection.name} to the pool")

      val synchronizerCrypto = SynchronizerCrypto(crypto, staticParameters)
      connection
        .buildUserConnection(
          authConfig,
          member,
          synchronizerCrypto,
          clock,
          penaltyModifier = new SequencerPenaltyModifier {
            override def increase(kind: PenaltyKind, reason: String)(implicit
                traceContext: TraceContext
            ): Unit =
              penalties.increase(
                sequencerId,
                config.sequencerConnectionPenaltyConfig.penaltyValues.penalty(kind),
                reason,
              )
          },
        )
        .map { userConnection =>
          pool
            .updateWith(sequencerId) {
              case None => Some(NonEmpty.mk(Seq, userConnection))
              // Match on config
              case Some(current) if current.exists(_.config === connection.config) =>
                // Can happen if a connection is poked several times with the 'validated' state
                logger.debug(
                  s"Connection ${connection.name} is already present in the pool for $sequencerId"
                )
                // This user connection instance is discarded
                userConnection.close()

                Some(current)
              case Some(current) =>
                Some(current :+ userConnection)
            }
            .discard

          metrics.validatedConnections.updateValue(pool.size)
          metrics.registerSequencerPenalty(
            mc.withExtraLabels("sequencer" -> sequencerId.uid.toProtoPrimitive),
            getValue = () => penalties.get(sequencerId).value,
          )
          updateHealth()
        }
        .valueOr { error =>
          // Can happen if the connection was closed concurrently (channel not available).
          // The connection will be restarted if it did not close for a fatal reason.
          logger.debug(s"Failed to attach authentication to connection ${connection.name}: $error")
        }
    }

  /** @param actionIfPresent
    *   An action to perform if the connection is effectively present in the pool (which is not
    *   always the case due to concurrent activity)
    */
  private def removeConnectionFromPool(
      connection: InternalSequencerConnection,
      actionIfPresent: => Unit = (),
  )(implicit traceContext: TraceContext): Unit =
    lock.exclusive {
      connection.attributes match {
        case Some(attributes) =>
          val sequencerId = attributes.sequencerId

          pool
            .updateWith(sequencerId) {
              // Match on config
              case Some(current) if current.exists(_.config === connection.config) =>
                logger.debug(s"Removing ${connection.name} from the pool")
                actionIfPresent
                val newList = current.filter(_.config =!= connection.config)
                NonEmpty.from(newList)
              case None => None
              case Some(current) => Some(current)
            }
            .discard

          metrics.validatedConnections.updateValue(pool.size)
          updateHealth()

        case None =>
        // The connection has never been validated, and therefore cannot be in the pool
      }
    }

  private def updateHealth()(implicit traceContext: TraceContext): Unit = {
    val trustThreshold = config.trustThreshold
    nbSequencers match {
      case nb if nb >= trustThreshold => health.resolveUnhealthy()
      case nb if nb > NonNegativeInt.zero =>
        health.degradationOccurred(
          s"only $nb connection(s) to different sequencers available, trust threshold = $trustThreshold"
        )
      case _ => health.failureOccurred("no connection available")
    }
  }

  override def getConnections(
      requester: String,
      requestedNumber: PositiveInt,
      excluded: Set[SequencerId],
      acceptableO: Option[Set[SequencerId]],
  )(implicit traceContext: TraceContext): Set[SequencerConnection] =
    lock.exclusive {
      val allowedMsg =
        acceptableO.fold("")(acceptable => s" allowing only ${acceptable.map(_.uid.identifier)}")
      logger.debug(
        s"[$requester] requesting $requestedNumber connection(s) excluding ${excluded
            .map(_.uid.identifier)}$allowedMsg"
      )

      val penaltiesAreEnabled = config.sequencerConnectionPenaltyConfig.enabled
      def penaltyOf(sequencerId: SequencerId): NonNegativeDouble =
        if (penaltiesAreEnabled) penalties.get(sequencerId) else NonNegativeDouble.zero

      // Pick up to `requestedNumber` allowed and non-excluded sequencer IDs from the pool, preferring the
      // sequencers with the lowest penalties. Shuffling before the stable sort breaks ties randomly.
      val candidates =
        acceptableO.fold(pool.keySet)(_.intersect(pool.keySet)).diff(excluded).toIndexedSeq
      val candidatePenalties = candidates.map(seqId => seqId -> penaltyOf(seqId)).toMap
      val pickedSeqIds = random
        .shuffle(candidates)
        .sortBy(candidatePenalties)
        .take(requestedNumber.unwrap)

      val pickedConnections = pickedSeqIds.map { seqId =>
        val connections = pool(seqId) // seqIDs were picked from the pool so this cannot fail

        // Cheap round-robin: return the head connection and move it to the end
        val head = connections.head1
        val newList = NonEmpty.from(connections.tail1) match {
          case None => NonEmpty.mk(Seq, head)
          case Some(nonEmptyTail) => nonEmptyTail :+ head
        }
        pool.update(seqId, newList)

        head
      }.toSet

      val penaltiesMsg = if (penaltiesAreEnabled) {
        val nonZeroPenalties = candidatePenalties.filter { case (_, penalty) =>
          penalty > NonNegativeDouble.zero
        }
        if (nonZeroPenalties.nonEmpty) {
          val penaltiesStr = nonZeroPenalties
            .map { case (seqId, penalty) => f"\"${seqId.uid.identifier}\"=${penalty.value}%.3g" }
            .mkString(", ")
          s" (penalties: $penaltiesStr)"
        } else {
          ""
        }
      } else {
        " (penalties are disabled)"
      }

      logger.debug(s"[$requester] returning ${pickedConnections.map(_.name)}$penaltiesMsg")
      pickedConnections
    }

  override def getOneConnectionPerSequencer(
      requester: String,
      acceptableO: Option[Set[SequencerId]],
  )(implicit
      traceContext: TraceContext
  ): Map[SequencerId, SequencerConnection] = {
    logger.debug(s"[$requester] requesting one connection per sequencer")
    // Upper bound on number of connections. Note: `checked` because `connections` is `NonEmpty`.
    val nb = checked(PositiveInt.tryCreate(config.connections.size))
    getConnections(requester, nb, excluded = Set.empty, acceptableO = acceptableO)
      .map(c => c.attributes.sequencerId -> c)
      .toMap
  }

  override def getAllConnections: Seq[SequencerConnection] =
    lock.exclusive(pool.values.flatten.toSeq)

  override def getAllSequencerIds(implicit
      traceContext: TraceContext
  ): Map[SequencerAlias, SequencerId] =
    getAllConnections.mapFilter { connection =>
      val name = connection.config.name

      // TODO(i31759): The only reason the connection name is not the alias was to support multiple endpoints
      //  per connection (see `SequencerConnectionPoolConfig.fromSequencerConnections`).
      //  Remove this when we only have one endpoint per connection.
      val alias = name.substring(0, name.lastIndexOf('-'))

      SequencerAlias
        .create(alias)
        .map { sequencerAlias =>
          val sequencerId = connection.attributes.sequencerId
          sequencerAlias -> sequencerId
        }
        .leftMap(error => logger.warn(s"Cannot convert connection name to sequencer alias: $error"))
        .toOption
    }.toMap

}

object SequencerConnectionPoolImpl {
  private final case class BootstrapInfo private (
      synchronizerId: PhysicalSynchronizerId,
      staticParameters: StaticSynchronizerParameters,
  )

  private object BootstrapInfo {
    implicit val eqBootstrapInfo: Eq[BootstrapInfo] = Eq.fromUniversalEquals

    def fromAttributes(attributes: ConnectionAttributes): BootstrapInfo =
      BootstrapInfo(attributes.physicalSynchronizerId, attributes.staticParameters)
  }
}

class GrpcSequencerConnectionPoolFactory(
    clientProtocolVersions: NonEmpty[Seq[ProtocolVersion]],
    minimumProtocolVersion: Option[ProtocolVersion],
    authConfig: AuthenticationTokenManagerConfig,
    params: ClientChannelParams,
    member: Member,
    clock: Clock,
    crypto: Crypto,
    seedForRandomnessO: Option[Long],
    metrics: SequencerConnectionPoolMetrics,
    metricsContext: MetricsContext,
    futureSupervisor: FutureSupervisor,
    timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
) extends SequencerConnectionPoolFactory
    with NamedLogging {
  import SequencerConnectionPool.{SequencerConnectionPoolConfig, SequencerConnectionPoolError}

  override def create(
      initialConfig: SequencerConnectionPoolConfig,
      name: String,
  )(implicit
      ec: ExecutionContextExecutor,
      esf: ExecutionSequencerFactory,
      materializer: Materializer,
  ): Either[SequencerConnectionPoolError, SequencerConnectionPool] = {
    val loggerWithPoolName = loggerFactory.append("pool", name)

    val connectionFactory = new GrpcInternalSequencerConnectionFactory(
      member,
      clientProtocolVersions,
      minimumProtocolVersion,
      params,
      metrics,
      metricsContext,
      futureSupervisor,
      timeouts,
      loggerWithPoolName,
    )

    for {
      _ <- initialConfig.validate
    } yield {
      new SequencerConnectionPoolImpl(
        initialConfig,
        connectionFactory,
        clock,
        authConfig,
        member,
        crypto,
        seedForRandomnessO,
        metrics,
        metricsContext,
        futureSupervisor,
        timeouts,
        loggerWithPoolName,
      )
    }
  }

  override def createFromOldConfig(
      sequencerConnections: SequencerConnections,
      expectedPsidO: Option[PhysicalSynchronizerId],
      tracingConfig: TracingConfig,
      name: String,
  )(implicit
      ec: ExecutionContextExecutor,
      esf: ExecutionSequencerFactory,
      materializer: Materializer,
      tracingContext: TraceContext,
  ): Either[SequencerConnectionPoolError, SequencerConnectionPool] = {
    val poolConfig = SequencerConnectionPoolConfig.fromSequencerConnections(
      sequencerConnections,
      expectedPsidO,
    )

    create(poolConfig, name)
  }
}
