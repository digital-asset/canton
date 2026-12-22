// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.resource

import cats.data.EitherT
import cats.syntax.either.*
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.{
  DbConfig,
  DbLockedConnectionPoolConfig,
  ProcessingTimeout,
  QueryCostMonitoringConfig,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.health.ComponentHealthState
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging, TracedLogger}
import com.digitalasset.canton.metrics.DbStorageMetrics
import com.digitalasset.canton.resource.DbStorage.DatabaseFailureDurationTracker
import com.digitalasset.canton.resource.DbStorage.DbAction.{All, ReadTransactional}
import com.digitalasset.canton.resource.DbStorageMulti.passiveInstanceHealthState
import com.digitalasset.canton.time.{Clock, PositiveFiniteDuration, WallClock}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.{FutureUnlessShutdownUtil, LoggerUtil}
import slick.jdbc.JdbcBackend.Database
import slick.jdbc.SimpleJdbcAction
import slick.util.{AsyncExecutor, AsyncExecutorWithMetrics, QueryCostTrackerImpl}

import java.sql.{Connection, SQLTransientConnectionException}
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.ExecutionContext

/** DB Storage implementation that allows multiple processes to access the underlying database and
  * uses a pool of write connections which are guarded by an exclusive main lock to ensure a single
  * writer instance.
  *
  * Periodically checks the activeness of the write connection pool and if the activeness changes
  * executes the `onActive` or `onPassive` callbacks.
  */
final class DbStorageMulti private (
    override val profile: DbStorage.Profile with DbStorage.DbLockSupport,
    generalDb: Database,
    private[resource] val writeConnectionPool: DbLockedConnectionPool,
    val dbConfig: DbConfig,
    onActive: TracedLogger => FutureUnlessShutdown[Unit],
    onPassive: TracedLogger => FutureUnlessShutdown[Unit],
    mustStayActive: Boolean,
    checkPeriod: PositiveFiniteDuration,
    clock: Clock,
    closeClock: Boolean,
    logQueryCost: Option[QueryCostMonitoringConfig],
    override val metrics: DbStorageMetrics,
    override protected val timeouts: ProcessingTimeout,
    override val threadsAvailableForWriting: PositiveInt,
    override protected val loggerFactory: NamedLoggerFactory,
    getSessionContext: () => CloseContext,
    writeDbExecutor: AsyncExecutor,
)(override protected implicit val ec: ExecutionContext)
    extends DbStorage
    with NamedLogging
    with HasCloseContext {

  protected val logOperations: Boolean = logQueryCost.exists(_.logOperations)

  private val active: AtomicBoolean = new AtomicBoolean(writeConnectionPool.isActive)

  override def initialHealthState: ComponentHealthState =
    if (active.get()) ComponentHealthState.Ok()
    else passiveInstanceHealthState

  private val databaseConnectionFailureDurationTracker =
    new DatabaseFailureDurationTracker(
      dbConfig.parameters.failedToFatalDelay.asJavaApproximation,
      logger,
    )

  private val passiveConnectionFailureDurationTracker =
    new DatabaseFailureDurationTracker(
      writeConnectionPool.config.activeTimeout.asJavaApproximation,
      logger,
      failureLogMessage = (
          timeWhenFailureStarted,
          failureDuration,
      ) =>
        s"Connection to the database has been passive since $timeWhenFailureStarted (${LoggerUtil.roundDurationForHumans(failureDuration)} ago)",
    )

  private def checkHealth(now: CantonTimestamp): Unit =
    TraceContext.withNewTraceContext("db_health") { implicit traceContext =>
      synchronizeWithClosingSync(functionFullName) {
        logger.trace(s"Checking storage health at $now")

        val status = writeConnectionPool.mainConnectionStatus

        val connectionPoolActive = if (mustStayActive) {
          // If mustStayActive is on, it means that when this storage goes passive, it crashes (calling onPassive crashes the process).
          // However, losing the connection to the database should still be allowed, such as when restarting the database.
          // Thus, the node remains active for quite some time, even after the connection is initially lost.
          // The node has failedToFatalDelay minutes to reconnect to the database. During this time, it will report as unhealthy.
          // If it doesn't re-connect after that time it will switch its health to fatal (and typically will have to be restarted).
          // If the connection is re-established within the failedToFatalDelay timeout, there is still work to do.
          // The node might not immediately have acquired the lock, even if the lock is available (no other process has it).
          // Then it has some seconds (activeTimeout) to see that it has the active lock.
          // If that time elapses, and it still does not acquire the lock,
          // only then it will switch to passive and call onPassive which will cause the node to crash.
          reportStorageHealth(status, now) // report health based on db connectivity
          status match {
            case Left(DbLockedConnectionError.DbConnectionNotAvailable(_)) =>
              passiveConnectionFailureDurationTracker.reset()
              active.get() // if the database connection is simply lost, that won't change the activeness of this node.
            case _ =>
              if (!writeConnectionPool.isActive) {
                // allow some time to acquire the lock after reconnecting
                !passiveConnectionFailureDurationTracker.failureDurationExceededDelay(now)
              } else {
                passiveConnectionFailureDurationTracker.reset()
                true
              }
          }
        } else writeConnectionPool.isActive

        val activeOrPassive = if (connectionPoolActive) "active" else "passive"
        if (active.compareAndSet(!connectionPoolActive, connectionPoolActive)) {
          logger.debug(
            s"Write connection pool is now $activeOrPassive. Beginning state transition."
          )
          // We have a transition of the activeness
          val transitionReplicaState =
            if (connectionPoolActive)
              onActive(logger)
                .thereafter(_ => reportHealthState(ComponentHealthState.Ok()))
            else
              onPassive(logger)
                .thereafter(_ => reportHealthState(passiveInstanceHealthState))

          FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
            // Schedule next health check after transition is completed
            transitionReplicaState.thereafter(_ => scheduleHealthCheck(clock.now)),
            failureMessage = s"Failed to transition replica state",
            // if the transition failed we revert the new activeness state
            onFailure = _ => active.set(!connectionPoolActive),
          )
        } else {
          // Immediately schedule next health check
          logger.trace(
            s"Write connection pool is still $activeOrPassive. Scheduling next health check."
          )
          scheduleHealthCheck(clock.now)
        }
      }.onShutdown {
        logger.debug(s"Shutting down, stop storage health check")
      }
    }

  private def scheduleHealthCheck(now: CantonTimestamp)(implicit tc: TraceContext): Unit = {
    val nextCheckTime = now.add(checkPeriod.unwrap)
    logger.trace(s"Scheduling the next health check at $nextCheckTime")
    FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
      clock.scheduleAtCancelledOnShutdown(
        checkHealth,
        s"${getClass.getName}: scheduling health check",
        nextCheckTime,
      ),
      "failed to schedule next health check",
      closeContext = Some(closeContext),
    )
  }

  private def reportStorageHealth(
      mainConnectionStatus: Either[DbLockedConnectionError, KeepAliveConnection],
      now: CantonTimestamp,
  )(implicit tc: TraceContext): Unit = {
    val lostConnection = mainConnectionStatus match {
      case Left(DbLockedConnectionError.DbConnectionNotAvailable(_)) => true
      case _ => false
    }
    if (lostConnection) {
      if (databaseConnectionFailureDurationTracker.failureDurationExceededDelay(now)) {
        fatalOccurred(
          s"Storage failed for more than ${LoggerUtil.roundDurationForHumans(dbConfig.parameters.failedToFatalDelay.asJavaApproximation)}"
        )
      } else failureOccurred("Storage connection lost")
    } else {
      databaseConnectionFailureDurationTracker.reset()
      resolveUnhealthy()
    }
  }

  // Run the initial health check
  checkHealth(clock.now)

  private[canton] val writeDb: Database = DbLockedConnectionPool.createDatabaseFromPool(
    writeConnectionPool,
    writeDbExecutor,
  )

  private def runIfSessionIsOpen[A](
      action: String,
      operationName: String,
      maxRetries: Int,
  )(
      f: => FutureUnlessShutdown[A]
  )(implicit traceContext: TraceContext, closeContext: CloseContext): FutureUnlessShutdown[A] = {
    val sessionCC = getSessionContext()
    val result =
      if (sessionCC.context.isClosing) {
        FutureUnlessShutdown.abortedDueToShutdown
      } else {
        CloseContext.withCombinedContext(closeContext, sessionCC, timeouts, logger) { cc =>
          run(action, operationName, maxRetries) {
            f
          }(traceContext, cc)
        }
      }
    result.recover {
      // If the session close context is closed, DB queries won't be retried but may end up bubbling up SQL errors that would
      // normally be retried. Catch them here and replace them with a more appropriate AbortedDueToShutdown.
      case e: SQLTransientConnectionException if sessionCC.context.isClosing =>
        logger.debug(
          "Caught a transient DB error while session close context is closing. Masking it with AbortedDueToShutdown",
          e,
        )
        UnlessShutdown.AbortedDueToShutdown
    }
  }

  override protected[canton] def runRead[A](
      action: ReadTransactional[A],
      operationName: String,
      maxRetries: Int,
  )(implicit traceContext: TraceContext, closeContext: CloseContext): FutureUnlessShutdown[A] =
    runIfSessionIsOpen("reading", operationName, maxRetries)(
      CloseContext.withCombinedContext(this.closeContext, closeContext, timeouts, logger)(
        _.context.synchronizeWithClosingF(functionFullName)(generalDb.run(action))
      )
    )

  override protected[canton] def runWrite[A](
      action: All[A],
      operationName: String,
      maxRetries: Int,
  )(implicit
      traceContext: TraceContext,
      closeContext: CloseContext,
  ): FutureUnlessShutdown[A] =
    runIfSessionIsOpen("writing", operationName, maxRetries)(
      CloseContext.withCombinedContext(this.closeContext, closeContext, timeouts, logger)(
        _.context.synchronizeWithClosing(functionFullName)(
          DbLockedConnectionPool.recoverPassiveInstanceException(
            writeDb.run(action),
            storageIsPassive = !active.get(),
          )
        )
      )
    )

  override def isActive: Boolean = writeConnectionPool.isActive

  override def onClosed(): Unit = {
    // Closing first the pool and then the executor, otherwise we may get rejected execution exceptions for the pool's connection health checks.
    // Slick by default closes first the executor and then the source, which does not work here.
    val clockCloseable = if (closeClock) Seq(clock) else Seq.empty
    val otherCloseables = Seq(generalDb, writeConnectionPool, writeDbExecutor)
    LifeCycle.close(clockCloseable ++ otherCloseables)(logger)
  }

  def setPassive()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    writeConnectionPool.setPassive()

  override def runJdbcWrite[T](body: Connection => T)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[T] =
    runIfSessionIsOpen("writing", "runGenericJdbcWrite", 0)(
      closeContext.context.synchronizeWithClosing(functionFullName)(
        DbLockedConnectionPool.recoverPassiveInstanceException(
          writeDb.run(SimpleJdbcAction(c => body(c.connection))),
          storageIsPassive = !active.get(),
        )
      )
    )
}

object DbStorageMulti {
  private val passiveInstanceHealthState = ComponentHealthState.failed("instance is passive")

  /** Creates a new multi-process aware DbStorage.
    *
    * The caller should check if the returned instance is active or not, and act correspondingly,
    * because onActive/onPassive are not invoked during creation.
    *
    * @param customClock
    *   allows for injecting a custom clock in tests. The caller is responsible for closing the
    *   custom clock.
    */
  def create(
      dbConfig: DbConfig,
      writeConnectionPoolConfig: DbLockedConnectionPoolConfig,
      readPoolSize: PositiveInt,
      writePoolSize: PositiveInt,
      mainLockCounter: DbLockCounter,
      poolLockCounter: DbLockCounter,
      onActive: TracedLogger => FutureUnlessShutdown[Unit],
      onPassive: TracedLogger => FutureUnlessShutdown[Unit],
      mustStayActive: Boolean,
      metrics: DbStorageMetrics,
      logQueryCost: Option[QueryCostMonitoringConfig],
      customClock: Option[Clock],
      scheduler: Option[ScheduledExecutorService],
      timeouts: ProcessingTimeout,
      exitOnFatalFailures: Boolean,
      futureSupervisor: FutureSupervisor,
      loggerFactory: NamedLoggerFactory,
      getSessionContext: () => CloseContext,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
      closeContext: CloseContext,
  ): EitherT[UnlessShutdown, String, DbStorageMulti] = {
    val logger = loggerFactory.getTracedLogger(getClass)

    // By default, ensure that storage runs with wallclock for its health checks
    val clock: Clock = customClock.getOrElse(new WallClock(timeouts, loggerFactory))

    logger.info(
      s"Creating storage, num-reads: $readPoolSize, num-writes: $writePoolSize, must-stay-active: $mustStayActive"
    )
    for {
      generalDb <- DbStorage
        .createDatabase(
          dbConfig,
          readPoolSize,
          Some(metrics.general),
          logQueryCost,
          scheduler,
        )(loggerFactory)

      profile <- DbLock.isSupported(DbStorage.profile(dbConfig)).toEitherT[UnlessShutdown]

      writeExecutor = {
        import slick.util.ConfigExtensionMethods.*
        val logger = loggerFactory.getLogger(DbStorageMulti.getClass)
        val tracker = new QueryCostTrackerImpl(
          logQueryCost,
          metrics.write,
          scheduler,
          warnOnSlowQueryO = dbConfig.parameters.warnOnSlowQuery.map(_.toInternal),
          warnInterval = dbConfig.parameters.warnOnSlowQueryInterval.toInternal,
          writePoolSize.value,
          logger,
        )
        new AsyncExecutorWithMetrics(
          name = "db-lock-pool-ec",
          minThreads = writePoolSize.value,
          maxThreads = writePoolSize.value,
          queueSize = dbConfig.config.getIntOr("queueSize", 1000),
          logger,
          tracker,
          maxConnections = writePoolSize.value,
        )
      }

      writeConnectionPool <- DbLockedConnectionPool
        .create(
          profile,
          dbConfig,
          writeConnectionPoolConfig,
          writePoolSize,
          mainLockCounter,
          poolLockCounter,
          clock,
          timeouts,
          exitOnFatalFailures = exitOnFatalFailures,
          futureSupervisor,
          loggerFactory,
          writeExecutor,
          mustStayActive,
        )
        .leftMap(err => s"Failed to create write connection pool: $err")
        .toEitherT[UnlessShutdown]

      sharedStorage = new DbStorageMulti(
        profile,
        generalDb,
        writeConnectionPool,
        dbConfig,
        onActive,
        onPassive,
        mustStayActive,
        writeConnectionPoolConfig.healthCheckPeriod.toInternal,
        clock,
        closeClock = customClock.isEmpty,
        logQueryCost,
        metrics,
        timeouts,
        writePoolSize,
        loggerFactory,
        getSessionContext,
        writeExecutor,
      )
    } yield sharedStorage
  }

}
