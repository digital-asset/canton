// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.synchronizer.grpc

import cats.Monad
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.*
import com.digitalasset.canton.concurrent.{FutureSupervisor, HasFutureSupervision}
import com.digitalasset.canton.config.{CryptoConfig, ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.{
  CryptoHandshakeValidator,
  SyncCryptoApiParticipantProvider,
  SynchronizerCryptoClient,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.config.LsuHandshake
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.store.memory.PackageMetadataView
import com.digitalasset.canton.participant.store.{
  StoredSynchronizerConnectionConfig,
  SyncPersistentState,
}
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.participant.synchronizer.*
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryHelpers.SequencerAggregatedInfo
import com.digitalasset.canton.participant.topology.{
  ParticipantTopologyDispatcher,
  TopologyComponentFactory,
}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelClient
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool.SequencerConnectionPoolError
import com.digitalasset.canton.sequencing.client.pool.{
  GrpcSequencerConnectionPoolFactory,
  SequencerConnectionPool,
}
import com.digitalasset.canton.sequencing.client.{
  RecordingConfig,
  ReplayConfig,
  RichSequencerClient,
}
import com.digitalasset.canton.sequencing.{SequencerConnectionValidation, SequencerConnections}
import com.digitalasset.canton.time.{Clock, WallClock}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.ThereafterAsyncOps
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil}
import com.digitalasset.canton.version.ProtocolVersionCompatibility
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContextExecutor
import scala.util.Success

/** synchronizer registry used to connect to synchronizers over GRPC
  *
  * @param participantId
  *   The participant id from which we connect to synchronizers.
  * @param participantNodeParameters
  *   General set of parameters that control Canton
  * @param ec
  *   ExecutionContext used by the sequencer client
  */
class GrpcSynchronizerRegistry(
    val participantId: ParticipantId,
    syncPersistentStateManager: SyncPersistentStateManager,
    topologyDispatcher: ParticipantTopologyDispatcher,
    cryptoApiProvider: SyncCryptoApiParticipantProvider,
    cryptoConfig: CryptoConfig,
    clock: Clock,
    val participantNodeParameters: ParticipantNodeParameters,
    aliasManager: SynchronizerAliasManager,
    testingConfig: TestingConfigInternal,
    recordSequencerInteractions: AtomicReference[Option[RecordingConfig]],
    replaySequencerConfig: AtomicReference[Option[ReplayConfig]],
    packageMetadataView: PackageMetadataView,
    metrics: ParticipantMetrics,
    override protected val futureSupervisor: FutureSupervisor,
    protected val loggerFactory: NamedLoggerFactory,
)(
    implicit val ec: ExecutionContextExecutor,
    override implicit val executionSequencerFactory: ExecutionSequencerFactory,
    val materializer: Materializer,
    val tracer: Tracer,
) extends SynchronizerRegistry
    with SynchronizerRegistryHelpers
    with FlagCloseable
    with HasCloseContext
    with HasFutureSupervision
    with NamedLogging {

  // Used to control the retry loop/timeout for handshake
  private val wallClock = new WallClock(timeouts, loggerFactory)

  override protected def timeouts: ProcessingTimeout = participantNodeParameters.processingTimeouts

  private class GrpcSynchronizerHandle(
      override val psid: PhysicalSynchronizerId,
      override val synchronizerAlias: SynchronizerAlias,
      override val staticParameters: StaticSynchronizerParameters,
      override val sequencerClient: RichSequencerClient,
      override val sequencerChannelClientO: Option[SequencerChannelClient],
      override val topologyClient: SynchronizerTopologyClientWithInit,
      override val topologyFactory: TopologyComponentFactory,
      override val syncPersistentState: SyncPersistentState,
      override val syncCrypto: SynchronizerCryptoClient,
      override protected val timeouts: ProcessingTimeout,
  ) extends SynchronizerHandle
      with FlagCloseableAsync
      with NamedLogging {

    override val connectionPool: SequencerConnectionPool = sequencerClient.connectionPool

    override def loggerFactory: NamedLoggerFactory = GrpcSynchronizerRegistry.this.loggerFactory

    override protected def closeAsync(): Seq[AsyncOrSyncCloseable] = {
      import TraceContext.Implicits.Empty.*
      List[AsyncOrSyncCloseable](
        // Close the synchronizer crypto client first to stop waiting for snapshots that may block the sequencer subscription
        SyncCloseable("SyncCryptoClient", syncCrypto.close()),
        SyncCloseable(
          "topologyOutbox",
          topologyDispatcher.synchronizerDisconnected(psid),
        ),
        // Close the sequencer client so that the processors won't receive or handle events when
        // their shutdown is initiated.
        SyncCloseable("sequencerClient", sequencerClient.close()),
        SyncCloseable("sequencerChannelClient", sequencerChannelClientO.foreach(_.close())),
      )
    }
  }

  override def connect(
      storedConfig: StoredSynchronizerConnectionConfig,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Either[SynchronizerRegistryError, SynchronizerHandle]
  ] = {

    val connectionPoolE = getConnectionPool(
      storedConfig.config,
      storedConfig.configuredPsid.toOption,
      poolName = "main",
    )

    val runE = for {
      info <- connectHandshakeGeneric(connectionPoolE, storedConfig)
      connectionPool <- connectionPoolE.toEitherT[FutureUnlessShutdown]

      synchronizerHandle <- getSynchronizerHandle(
        storedConfig.config,
        storedConfig.predecessor,
        syncPersistentStateManager,
        info,
        connectionPool,
        onboardingTransactions,
      )(
        cryptoApiProvider,
        clock,
        testingConfig,
        recordSequencerInteractions,
        replaySequencerConfig,
        topologyDispatcher,
        packageMetadataView,
        metrics,
      )
    } yield {
      new GrpcSynchronizerHandle(
        synchronizerHandle.synchronizerId,
        synchronizerHandle.alias,
        synchronizerHandle.staticParameters,
        synchronizerHandle.sequencer,
        synchronizerHandle.channelSequencerClientO,
        synchronizerHandle.topologyClient,
        synchronizerHandle.topologyFactory,
        synchronizerHandle.persistentState,
        synchronizerHandle.syncCryptoApi,
        synchronizerHandle.timeouts,
      )
    }

    runE.thereafter {
      case Success(UnlessShutdown.Outcome(Right(_))) =>
      // In case of error or exception, ensure the pool is closed
      case _ => connectionPoolE.foreach(_.close())
    }.value
  }

  private def getConnectionPool(
      config: SynchronizerConnectionConfig,
      psidO: Option[PhysicalSynchronizerId],
      poolName: String,
  )(implicit
      traceContext: TraceContext
  ): Either[SynchronizerRegistryError, SequencerConnectionPool] = {
    val synchronizerLoggerFactory = psidO match {
      case Some(psid) =>
        /*
         If the psid is known, we use it.
         Around LSU, it removes ambiguity in the logs when the pool is used to perform the handshake with the successor
         (that has the same alias).
         */
        loggerFactory.append("psid", psid.toString)

      case None =>
        loggerFactory.append(
          "synchronizerAlias",
          config.synchronizerAlias.toString,
        )

    }

    val connectionPoolFactory = new GrpcSequencerConnectionPoolFactory(
      clientProtocolVersions =
        ProtocolVersionCompatibility.supportedProtocols(participantNodeParameters),
      minimumProtocolVersion = participantNodeParameters.protocolConfig.minimumProtocolVersion,
      authConfig = participantNodeParameters.sequencerClient.authToken,
      params = participantNodeParameters.sequencerClient.clientChannelParams(
        participantNodeParameters.tracing.propagation
      ),
      member = participantId,
      clock = clock,
      crypto = cryptoApiProvider.crypto,
      seedForRandomnessO = testingConfig.sequencerTransportSeed,
      metrics = metrics
        .connectedSynchronizerMetrics(config.synchronizerAlias, participantId)
        .sequencerClient
        .connectionPool,
      metricsContext = psidO
        .map(psid => MetricsContext("psid" -> psid.toProtoPrimitive))
        .getOrElse(MetricsContext.Empty),
      futureSupervisor = futureSupervisor,
      timeouts = timeouts,
      loggerFactory = synchronizerLoggerFactory,
    )

    connectionPoolFactory
      .createFromOldConfig(
        sequencerConnections = config.sequencerConnections,
        expectedPsidO = config.psid,
        tracingConfig = participantNodeParameters.tracing,
        name = poolName,
      )
      .leftMap[SynchronizerRegistryError](error =>
        SynchronizerRegistryError.SynchronizerRegistryInternalError.InvalidState(error.toString)
      )
  }

  override def validateConfig(
      newConfig: SynchronizerConnectionConfig,
      sequencerConnectionValidation: SequencerConnectionValidation,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[SynchronizerRegistryError, Unit]] = {
    val res = sequencerConnectionValidation match {
      case SequencerConnectionValidation.Disabled =>
        EitherT.pure[FutureUnlessShutdown, SynchronizerRegistryError](())
      case _ => // All other validation modes map to the equivalent of `THRESHOLD_ACTIVE` implemented by the pool
        initializeTemporaryPool(newConfig).map(_.close())
    }

    res.value
  }

  override def getPsid(config: SynchronizerConnectionConfig)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Either[SynchronizerRegistryError, PhysicalSynchronizerId]] = {
    val res = initializeTemporaryPool(config).map { connectionPool =>
      val psid = connectionPool.physicalSynchronizerIdO.getOrElse(
        ErrorUtil.invalidState(
          "A successfully started connection pool must have a synchronizer ID"
        )
      )
      connectionPool.close()

      psid
    }

    res.value
  }

  /** Create a temporary sequencer connection pool with the provided configuration and start it.
    *
    * WARNING: It is the reponsibility of the caller to close the returned connection pool.
    *
    * @return
    *   The pool if initialization is successful, an error otherwise.
    */
  private def initializeTemporaryPool(config: SynchronizerConnectionConfig)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, SequencerConnectionPool] =
    for {
      connectionPool <- EitherT.fromEither[FutureUnlessShutdown](
        getConnectionPool(config, psidO = None, poolName = "temp")
      )
      _ <- connectionPool.start().leftMap[SynchronizerRegistryError] {
        case error: SequencerConnectionPoolError.TimeoutError =>
          SynchronizerRegistryError.ConnectionErrors.SynchronizerIsNotAvailable
            .Error(config.synchronizerAlias, error.toString)

        case error @ (_: SequencerConnectionPoolError.ThresholdUnreachableError |
            _: SequencerConnectionPoolError.InvalidConfigurationError) =>
          SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencers
            .Error(error.toString)
      }
    } yield connectionPool

  /** Performs the handshake with the synchronizer. Is used as part of the connection to a
    * synchronizer as well as pure handshake.
    *
    * @return
    *   The aggregate information of the sequencers and the updated list of sequencer connections
    *   (with sequencer ids set).
    */
  private def connectHandshakeGeneric(
      connectionPoolE: Either[SynchronizerRegistryError, SequencerConnectionPool],
      storedConfig: StoredSynchronizerConnectionConfig,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    SynchronizerRegistryError,
    SequencerAggregatedInfo,
  ] = {
    val config = storedConfig.config

    for {
      connectionPool <- connectionPoolE.toEitherT[FutureUnlessShutdown]
      _ <- connectionPool.start().leftMap {
        case error: SequencerConnectionPoolError.TimeoutError =>
          SynchronizerRegistryError.ConnectionErrors.SynchronizerIsNotAvailable
            .Error(config.synchronizerAlias, error.toString)

        case error @ (_: SequencerConnectionPoolError.ThresholdUnreachableError |
            _: SequencerConnectionPoolError.InvalidConfigurationError) =>
          SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencers
            .Error(error.toString)
      }

      info <- {
        // TODO:(i27260): Cleanup old code
        // This builds a `SequencerAggregatedInfo` structure to satisfy further code that expects it to be present:
        //
        // - The updating of the configuration performed below needs `info.sequencerConnections.aliasToConnection`
        //   to update the sequencer IDs.
        // - The `SynchronizerRegistryHelpers` use `info.sequencerConnections` to initialize a
        //   `SequencerConnectClient` and talk to the `SequencerConnectService` (see TODO(i27618)).
        // - The `SequencerChannelClient` (used by Online Party Replication?) needs `info.sequencerConnections` and
        //   `info.expectedSequencersO` to validate its configuration and initialize transports (it still uses transports).
        //
        // The connections used for building this information with the transport mechanism however depends on the
        // validation mode (all, active only, etc.), whereas with the connection pool we only have the threshold-many
        // connections that were needed to initialize the pool.
        //
        // It is unclear at this point whether this may lead to incorrect behaviors of those components.
        val psid = connectionPool.physicalSynchronizerIdO.getOrElse(
          ErrorUtil.invalidState(
            "a successfully started connection pool must have the synchronizer ID defined"
          )
        )
        val staticParameters = connectionPool.staticSynchronizerParametersO.getOrElse(
          ErrorUtil.invalidState(
            "a successfully started connection pool must have the static parameters defined"
          )
        )

        NonEmpty.from(connectionPool.getAllSequencerIds) match {
          case Some(aliasToSequencerIdNE) =>
            if (logger.underlying.isDebugEnabled()) {
              logger.debug(s"Connection pool initialized: $aliasToSequencerIdNE")
            }
            val aliasToSequencerConnection = aliasToSequencerIdNE.map { case (alias, sequencerId) =>
              val sequencerConnection = config.sequencerConnections.aliasToConnection
                .getOrElse(alias, ErrorUtil.invalidState(s"Unknown alias: $alias"))
              alias -> sequencerConnection.withSequencerId(sequencerId)
            }.toMap

            SequencerConnections
              .many(
                NonEmptyUtil.fromUnsafe(aliasToSequencerConnection.values.toSeq),
                config.sequencerConnections.sequencerTrustThreshold,
                config.sequencerConnections.sequencerLivenessMargin,
                config.sequencerConnections.submissionRequestAmplification,
                config.sequencerConnections.sequencerConnectionPoolDelays,
                config.sequencerConnections.subscriptionLivenessLimits,
                config.sequencerConnections.sequencerConnectionPenaltyConfig,
              )
              .leftMap(error =>
                SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencers
                  .Error(error)
              )
              .map(newSequencerConnections =>
                SequencerAggregatedInfo(
                  psid = psid,
                  staticSynchronizerParameters = staticParameters,
                  expectedSequencersO = Some(aliasToSequencerIdNE),
                  sequencerConnections = newSequencerConnections,
                )
              )
              .toEitherT[FutureUnlessShutdown]

          case None => // This should not happen because the pool was successfully started
            val error = SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencers
              .Error("No validated connection found")
            EitherT.leftT[FutureUnlessShutdown, SequencerAggregatedInfo](error)
        }
      }

      _ <- EitherT.fromEither[FutureUnlessShutdown](checkHandshakePsid(storedConfig, info.psid))

      _ <- CryptoHandshakeValidator
        .validate(info.staticSynchronizerParameters, cryptoConfig)
        .leftMap(
          SynchronizerRegistryError.HandshakeErrors.SynchronizerCryptoHandshakeFailed.Error(_)
        )
        .toEitherT[FutureUnlessShutdown]

      _ = logger.debug(s"Crypto handshake validated against crypto config")

      _ <- aliasManager
        .processHandshake(config.synchronizerAlias, info.psid)
        .leftMap(SynchronizerRegistryHelpers.fromSynchronizerAliasManagerError)

      _ = logger.debug(s"${config.synchronizerAlias} maps to ${info.psid} after handshake")

      // create persistent state for the synchronizer if it does not exist yet
      _ <- syncPersistentStateManager
        .lookupOrCreatePersistentState(
          info.psid,
          info.staticSynchronizerParameters,
          storedConfig.predecessor,
        )

      _ = logger.debug(s"Ensured ${info.psid} persistent state")
    } yield info
  }

  /** This method checks that the psid stored in the connection config store matches the psid of the
    * synchronizer.
    *
    * It can detect the following scenario (https://github.com/DACH-NY/canton/issues/38671):
    *   - Node has config for serial 7 (predecessor has serial 6) and is connected to this
    *     synchronizer.
    *   - Node misses the LSU announcement to psid with serial 8.
    *   - The connection config is updated to point to the sequencers of synchronizer with serial 8.
    *   - The handshake returns serial 8 but the config is for synchronizer with serial 7 ->
    *     explicit failure.
    *
    * @param storedConfig
    *   Config for the connection
    * @param observed
    *   Psid returned by the handshake
    */
  private def checkHandshakePsid(
      storedConfig: StoredSynchronizerConnectionConfig,
      observed: PhysicalSynchronizerId,
  )(implicit traceContext: TraceContext): Either[SynchronizerRegistryError, Unit] =
    storedConfig.configuredPsid.toOption match {
      case Some(configured) if configured =!= observed && configured.logical === observed.logical =>
        Left(
          if (observed.serial > configured.serial)
            SynchronizerRegistryError.HandshakeErrors.SynchronizerUpgradeMissed
              .Error(storedConfig.config.synchronizerAlias, configured, observed)
          else
            SynchronizerRegistryError.HandshakeErrors.SynchronizerIdMismatch
              .Error(expected = configured, observed = observed)
        )
      case _ => Either.unit
    }

  override def pureHandshake(
      storedConfig: StoredSynchronizerConnectionConfig,
      lsuHandshakeConfig: Option[LsuHandshake],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    Either[SynchronizerRegistryError, SequencerAggregatedInfo]
  ] = {
    val expectedSequencers = storedConfig.config.sequencerConnections.aliasToConnection.keySet

    val connectionPoolE = getConnectionPool(
      storedConfig.config,
      storedConfig.configuredPsid.toOption,
      poolName = "main",
    )

    /*
    Wait until one of the following conditions is met:
    - all sequencers in the config observed in the pool
    - waitUntil time is reached
    - service is closing
     */
    def waiter(
        connectionPool: SequencerConnectionPool,
        waitUntil: CantonTimestamp,
        step: config.NonNegativeFiniteDuration,
    ): FutureUnlessShutdown[Unit] = {
      val sequencersInPool = connectionPool.getAllSequencerIds.keySet

      def check(logStopReason: Boolean): Either[Unit, Unit] = {
        val stopReasonE =
          if (expectedSequencers.subsetOf(sequencersInPool))
            s"Stopping the wait: all $expectedSequencers found in the pool".asRight
          else if (wallClock.now >= waitUntil)
            "Stopping the wait because max waiting time is reached.".asRight
          else if (isClosing)
            "Stopping the wait because of shutdown.".asRight
          else ().asLeft

        stopReasonE.map { reason =>
          if (logStopReason) logger.debug(reason)
        }
      }

      // immediately check whether we should wait in the first place, without logging the stop reason
      check(logStopReason = false).fold(
        _ /* start the waiting cycles */ => {
          logger.debug(s"Handshake was successful. Starting to wait until $waitUntil")
          Monad[FutureUnlessShutdown].tailRecM[Unit, Unit](()) { _ =>
            wallClock.scheduleAfter(
              _ => check(logStopReason = true),
              s"${getClass.getName}: waiting",
              step.asJava,
            )
          }
        },
        _ /* don't start the waiting cycle */ => {
          logger.debug("Handshake was successful.")
          FutureUnlessShutdown.unit
        },
      )
    }

    (for {
      connectionPool <- connectionPoolE.toEitherT[FutureUnlessShutdown]

      res <- connectHandshakeGeneric(connectionPoolE, storedConfig)

      _ <- lsuHandshakeConfig match {
        case Some(LsuHandshake(_, Some(minimumDuration), periodicCheck)) =>
          val waitUntil = wallClock.now.plus(minimumDuration.asJava)

          EitherT.right[SynchronizerRegistryError](
            waiter(connectionPool, waitUntil, step = periodicCheck)
          )

        case _ => EitherTUtil.unitUS[SynchronizerRegistryError]
      }

    } yield res).thereafter(_ => connectionPoolE.foreach(_.close())).value
  }
}
