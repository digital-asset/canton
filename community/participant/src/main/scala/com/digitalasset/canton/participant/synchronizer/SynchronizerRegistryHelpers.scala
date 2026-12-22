// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.synchronizer

import cats.data.EitherT
import cats.instances.future.*
import cats.syntax.either.*
import cats.syntax.foldable.*
import cats.syntax.traverse.*
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.digitalasset.canton.*
import com.digitalasset.canton.common.sequencer.SequencerConnectClient
import com.digitalasset.canton.concurrent.HasFutureSupervision
import com.digitalasset.canton.config.{
  ProcessingTimeout,
  TestingConfigInternal,
  NonNegativeFiniteDuration as NonNegativeFiniteDurationConfig,
}
import com.digitalasset.canton.crypto.{
  SyncCryptoApiParticipantProvider,
  SynchronizerCrypto,
  SynchronizerCryptoClient,
}
import com.digitalasset.canton.data.SynchronizerPredecessor
import com.digitalasset.canton.environment.StoreBasedSynchronizerTopologyInitializationCallback
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.UnlessShutdown.AbortedDueToShutdown
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLogging}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.metrics.ParticipantMetrics
import com.digitalasset.canton.participant.store.memory.PackageMetadataView
import com.digitalasset.canton.participant.store.{
  PackageDependencyResolverImpl,
  SyncPersistentState,
  SynchronizerConnectivityStatusStore,
}
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryError.HandshakeErrors.SynchronizerIdMismatch
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryHelpers.{
  SequencerAggregatedInfo,
  SynchronizerHandle,
}
import com.digitalasset.canton.participant.topology.{
  ParticipantTopologyDispatcher,
  TopologyComponentFactory,
}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.sequencing.client.*
import com.digitalasset.canton.sequencing.client.channel.{
  SequencerChannelClient,
  SequencerChannelClientFactory,
}
import com.digitalasset.canton.sequencing.client.pool.SequencerConnectionPool
import com.digitalasset.canton.sequencing.{SequencerConnection, SequencerConnections}
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.processing.InitialTopologySnapshotValidator
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionCompatibility}
import com.digitalasset.nonempty.NonEmpty
import io.opentelemetry.api.trace.Tracer
import org.apache.pekko.stream.Materializer

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, ExecutionContextExecutor, Future}
import scala.util.Success
import scala.util.chaining.scalaUtilChainingOps

trait SynchronizerRegistryHelpers extends FlagCloseable with NamedLogging with HasCloseContext {
  this: HasFutureSupervision =>
  def participantId: ParticipantId
  protected def participantNodeParameters: ParticipantNodeParameters

  implicit def ec: ExecutionContextExecutor
  override protected def executionContext: ExecutionContext = ec
  implicit def executionSequencerFactory: ExecutionSequencerFactory
  implicit def materializer: Materializer
  implicit def tracer: Tracer

  override protected def timeouts: ProcessingTimeout = participantNodeParameters.processingTimeouts

  protected def getSynchronizerHandle(
      config: SynchronizerConnectionConfig,
      synchronizerPredecessor: Option[SynchronizerPredecessor],
      syncPersistentStateManager: SyncPersistentStateManager,
      sequencerAggregatedInfo: SequencerAggregatedInfo,
      connectionPool: SequencerConnectionPool,
      onboardingTransactions: Option[NonEmpty[Seq[GenericSignedTopologyTransaction]]],
  )(
      cryptoApiProvider: SyncCryptoApiParticipantProvider,
      clock: Clock,
      testingConfig: TestingConfigInternal,
      recordSequencerInteractions: AtomicReference[Option[RecordingConfig]],
      replaySequencerConfig: AtomicReference[Option[ReplayConfig]],
      topologyDispatcher: ParticipantTopologyDispatcher,
      packageMetadataView: PackageMetadataView,
      metrics: ParticipantMetrics,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, SynchronizerHandle] = {
    import sequencerAggregatedInfo.psid

    val synchronizerHandleET = for {
      _ <- EitherT
        .fromEither[Future](verifySynchronizerId(config, psid))
        .mapK(FutureUnlessShutdown.outcomeK)

      // fetch or create persistent state for the synchronizer
      persistentState <- syncPersistentStateManager
        .lookupOrCreatePersistentState(
          psid,
          sequencerAggregatedInfo.staticSynchronizerParameters,
          synchronizerPredecessor,
        )

      _ <- SynchronizerRegistryHelpers.copyTopologyStateFromLocalPredecessorIfNeeded(
        synchronizerPredecessor,
        persistentState,
        syncPersistentStateManager,
        metrics,
      )

      // check and issue the synchronizer trust certificate
      _ <- EitherTUtil.ifThenET(!config.initializeFromTrustedSynchronizer)(
        topologyDispatcher.trustSynchronizer(psid)
      )

      synchronizerLoggerFactory = loggerFactory.append("psid", psid.toString)

      topologyFactory <- syncPersistentStateManager
        .topologyFactoryFor(psid, Some(metrics.topologyCache))
        .toRight(
          SynchronizerRegistryError.SynchronizerRegistryInternalError
            .InvalidState(
              "topology factory for synchronizer is unavailable"
            ): SynchronizerRegistryError
        )
        .toEitherT[FutureUnlessShutdown]

      topologyClient <- EitherT.right(
        synchronizeWithClosing("create caching client")(
          topologyFactory.createTopologyClient(
            packageDependencyResolver =
              new PackageDependencyResolverImpl(participantId, packageMetadataView, loggerFactory),
            synchronizerPredecessor = synchronizerPredecessor,
            cleanSynchronizerRecordTime = syncPersistentStateManager.ledgerApiStore.value.ledgerEnd
              .flatMap(_.synchronizerIndices.get(psid.logical).map(_.recordTime)),
          )
        )
      )

      // If the connection to a synchronizer fails, the topology client and crypto cache are not removed from the cache.
      // This is why we want to clear the topology client and crypto caches before creating the new clients.
      _ = cryptoApiProvider.removeAndClose(psid)
      _ = cryptoApiProvider.ips.add(topologyClient)

      synchronizerCryptoApi <- EitherT.fromEither[FutureUnlessShutdown](
        cryptoApiProvider
          .forSynchronizer(
            psid,
            sequencerAggregatedInfo.staticSynchronizerParameters,
          )
          .toRight(
            SynchronizerRegistryError.SynchronizerRegistryInternalError
              .InvalidState("crypto api for synchronizer is unavailable"): SynchronizerRegistryError
          )
      )

      synchronizerCrypto = SynchronizerCrypto(
        cryptoApiProvider.crypto,
        sequencerAggregatedInfo.staticSynchronizerParameters,
      )

      (sequencerClientFactory, sequencerChannelClientFactoryO) = {
        def logOverrideFromSynchronizerConnectionParameter(
            name: String,
            nodeParameter: NonNegativeFiniteDurationConfig,
            domainConnectionParameter: Option[NonNegativeFiniteDuration],
        ): NonNegativeFiniteDurationConfig = domainConnectionParameter match {
          case None => nodeParameter
          case Some(timeout) =>
            logger.info(
              s"Setting the parameter \"sequencer-client.$name=$timeout\" from the synchronizer connection config, overriding the value $nodeParameter from the node's config."
            )
            timeout.toConfig
        }

        // apply optional domain specific overrides to the nodes general sequencer client config
        val sequencerClientConfig = participantNodeParameters.sequencerClient.copy(
          initialConnectionRetryDelay = logOverrideFromSynchronizerConnectionParameter(
            "initial-connection-retry-delay",
            participantNodeParameters.sequencerClient.initialConnectionRetryDelay,
            config.initialRetryDelay,
          ),
          maxConnectionRetryDelay = logOverrideFromSynchronizerConnectionParameter(
            "max-connection-retry-delay",
            participantNodeParameters.sequencerClient.maxConnectionRetryDelay,
            config.maxRetryDelay,
          ),
        )

        // Yields a unique path inside the given directory for record/replay purposes.
        def updateMemberRecordingPath(recordingConfig: RecordingConfig): RecordingConfig = {
          val namePrefix =
            s"${participantId.show.stripSuffix("...")}-${psid.toProtoPrimitive}"
          recordingConfig.setFilename(namePrefix)
        }

        def ifParticipant[C](configO: Option[C]): Member => Option[C] = {
          case _: ParticipantId => configO
          case _ => None
        }

        logger.debug(s"Building sequencer client factory for $psid")
        (
          SequencerClientFactory(
            psid,
            synchronizerCryptoApi,
            sequencerClientConfig,
            testingConfig,
            sequencerAggregatedInfo.staticSynchronizerParameters,
            participantNodeParameters.processingTimeouts,
            clock,
            topologyClient,
            futureSupervisor,
            ifParticipant(recordSequencerInteractions.get().map(updateMemberRecordingPath)),
            ifParticipant(
              replaySequencerConfig
                .get()
                .map(config =>
                  config.copy(recordingConfig = updateMemberRecordingPath(config.recordingConfig))
                )
            ),
            metrics
              .connectedSynchronizerMetrics(config.synchronizerAlias, participantId)
              .sequencerClient,
            new BftTopologyForInitDownloader(loggerFactory),
            participantNodeParameters.loggingConfig,
            participantNodeParameters.exitOnFatalFailures,
            synchronizerLoggerFactory,
          ),
          participantNodeParameters.acsReplicationSupport
            .filter(_ => psid.protocolVersion >= ProtocolVersion.v38)
            .map(_ =>
              new SequencerChannelClientFactory(
                psid,
                synchronizerCryptoApi,
                synchronizerCrypto,
                sequencerClientConfig,
                participantNodeParameters.tracing.propagation,
                sequencerAggregatedInfo.staticSynchronizerParameters,
                participantNodeParameters.processingTimeouts,
                clock,
                synchronizerLoggerFactory,
                ProtocolVersionCompatibility.supportedProtocols(participantNodeParameters),
              )
            ),
        )
      }

      // TODO(i12906): We should check for the activeness only from the honest sequencers.
      active <- isActive(config.synchronizerAlias, sequencerAggregatedInfo)

      // if the participant is being restarted and has completed topology initialization previously
      // then we can skip it
      _ <-
        if (active) EitherT.pure[FutureUnlessShutdown, SynchronizerRegistryError](())
        else {
          logger.debug(
            s"Participant is not yet active on synchronizer $psid. Initializing topology"
          )
          val client = sequencerConnectClient(config.synchronizerAlias, sequencerAggregatedInfo)
          for {
            success <- topologyDispatcher.onboardToSynchronizer(
              psid,
              config.synchronizerAlias,
              client,
              onboardingTransactions,
            )
            _ <- EitherT.cond[FutureUnlessShutdown](
              success,
              (),
              SynchronizerRegistryError.ConnectionErrors.ParticipantIsNotActive.Error(
                s"Synchronizer ${config.synchronizerAlias} has rejected our on-boarding attempt"
              ),
            )
            // make sure the participant is immediately active after pushing our topology,
            // or whether we have to stop here to wait for a asynchronous approval at the synchronizer
            _ <- {
              logger.debug("Now waiting to become active")
              waitForActive(config.synchronizerAlias, sequencerAggregatedInfo)
            }
          } yield ()
        }

      _ = logger.debug(s"Building sequencer client for $psid")

      sequencerClient <- sequencerClientFactory
        .create(
          participantId,
          persistentState.sequencedEventStore,
          persistentState.sendTrackerStore,
          RequestSigner(synchronizerCryptoApi, loggerFactory),
          sequencerAggregatedInfo.sequencerConnections,
          synchronizerPredecessor,
          connectionPool,
        )
        .leftMap[SynchronizerRegistryError] {
          case SequencerClientFactory.RetryableError(err) =>
            SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencersTransient.Error(
              err
            )
          case SequencerClientFactory.NonRetryableError(err) =>
            SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencer.Error(err)
        }

      _ <- downloadSynchronizerTopologyStateForInitializationIfNeeded(
        persistentState.connectivityStatusStore,
        topologyFactory.createInitialTopologySnapshotValidator(),
        topologyClient,
        sequencerClient,
        sequencerAggregatedInfo.staticSynchronizerParameters,
      ).thereafter {
        case Success(AbortedDueToShutdown) =>
          /*
           Without that, the synchronizer handler is not returned, and never closed.
           In particular, the sequencer client is never closed.
           */
          sequencerClient.close()

        case _ => ()
      }

      sequencerChannelClientO <- EitherT.fromEither[FutureUnlessShutdown](
        sequencerChannelClientFactoryO.traverse { sequencerChannelClientFactory =>
          sequencerChannelClientFactory
            .create(
              participantId,
              sequencerAggregatedInfo.sequencerConnections,
              sequencerAggregatedInfo.expectedSequencersO
                .getOrElse(ErrorUtil.invalidState("`expectedSequencersO` should be defined")),
            )
            .leftMap(
              SynchronizerRegistryError.SynchronizerRegistryInternalError
                .InvalidState(_): SynchronizerRegistryError
            )
        }
      )
    } yield SynchronizerHandle(
      psid,
      config.synchronizerAlias,
      sequencerAggregatedInfo.staticSynchronizerParameters,
      sequencerClient,
      sequencerChannelClientO,
      topologyClient,
      topologyFactory,
      persistentState,
      synchronizerCryptoApi,
      timeouts,
    ).tap(synchronizerHandle =>
      if (logger.underlying.isDebugEnabled())
        logger.debug(s"Synchronizer handle ready for use: $synchronizerHandle")
    )

    synchronizerHandleET
  }

  private def downloadSynchronizerTopologyStateForInitializationIfNeeded(
      connectivityStatusStore: SynchronizerConnectivityStatusStore,
      topologySnapshotValidator: InitialTopologySnapshotValidator,
      topologyClient: SynchronizerTopologyClientWithInit,
      sequencerClient: SequencerClient,
      staticParameters: StaticSynchronizerParameters,
  )(implicit
      ec: ExecutionContextExecutor,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] =
    if (connectivityStatusStore.isTopologyInitialized) {
      EitherT.right[SynchronizerRegistryError](FutureUnlessShutdown.unit)
    } else {
      new StoreBasedSynchronizerTopologyInitializationCallback()
        .callback(
          topologySnapshotValidator,
          topologyClient,
          sequencerClient,
          staticParameters.protocolVersion,
        )
        .leftMap[SynchronizerRegistryError](
          SynchronizerRegistryError.ConnectionErrors.FailedToConnectToSequencer.Error(_)
        )
        .semiflatMap(_ => connectivityStatusStore.setTopologyInitialized())
    }

  // if participant has provided synchronizer id previously, compare and make sure the synchronizer being
  // connected to is the one expected
  private def verifySynchronizerId(
      config: SynchronizerConnectionConfig,
      synchronizerId: PhysicalSynchronizerId,
  )(implicit
      loggingContext: ErrorLoggingContext
  ): Either[SynchronizerIdMismatch.Error, Unit] =
    config.psid match {
      case None => Either.unit
      case Some(configuredSynchronizerId) =>
        Either.cond(
          configuredSynchronizerId == synchronizerId,
          (),
          SynchronizerRegistryError.HandshakeErrors.SynchronizerIdMismatch
            .Error(expected = configuredSynchronizerId, observed = synchronizerId),
        )
    }

  private def sequencerConnectClient(
      synchronizerAlias: SynchronizerAlias,
      sequencerAggregatedInfo: SequencerAggregatedInfo,
  ): SequencerConnectClient = {
    // TODO(i12076): Currently it takes the first available connection
    //  here which is already checked for healthiness, but it should maybe check all of them - if they're healthy
    val sequencerConnection = sequencerAggregatedInfo.sequencerConnections.default
    sequencerConnectClientBuilder(synchronizerAlias, sequencerConnection)
  }

  private def isActive(
      synchronizerAlias: SynchronizerAlias,
      sequencerAggregatedInfo: SequencerAggregatedInfo,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] = {
    // TODO(i27618): modify to use the connection pool
    val client = sequencerConnectClient(synchronizerAlias, sequencerAggregatedInfo)
    isActive(synchronizerAlias, client, waitForActive = false).thereafter { _ =>
      client.close()
    }
  }

  private def waitForActive(
      synchronizerAlias: SynchronizerAlias,
      sequencerAggregatedInfo: SequencerAggregatedInfo,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] = {
    val client = sequencerConnectClient(synchronizerAlias, sequencerAggregatedInfo)
    isActive(synchronizerAlias, client, waitForActive = true)
      .subflatMap(isActive =>
        Either.cond(
          isActive,
          (),
          SynchronizerRegistryError.ConnectionErrors.ParticipantIsNotActive
            .Error(s"Participant $participantId is not active"): SynchronizerRegistryError,
        )
      )
      .thereafter { _ =>
        client.close()
      }
  }

  private def isActive(
      synchronizerAlias: SynchronizerAlias,
      client: SequencerConnectClient,
      waitForActive: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Boolean] =
    client
      .isActive(waitForActive = waitForActive)
      .leftMap(SynchronizerRegistryHelpers.toSynchronizerRegistryError(synchronizerAlias))

  private def sequencerConnectClientBuilder: SequencerConnectClient.Builder = {
    (synchronizerAlias: SynchronizerAlias, config: SequencerConnection) =>
      SequencerConnectClient(
        participantId,
        synchronizerAlias,
        config,
        participantNodeParameters.processingTimeouts,
        participantNodeParameters.sequencerClient.clientChannelParams(
          participantNodeParameters.tracing.propagation
        ),
        loggerFactory,
      )
  }
}

object SynchronizerRegistryHelpers {

  final case class SequencerAggregatedInfo(
      psid: PhysicalSynchronizerId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
      expectedSequencersO: Option[NonEmpty[Map[SequencerAlias, SequencerId]]],
      sequencerConnections: SequencerConnections,
  )

  private[synchronizer] final case class SynchronizerHandle(
      synchronizerId: PhysicalSynchronizerId,
      alias: SynchronizerAlias,
      staticParameters: StaticSynchronizerParameters,
      sequencer: RichSequencerClient,
      channelSequencerClientO: Option[SequencerChannelClient],
      topologyClient: SynchronizerTopologyClientWithInit,
      topologyFactory: TopologyComponentFactory,
      persistentState: SyncPersistentState,
      syncCryptoApi: SynchronizerCryptoClient,
      timeouts: ProcessingTimeout,
  )

  private def toSynchronizerRegistryError(alias: SynchronizerAlias)(
      error: SequencerConnectClient.Error
  )(implicit loggingContext: ErrorLoggingContext): SynchronizerRegistryError =
    error match {
      case SequencerConnectClient.Error.DeserializationFailure(e) =>
        SynchronizerRegistryError.SynchronizerRegistryInternalError.DeserializationFailure(e)
      case SequencerConnectClient.Error.InvalidResponse(cause) =>
        SynchronizerRegistryError.SynchronizerRegistryInternalError.InvalidResponse(cause, None)
      case SequencerConnectClient.Error.InvalidState(cause) =>
        SynchronizerRegistryError.SynchronizerRegistryInternalError.InvalidState(cause)
      case SequencerConnectClient.Error.Transport(message) =>
        SynchronizerRegistryError.ConnectionErrors.SynchronizerIsNotAvailable.Error(alias, message)
    }

  def fromSynchronizerAliasManagerError(
      error: SynchronizerAliasManager.Error
  )(implicit loggingContext: ErrorLoggingContext): SynchronizerRegistryError =
    error match {
      case SynchronizerAliasManager.GenericError(reason) =>
        SynchronizerRegistryError.HandshakeErrors.HandshakeFailed.Error(reason)
    }

  private[participant] def copyTopologyStateFromLocalPredecessorIfNeeded(
      synchronizerPredecessor: Option[SynchronizerPredecessor],
      persistentState: SyncPersistentState,
      syncPersistentStateManager: SyncPersistentStateManager,
      metrics: ParticipantMetrics,
  )(implicit
      ec: ExecutionContext,
      loggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, SynchronizerRegistryError, Unit] = {
    implicit val traceContext: TraceContext = loggingContext.traceContext
    val predecessorSyncStateO = synchronizerPredecessor
      .flatMap(pre => syncPersistentStateManager.get(pre.psid).map(pre -> _))

    EitherT.right(
      predecessorSyncStateO
        .traverse_ { case (predecessor, predecessorSyncState) =>
          val isTopologyInitialized = persistentState.connectivityStatusStore.isTopologyInitialized
          val shouldCopyTopology = !isTopologyInitialized && !predecessor.isLateUpgrade
          val copyAction = if (shouldCopyTopology) {
            for {
              _ <- persistentState.topologyStore
                .copyFromPredecessorSynchronizerStore(
                  predecessorSyncState.topologyStore
                )

              predecessorDispatchingWatermarkO <-
                predecessorSyncState.topologyStore.currentDispatchingWatermark
              _ <- predecessorDispatchingWatermarkO.traverse_(
                persistentState.topologyStore.updateDispatchingWatermark
              )
              _ <- persistentState.connectivityStatusStore.setTopologyInitialized()
            } yield ()
          } else {
            if (predecessor.isLateUpgrade)
              loggingContext.info(
                s"LSU to ${persistentState.psid.suffix}: Topology will not be copied because of late upgrade"
              )

            FutureUnlessShutdown.unit
          }

          copyAction.thereafter(_ =>
            metrics.setLsuStatus(
              ParticipantMetrics.LsuStatus.LocalCopyDone,
              persistentState.psid.opaque,
            )
          )
        }
    )
  }
}
