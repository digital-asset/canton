// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer

import cats.data.EitherT
import cats.kernel.Semigroup
import cats.syntax.eq.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.connection.GrpcApiInfoService
import com.digitalasset.canton.connection.v30.ApiInfoServiceGrpc
import com.digitalasset.canton.crypto.{SigningKeyUsage, SynchronizerCryptoClient}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.health.HealthListener
import com.digitalasset.canton.health.admin.data.TopologyQueueStatus
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.Storage
import com.digitalasset.canton.sequencer.admin.v30.{
  SequencerAdministrationServiceGrpc,
  SequencerPruningAdministrationServiceGrpc,
  SequencerTrafficInspectionServiceGrpc,
}
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.UnthrottledAsync
import com.digitalasset.canton.sequencing.client.SequencerClient
import com.digitalasset.canton.sequencing.handlers.{
  DiscardIgnoredEvents,
  EnvelopeOpener,
  StripSignature,
}
import com.digitalasset.canton.sequencing.traffic.TrafficControlProcessor
import com.digitalasset.canton.store.{IndexedPhysicalSynchronizer, SequencerCounterTrackerStore}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.admin.data.{
  SequencerAdminStatus,
  SequencerHealthStatus,
}
import com.digitalasset.canton.synchronizer.sequencer.config.{
  SequencerLimits,
  SequencerNodeParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.time.{
  BroadcastTimeTrackerImpl,
  LsuSequencingBounds,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.SequencerConnectServerInterceptor
import com.digitalasset.canton.synchronizer.sequencing.service.*
import com.digitalasset.canton.synchronizer.sequencing.service.channel.{
  GrpcSequencerChannelCallEnd,
  GrpcSequencerChannelService,
}
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.SynchronizerTopologyClientWithInit
import com.digitalasset.canton.topology.processing.{
  EffectiveTime,
  SequencedTime,
  TopologyTransactionProcessingSubscriber,
  TopologyTransactionProcessor,
}
import com.digitalasset.canton.topology.store.TopologyStore
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyChangeOp.Replace
import com.digitalasset.canton.topology.transaction.{
  LsuAnnouncement,
  LsuSequencerConnectionSuccessor,
  MediatorSynchronizerState,
  SequencerSynchronizerState,
  SynchronizerTrustCertificate,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ErrorUtil, FutureUtil, MonadUtil}
import com.digitalasset.canton.{SequencerCounter, config}
import com.google.common.annotations.VisibleForTesting
import io.grpc.{ServerInterceptors, ServerServiceDefinition}
import org.apache.pekko.stream.Materializer

import scala.concurrent.{ExecutionContext, Future}

final case class SequencerAuthenticationConfig(
    nonceExpirationInterval: config.NonNegativeFiniteDuration,
    maxTokenExpirationInterval: config.NonNegativeFiniteDuration,
) {
  // only authentication tokens are supported
  val check: AuthenticationCheck = AuthenticationCheck.AuthenticationToken
}

object SequencerAuthenticationConfig {
  val Disabled: Option[SequencerAuthenticationConfig] = None
}

/** Run a sequencer and its supporting services.
  *
  * @param staticSynchronizerParameters
  *   The set of members to register on startup statically.
  * @param syncCrypto
  *   The sync crypto used for operations related to the Canton protocol, allowing the use of
  *   session signing keys.
  * @param syncCryptoForAuthentication
  *   The sync crypto used for sequencer authentication, where session signing keys are not used.
  *   Creates a sequencer client and connect it to a topology client to power sequencer
  *   authentication.
  */
class SequencerRuntime(
    val sequencerId: SequencerId,
    val sequencer: Sequencer,
    @VisibleForTesting val client: SequencerClient,
    staticSynchronizerParameters: StaticSynchronizerParameters,
    localNodeParameters: SequencerNodeParameters,
    sequencerLimits: SequencerLimits,
    lsuSequencingBounds: Option[LsuSequencingBounds],
    val timeTracker: SynchronizerTimeTracker,
    val metrics: SequencerMetrics,
    physicalIndexedSynchronizer: IndexedPhysicalSynchronizer,
    val syncCrypto: SynchronizerCryptoClient,
    val syncCryptoForAuthentication: SynchronizerCryptoClient,
    synchronizerTopologyManager: SynchronizerTopologyManager,
    topologyStore: TopologyStore[SynchronizerStore],
    topologyClient: SynchronizerTopologyClientWithInit,
    topologyProcessor: TopologyTransactionProcessor,
    topologyManagerStatusO: Option[TopologyManagerStatus],
    @VisibleForTesting val storage: Storage,
    clock: Clock,
    staticMembersToRegister: Seq[Member],
    authenticationServices: AuthenticationServices,
    sequencerService: GrpcSequencerService,
    sequencerChannelServiceO: Option[GrpcSequencerChannelService],
    synchronizerOutbox: SynchronizerOutboxHandle,
    protected val loggerFactory: NamedLoggerFactory,
    runtimeReadyPromise: PromiseUnlessShutdown[Unit],
)(implicit
    executionContext: ExecutionContext,
    materializer: Materializer,
    traceContext: TraceContext,
) extends FlagCloseable
    with HasCloseContext
    with NamedLogging {

  override protected def timeouts: ProcessingTimeout = localNodeParameters.processingTimeouts

  def psid: PhysicalSynchronizerId = physicalIndexedSynchronizer.psid

  def initialize()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    def keyCheckET =
      EitherT {
        syncCrypto
          .currentSnapshotApproximation(TraceContext.empty)
          .flatMap { snapshot =>
            val ipsSnapshot = snapshot.ipsSnapshot
            ipsSnapshot
              .signingKeys(sequencerId, SigningKeyUsage.ProtocolOnly)
              .map { keys =>
                Either.cond(
                  keys.nonEmpty,
                  (),
                  s"Missing sequencer keys at ${ipsSnapshot.referenceTime}.",
                )
              }
          }
      }

    def registerInitialMembers: EitherT[FutureUnlessShutdown, String, Unit] = {
      logger.debug(s"Registering initial sequencer members: $staticMembersToRegister")
      // Bounded by the batching parallelism: each member is registered with a database write, and
      // the number of members on the synchronizer is not capped here. The registrations are
      // independent and idempotent.
      MonadUtil
        .parTraverseWithLimit_(localNodeParameters.batchingConfig.parallelism)(
          staticMembersToRegister
        ) { member =>
          for {
            firstKnownAtO <- EitherT.right(
              topologyClient.headSnapshot.memberFirstKnownAt(member)
            )
            _ <- {
              firstKnownAtO match {
                case Some((_, firstKnownAtEffectiveTime)) =>
                  sequencer
                    .registerMemberInternal(member, firstKnownAtEffectiveTime.value)
                    .leftMap(_.toString)
                case None =>
                  EitherT.leftT[FutureUnlessShutdown, Unit](s"Member $member not known in topology")
              }
            }
          } yield ()
        }
    }

    for {
      _ <- keyCheckET
      _ <- registerInitialMembers
    } yield ()
  }

  sequencer
    .registerOnHealthChange(new HealthListener {
      override def name: String = "SequencerRuntime"

      override def poke()(implicit traceContext: TraceContext): Unit = {
        val status = sequencer.getState
        if (!status.isActive && !isClosing) {
          logger.warn(
            s"Sequencer is unhealthy, so disconnecting all members. ${status.details.getOrElse("")}"
          )
          // Run into a Future because closing subscriptions can take time, especially when having DB connection issues
          FutureUtil.doNotAwait(
            Future(sequencerService.disconnectAllMembers()),
            "Failed to disconnect members",
          )
          sequencerChannelServiceO.foreach(channelService =>
            FutureUtil.doNotAwait(
              Future(channelService.disconnectAllMembers()),
              "Failed to disconnect members from sequencer channels",
            )
          )
        } else {
          logger.info(s"Sequencer is healthy")
        }
      }
    })
    .discard[Boolean]

  def health: SequencerHealthStatus = sequencer.getState

  def topologyQueue: TopologyQueueStatus = TopologyQueueStatus(
    manager = topologyManagerStatusO.map(_.queueSize).getOrElse(0),
    dispatcher = synchronizerOutbox.queueSize,
    clients = topologyClient.numPendingChanges,
  )

  def adminStatus: SequencerAdminStatus = sequencer.adminStatus

  def fetchActiveMembers(): Seq[Member] =
    sequencerService.membersWithActiveSubscriptions

  def registerAdminGrpcServices(
      register: ServerServiceDefinition => Unit
  ): Unit = {
    sequencer.adminServices.foreach(register)
    register(
      SequencerAdministrationServiceGrpc.bindService(
        sequencerAdministrationService,
        executionContext,
      )
    )
    register(
      SequencerTrafficInspectionServiceGrpc.bindService(
        SequencerTrafficInspectionService,
        executionContext,
      )
    )
    register(
      SequencerPruningAdministrationServiceGrpc.bindService(
        new GrpcSequencerPruningAdministrationService(sequencer, loggerFactory),
        executionContext,
      )
    )
    // register the api info services
    register(
      ApiInfoServiceGrpc.bindService(
        new GrpcApiInfoService(
          CantonGrpcUtil.ApiName.AdminApi
        ),
        executionContext,
      )
    )
  }

  /** Sets the inbound message size limit of the public gRPC server, which channel messages share.
    */
  def setSequencerChannelMaxRequestSize(size: NonNegativeInt): Unit =
    sequencerChannelServiceO.foreach(_.setMaxRequestSize(size))

  def sequencerServices(implicit ec: ExecutionContext): Seq[ServerServiceDefinition] = {
    def interceptAuthentication(
        svcDef: ServerServiceDefinition
    ) = {
      import scala.jdk.CollectionConverters.*
      // use the auth service interceptor
      val interceptors =
        (List(
          authenticationServices.authenticationServerInterceptor
        )).asJava

      ServerInterceptors.intercept(svcDef, interceptors)
    }

    Seq(
      ServerInterceptors.intercept(
        v30.SequencerConnectServiceGrpc.bindService(
          new GrpcSequencerConnectService(
            psid,
            sequencerId,
            staticSynchronizerParameters,
            synchronizerTopologyManager,
            syncCrypto,
            clock,
            lsuSequencingBounds,
            sequencerLimits,
            sanitizePublicErrorMessages = localNodeParameters.sanitizePublicErrorMessages,
            disableReleaseVersionHandshakeCheck =
              localNodeParameters.disableReleaseVersionHandshakeCheck,
            minimumClientBinaryVersion = localNodeParameters.minimumClientBinaryVersion,
            metrics,
            loggerFactory,
          )(ec),
          executionContext,
        ),
        new SequencerConnectServerInterceptor(loggerFactory),
      ),
      v30.SequencerAuthenticationServiceGrpc
        .bindService(authenticationServices.sequencerAuthenticationService, ec),
      interceptAuthentication(
        v30.SequencerServiceGrpc.bindService(sequencerService, ec)
      ),
      ApiInfoServiceGrpc.bindService(
        new GrpcApiInfoService(
          CantonGrpcUtil.ApiName.SequencerPublicApi
        ),
        executionContext,
      ),
    ) :++ sequencerChannelServiceO
      .map(svc =>
        interceptAuthentication(
          ServerInterceptors.intercept(
            v30.SequencerChannelServiceGrpc.bindService(svc, ec),
            new GrpcSequencerChannelCallEnd.Interceptor,
          )
        )
      )
      .toList
  }

  @VisibleForTesting
  protected[canton] val topologyManagerSequencerCounterTrackerStore: SequencerCounterTrackerStore =
    SequencerCounterTrackerStore(
      storage,
      physicalIndexedSynchronizer,
      timeouts,
      loggerFactory,
    )

  logger.info("Subscribing to topology transactions for auto-registering members")
  topologyProcessor.subscribe(new TopologyTransactionProcessingSubscriber {
    override val executionOrder: Int = 1
    // member registration comes first in the list as it has the highest priority for receiving topology updates
    // the default value is 10, cryptoApi is assigned value 2

    override def observed(
        sequencedTimestamp: SequencedTime,
        effectiveTimestamp: EffectiveTime,
        sequencerCounter: SequencerCounter,
        transactions: Seq[GenericSignedTopologyTransaction],
    )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {

      val possibleNewMembers = transactions.map(_.mapping).flatMap {
        case dtc: SynchronizerTrustCertificate => Seq(dtc.participantId)
        case mds: MediatorSynchronizerState => mds.active ++ mds.observers
        case sds: SequencerSynchronizerState => sds.active ++ sds.observers
        case _ => Seq.empty
      }

      // Bounded by the batching parallelism: each member is registered with a database write, and
      // the number of members in one topology change is not capped here. The registrations are
      // independent and idempotent.
      MonadUtil
        .parTraverseWithLimit_(localNodeParameters.batchingConfig.parallelism)(possibleNewMembers) {
          member =>
            logger.info(s"Topology change has triggered sequencer registration of member $member")
            sequencer.registerMemberInternal(member, effectiveTimestamp.value)
        }
        .valueOr(e =>
          ErrorUtil.internalError(new RuntimeException(s"Failed to register member: $e"))
        )
    }
  })

  logger.info("Subscribing to topology transactions for logical synchronizer upgrade announcements")
  topologyProcessor.subscribe(new TopologyTransactionProcessingSubscriber {

    override def observed(
        sequencedTimestamp: SequencedTime,
        effectiveTimestamp: EffectiveTime,
        sequencerCounter: SequencerCounter,
        transactions: Seq[GenericSignedTopologyTransaction],
    )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {

      transactions.mapFilter(_.selectMapping[LsuAnnouncement]).map(_.transaction).foreach { tx =>
        sequencer
          .updateLsuSuccessor(
            tx.mapping.successor,
            effectiveTimestamp,
            isReplace = tx.operation === Replace,
          )
      }

      transactions
        .mapFilter(_.selectMapping[LsuSequencerConnectionSuccessor])
        .map(_.transaction)
        .foreach { tx =>
          sequencer
            .handleLsuSequencerConnectionSuccessor(tx)
        }

      FutureUnlessShutdown.unit
    }
  })

  private val broadcastTimeTracker = new BroadcastTimeTrackerImpl(loggerFactory)

  private val topologyHandler = topologyProcessor.createHandler(psid)
  private val trafficProcessor =
    new TrafficControlProcessor(
      syncCrypto,
      psid,
      sequencer.rateLimitManager.flatMap(_.balanceKnownUntil),
      loggerFactory,
    )

  sequencer.rateLimitManager.foreach(rlm => trafficProcessor.subscribe(rlm.balanceUpdateSubscriber))

  private val unthrottledAsyncSemigroup = Semigroup[UnthrottledAsync]
  private val eventHandler = StripSignature(
    broadcastTimeTracker
      .combineWith(topologyHandler)(unthrottledAsyncSemigroup.combine)
      .combineWith(trafficProcessor)(unthrottledAsyncSemigroup.combine)
  )

  private val sequencerAdministrationService =
    new GrpcSequencerAdministrationService(
      sequencer,
      client,
      topologyStore,
      topologyClient,
      timeTracker,
      staticSynchronizerParameters,
      authenticationServices.memberAuthenticationService,
      localNodeParameters,
      loggerFactory,
    )

  private val SequencerTrafficInspectionService =
    new GrpcSequencerTrafficInspectionService(
      sequencer,
      loggerFactory,
    )

  def initializeAll()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    for {
      _ <- initialize()
      _ = logger.debug("Subscribing topology client within sequencer runtime")
      _ <- EitherT
        .right(
          client.subscribeTracking(
            topologyManagerSequencerCounterTrackerStore,
            DiscardIgnoredEvents(loggerFactory) {
              EnvelopeOpener(
                staticSynchronizerParameters.protocolVersion,
                syncCrypto.pureCrypto,
                topologyClient,
              )(
                eventHandler
              )
            },
            timeTracker,
          )
        )
      _ <- synchronizerOutbox.startup()
      // Note: we use head snapshot as we want the latest announced upgrade anyway, an overlapping update is idempotent

      synchronizerUpgradeO <- EitherT.right(
        topologyClient.headSnapshot.announcedLsu()
      )

      sequencerSuccessors <- EitherT
        .right(synchronizerUpgradeO.traverse { case (successor, _) =>
          topologyClient.headSnapshot.sequencerConnectionSuccessors(successorPsid = successor.psid)
        })
        .map(_.getOrElse(Map.empty))

    } yield {
      synchronizerUpgradeO.foreach { case (successor, effectiveTime) =>
        sequencer.updateLsuSuccessor(successor, effectiveTime, isReplace = true)
      }

      sequencerSuccessors
        .get(sequencerId)
        .foreach(sequencer.handleLsuSequencerConnectionSuccessor)

      logger.info("Sequencer runtime initialized")
      runtimeReadyPromise.outcome_(())
    }

  override def onClosed(): Unit =
    LifeCycle.close(
      synchronizerOutbox,
      synchronizerTopologyManager,
      LifeCycle.toCloseableOption(sequencer.rateLimitManager),
      timeTracker,
      syncCrypto,
      topologyClient,
      client,
      topologyProcessor,
      topologyManagerSequencerCounterTrackerStore,
      sequencerService,
      LifeCycle.toCloseableOption(sequencerChannelServiceO),
      authenticationServices.memberAuthenticationService,
      sequencer,
    )(logger)
}
