// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc

import cats.Eq
import cats.data.OptionT
import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  AsyncCloseable,
  AsyncOrSyncCloseable,
  FlagCloseableAsync,
  FutureUnlessShutdown,
  PromiseUnlessShutdown,
  SyncCloseable,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.networking.grpc.ClientChannelBuilder
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.SequencerNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  AuthenticationInitialState,
  P2PEndpoint,
  completeGrpcStreamObserver,
  createNettyClientChannelBuilder,
  failGrpcStreamObserver,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication.{
  P2PAddAuthTokenHeaderGrpcServerInterceptor,
  P2PAddEndpointHeaderGrpcClientInterceptor,
  P2PCheckAuthenticationGrpcClientInterceptor,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.transport.{
  P2PNettyChannelInstrumentation,
  P2PTransportMetricsPublisher,
  P2PTransportMetricsServerInterceptor,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.PekkoEnv
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PConnectionState.Error
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PMetrics.emitIdentityEquivocation
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.P2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PAddress,
  P2PConnectionEventListener,
  P2PConnectionSetupId,
  P2PNetworkRef,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.{
  ResultWithLogs,
  abort,
  objId,
  toUnitFutureUS,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.NamedLoggingUtils
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.IdentityContextHelper
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.{
  BftOrderingMessage,
  BftOrderingMessageBody,
  BftOrderingServiceGrpc,
  ConnectionOpened,
}
import com.digitalasset.canton.time.{Clock, NonNegativeFiniteDuration}
import com.digitalasset.canton.topology.SequencerId
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.EitherUtil.*
import com.digitalasset.canton.util.collection.BoundedQueue
import com.digitalasset.canton.util.collection.BoundedQueue.DropStrategy
import com.digitalasset.canton.util.{
  AtomicUtil,
  DelayUtil,
  FutureUnlessShutdownUtil,
  GrpcStreamingUtils,
  Mutex,
}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.google.protobuf.timestamp.Timestamp
import io.grpc.stub.{
  AbstractStub,
  CallStreamObserver,
  ClientCallStreamObserver,
  ClientResponseObserver,
  StreamObserver,
}
import io.grpc.{Channel, ClientInterceptors, ManagedChannel}
import org.slf4j.event.Level

import java.net.SocketAddress
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{ExecutorService, RejectedExecutionException, ThreadLocalRandom}
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, ExecutionContextExecutor, Future, blocking}
import scala.jdk.CollectionConverters.SeqHasAsJava
import scala.jdk.DurationConverters.ScalaDurationOps
import scala.math.Ordering.Implicits.infixOrderingOps
import scala.util.{Failure, Success, Try}

private[bftordering] final class P2PGrpcConnectionManager(
    pvv: ProtocolVersionValidation,
    thisNode: BftNodeId,
    p2pConnectionManagementConfig: P2PConnectionManagementConfig,
    p2pGrpcConnectionState: P2PGrpcConnectionState, // Owns it and closes it
    p2pEndpointsStore: P2PEndpointsStore[PekkoEnv],
    // None if authentication is disabled
    authenticationInitialState: Option[AuthenticationInitialState],
    serverToClientAuthenticationEndpoint: Option[P2PEndpoint],
    p2pConnectionEventListener: P2PConnectionEventListener,
    p2pNetworkIn: ModuleRef[BftOrderingMessage],
    metrics: BftOrderingMetrics,
    clock: Clock,
    transportMetricsConfig: P2PTransportMetricsConfig,
    longRunningExecutor: ExecutorService,
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
)(implicit executionContextExecutor: ExecutionContextExecutor, metricsContext: MetricsContext)
    extends NamedLogging
    with NamedLoggingUtils
    with FlagCloseableAsync { self =>

  import P2PGrpcConnectionManager.*

  private val random = ThreadLocalRandom.current()

  private val isAuthenticationEnabled: Boolean = authenticationInitialState.isDefined

  private val longRunningExecutionContext = ExecutionContext.fromExecutor(longRunningExecutor)

  private[grpc] val stateRef = new AtomicReference[State](State())

  p2pGrpcConnectionState.registerDisplacedEndpointRefsListener { (endpointIds, traceContext) =>
    implicit val tc: TraceContext = traceContext
    // Only attempts whose owning ref no longer owns the endpoint are stopped, each checked by its
    //  attempt ID, so a replacement attempt is preserved. The setups are notified as disconnected
    //  to balance their earlier connection notifications.
    stopOutgoingConnectionAttemptsWithoutOwningRefs(endpointIds).foreach {
      case (endpointId, setupId) => notifyEndpointDisconnection(setupId, endpointId)
    }
  }

  private val clientChannelBuilder = ClientChannelBuilder(loggerFactory)

  // Optional HTTP/2- and TCP-level transport instrumentation and metrics publishing.
  //  Both are only created when transport metrics are enabled in the configuration.
  private val transportInstrumentationO: Option[P2PNettyChannelInstrumentation] =
    Option.when(transportMetricsConfig.enabled)(
      new P2PNettyChannelInstrumentation(transportMetricsConfig.preferEpoll, loggerFactory)
    )

  private val transportMetricsPublisherO: Option[P2PTransportMetricsPublisher] =
    Option.when(transportMetricsConfig.enabled)(
      new P2PTransportMetricsPublisher(
        transportMetricsConfig.pollInterval.toInternal,
        transportInstrumentationO,
        metrics,
        clock,
        timeouts,
        loggerFactory,
      )
    )

  // Called by the connection-managing actor when establishing a connection to an endpoint
  def getPeerSenderOrStartConnection(
      p2pAddress: P2PAddress,
      owningNetworkRef: P2PNetworkRef[BftOrderingMessage],
  )(implicit traceContext: TraceContext): Option[PeerSender] =
    if (!isClosing) {
      p2pGrpcConnectionState
        .associateP2PEndpointIdToBftNodeId(p2pAddress, owningNetworkRef)
        .flatMap(_.toOption)
        .flatMap { _ =>
          val maybeP2PEndpoint = p2pAddress.maybeP2PEndpoint
          p2pGrpcConnectionState.getSender(p2pAddress.id) match {
            case found @ Some(_) =>
              // A sender may be present due to an incoming connection, so we need to stop trying to connect
              maybeP2PEndpoint
                .map(_.id)
                .foreach { p2pEndpointId =>
                  logger.debug(
                    s"Found existing sender for $p2pEndpointId " +
                      "(from either fully connected incoming or outgoing connection), " +
                      "checking and shutting down any in-progress outgoing connection potentially started earlier"
                  )
                  shutdownOutgoingConnectionIfNeeded(
                    p2pEndpointId,
                    onlyIfNotFullyConnected = true,
                  ).discard
                }
              found
            case _ =>
              logger.debug(
                s"Requested a send but no sender found for $p2pAddress; if the endpoint is known, " +
                  "ensuring an outgoing connection is established or being established asynchronously"
              )
              maybeP2PEndpoint.foreach(connectIfNeeded(_, owningNetworkRef).discard)
              None
          }
        }
    } else {
      logger.debug(
        s"P2P gRPC connection manager not providing a sender for $p2pAddress due to shutdown"
      )
      None
    }

  // Only explicit operator removal clears identity bindings. Actor teardown is restricted to
  //  state still owned by that actor; transport and self-connection cleanup retain bindings.
  def shutdownConnection(
      p2pAddressId: P2PAddress.Id,
      clearNetworkRefAssociations: Boolean,
      closeNetworkRefs: Boolean,
      clearEndpointAssociations: Boolean,
      expectedNetworkRefO: Option[P2PNetworkRef[BftOrderingMessage]] = None,
  )(implicit traceContext: TraceContext): Unit = {
    logger.info(
      s"Shutting down asynchronously any incoming or outgoing connection to $p2pAddressId"
    )
    // Ref cleanup closes the old ref, which can allow a replacement ref and outgoing connection
    //  attempt to be installed before shutdown continues. Read outgoing connections before cleanup
    //  so we can stop only the saved outgoing connection attempt IDs, preserving replacements.
    val outgoingConnections = stateRef.get().p2pOutgoingConnectionsStatus
    val (peerSenderO, affectedP2PEndpointIds) =
      p2pGrpcConnectionState
        .shutdownConnectionAndReturnPeerSender(
          p2pAddressId,
          clearNetworkRefAssociations,
          closeNetworkRefs,
          clearEndpointAssociations,
          expectedNetworkRefO,
        )
    val stoppedOutgoingSetups =
      stopOutgoingConnectionAttemptsAfterRefCleanup(affectedP2PEndpointIds, outgoingConnections)
    peerSenderO.foreach { peerSender =>
      completeGrpcStreamObserver(peerSender, logger)
      unregisterServerPeerTransportMetrics(peerSender)
    }
    // Notify each setup that was active for every endpoint sharing the torn-down sender/network
    //  ref. Outgoing setup emits onConnect when the channel opens, before authentication and
    //  sender registration, so sender cleanup alone cannot always balance the notification.
    notifyEndpointDisconnections(peerSenderO, affectedP2PEndpointIds, stoppedOutgoingSetups)
  }

  // Called by the peer receiver of an outgoing connection on error and on completion,
  //  which also occurs in case of duplicate connection.
  //  No network ref associations must be changed and no network ref must be closed,
  //  as the connection will be re-established.
  private[grpc] def shutdownOutgoingConnectionDueToRemoteCompletion(
      peerEndpointId: P2PEndpoint.Id,
      peerSender: PeerSender,
  )(implicit traceContext: TraceContext): Unit = {
    logger.info(
      s"Shutting down asynchronously any (active or duplicate) outgoing connection to $peerEndpointId " +
        "due to remote completion"
    )
    cleanupOutgoingConnection(peerSender, Some(peerEndpointId), completeSender = true)
  }

  private def cleanupOutgoingConnection(
      peerSender: PeerSender,
      endpointHint: Option[P2PEndpoint.Id],
      completeSender: Boolean,
  )(implicit traceContext: TraceContext): Unit = {
    // Resolve the attempt from the sender's setup ID, not the address used by the network ref.
    //  A node-addressed ref can send through an outgoing connection created for an endpoint.
    val matchingAttempts =
      stateRef
        .get()
        .p2pOutgoingConnectionsStatus
        .toOption
        .toList
        .flatMap(_.iterator.collect {
          case (endpointId, status)
              if status.attemptId.connectionSetupId === peerSender.connectionSetupId =>
            endpointId -> status.attemptId
        })
    // The attempt check also protects a replacement installed after taking the snapshot.
    matchingAttempts.foreach { case (endpointId, attemptId) =>
      shutdownOutgoingConnectionIfNeeded(
        endpointId,
        onlyIfNotFullyConnected = false,
        expectedOutgoingConnectionAttemptIdO = Some(attemptId),
      ).discard
    }
    if (completeSender) completeGrpcStreamObserver(peerSender, logger)
    val affectedEndpointIds =
      p2pGrpcConnectionState.unassociateSenderAndReturnEndpointIds(peerSender)
    // A losing or already removed sender still needs its own setup notification balanced.
    (affectedEndpointIds ++ matchingAttempts.map(
      _._1
    ) ++ endpointHint.toList ++ peerSender.maybeP2PEndpointId.toList).distinct
      .foreach(notifyEndpointDisconnection(peerSender.connectionSetupId, _))
  }

  // Called by the peer receiver of an incoming connection on error and on completion,
  //  which also occurs in case of duplicate connection.
  //  Close the incoming network ref so it cannot re-establish the connection, but retain
  //  endpoint identity bindings until explicit operator removal.
  private[grpc] def shutdownIncomingConnectionDueToRemoteCompletion(
      peerSender: PeerSender
  )(implicit traceContext: TraceContext): Unit = {
    logger.info(
      s"Shutting down (active or duplicate) incoming connection with peer sender $peerSender"
    )
    completeGrpcStreamObserver(peerSender, logger)
    cleanupIncomingConnection(peerSender)
  }

  // Incoming connections are registered for transport metrics in a server registry keyed by the
  //  peer's BFT node ID (see `targetBftNodeIdRef`). This must be undone on every incoming sender
  //  teardown path, else the peer lingers in the registry and its gauges are kept indefinitely.
  //  The removal is tied to this specific sender: it is a no-op both for outgoing senders (never
  //  registered) and for a losing duplicate incoming sender whose entry was won by another sender.
  private def unregisterServerPeerTransportMetrics(peerSender: PeerSender): Unit =
    peerSender.targetBftNodeIdRef
      .get()
      .foreach(peer => transportMetricsPublisherO.foreach(_.unregisterServerPeer(peer, peerSender)))

  private def notifyEndpointDisconnection(
      setupId: P2PConnectionSetupId,
      peerEndpointId: P2PEndpoint.Id,
  )(implicit
      traceContext: TraceContext
  ): Unit =
    p2pConnectionEventListener.onDisconnect(setupId, peerEndpointId)

  private def notifyIncomingSetupDisconnection(
      setupId: P2PConnectionSetupId,
      maybeP2PEndpointId: Option[P2PEndpoint.Id],
  )(implicit traceContext: TraceContext): Unit =
    maybeP2PEndpointId.foreach(notifyEndpointDisconnection(setupId, _))

  override def closeAsync(): Seq[AsyncOrSyncCloseable] = {
    import TraceContext.Implicits.Empty.*
    // Stop the metrics publisher first, but keep the transport instrumentation (which owns the
    //  client epoll event-loop group shared by all instrumented channels) alive until every
    //  managed channel has finished shutting down. Closing the event-loop group too early makes
    //  channel shutdown run against an already-terminating executor, which can fail or time out.
    val perChannelCloseables =
      stateRef
        .getAndUpdate(_ => State(UnlessShutdown.AbortedDueToShutdown)) match {

        case State(UnlessShutdown.Outcome(state)) =>
          state
            .map { case (p2pEndpointId, outgoingConnectionStatus) =>
              val cwO = outgoingConnectionStatus.connectWorkerO
              logger.debug(
                s"Closing connection to $p2pEndpointId with status $outgoingConnectionStatus, step 1: " +
                  (if (cwO.isEmpty) "no connect worker to wait for"
                   else "waiting for connect worker to complete before closing the gRPC channel")
              )
              p2pEndpointId ->
                (for {
                  // Use .unwrap to convert FutureUnlessShutdown to Future[UnlessShutdown[Unit]]
                  // preventing a short-circuit on an AbortedDueToShutdown
                  _ <- cwO.map(_.unwrap).getOrElse(Future.successful(()))
                  chO = outgoingConnectionStatus.channelO
                  _ = logger.debug(
                    s"Closing connection to $p2pEndpointId with status $outgoingConnectionStatus, step 2: " +
                      (if (chO.isEmpty) "no gRPC channel to shutdown"
                       else "shutting down gRPC channel")
                  )
                  _ <-
                    chO
                      .map { case (channel, authenticationContextO) =>
                        shutdownGrpcChannelIfNeeded(
                          p2pEndpointId,
                          channel,
                          authenticationContextO,
                        ).unwrap
                      }
                      .getOrElse(Future.successful(()))
                } yield ())
            }
            .map { case (p2pEndpointId, closer) =>
              AsyncCloseable(
                s"bft-ordering-grpc-networking-connection-manager-connection-$p2pEndpointId",
                closer,
                timeouts.closing,
              )
            }
            .toSeq

        case State(UnlessShutdown.AbortedDueToShutdown) =>
          Seq.empty
      }

    SyncCloseable(
      "bft-ordering-p2p-transport-metrics-publisher",
      transportMetricsPublisherO.foreach(_.close()),
    ) +:
      AsyncCloseable(
        "bft-ordering-grpc-networking-connection-manager-connection-state-close",
        closeConnectionState(),
        timeouts.closing,
      ) +:
      (perChannelCloseables :+
        SyncCloseable(
          "bft-ordering-p2p-transport-instrumentation",
          transportInstrumentationO.foreach(_.close()),
        ) :+
        // Clear the publisher's dynamically-registered per-peer gauges last, after all channels have
        //  been torn down (their final samples re-create gauges), so no stale gauge values remain
        //  exported after the orderer stops or conflict with a fresh publisher after a restart.
        SyncCloseable(
          "bft-ordering-p2p-transport-metrics-gauges-clear",
          transportMetricsPublisherO.foreach(_.clearGauges()),
        ))
  }

  private def closeConnectionState()(implicit traceContext: TraceContext): Future[Unit] =
    Future
      .sequence(p2pGrpcConnectionState.connections.map {
        case (maybeP2PEndpointId, maybeBftNodeId) =>
          // Prefer the endpoint ID: a pinned endpoint may hold its own ref without a node-level ref,
          //  which node-addressed cleanup would miss, while endpoint-addressed cleanup also tears
          //  down the shared node transport.
          val maybeP2PAddressId: Option[P2PAddress.Id] =
            maybeP2PEndpointId
              .map(Left(_))
              .orElse(maybeBftNodeId.map(Right(_)))
          Future(
            maybeP2PAddressId.foreach(
              shutdownConnection(
                _,
                clearNetworkRefAssociations = true,
                closeNetworkRefs = true,
                clearEndpointAssociations = false,
              )
            )
          )
      })
      .map(_ => ())

  private def connectIfNeeded(
      p2pEndpoint: P2PEndpoint,
      owningNetworkRef: P2PNetworkRef[BftOrderingMessage],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val p2pEndpointId = p2pEndpoint.id
    val configurationGeneration =
      p2pConnectionEventListener.getEndpointConfigurationGeneration(p2pEndpointId)
    val outgoingConnectionAttemptId =
      OutgoingConnectionAttemptId(owningNetworkRefO = Some(owningNetworkRef))
    logger.debug(s"Ensuring connection to $p2pEndpointId")
    val startConnection =
      AtomicUtil
        .updateAndGetComputed(stateRef)(
          _.attemptTransitionToConnecting(p2pEndpointId, outgoingConnectionAttemptId)
        )
        .logAndExtract(
          logger,
          prefix =
            s"State transition for $p2pEndpointId when attempting to start outgoing connection: ",
        )
    // Registration and ref removal update different atomic states. If teardown removed the ref
    //  before registration, this check stops the newly registered attempt. Otherwise, teardown's
    //  post-removal scan sees it, even if it was absent from the pre-removal snapshot.
    if (!p2pGrpcConnectionState.ownsNetworkRef(Left(p2pEndpointId), owningNetworkRef)) {
      stopOutgoingConnectionAttemptsWithoutOwningRefs(Seq(p2pEndpointId)).discard
      FutureUnlessShutdown.unit
    } else if (startConnection) {
      logger.debug(s"Starting connection for $p2pEndpointId")
      connect(p2pEndpoint, outgoingConnectionAttemptId, configurationGeneration)
    } else {
      logger.debug(s"Connection for $p2pEndpointId is already in progress or established")
      FutureUnlessShutdown.unit
    }
  }

  // Note that we log gRPC channels with their native `toString` to be able to correlate them
  //  with orphaned warnings (leaks) from gRPC itself.

  private def connect(
      p2pEndpoint: P2PEndpoint,
      outgoingConnectionAttemptId: OutgoingConnectionAttemptId,
      configurationGeneration: Option[UUID],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val p2pEndpointId = p2pEndpoint.id
    if (!isClosing) {
      openGrpcChannel(p2pEndpoint, outgoingConnectionAttemptId)
        .flatMap {
          case Some(
                OpenChannel(
                  ch,
                  acO,
                  maybeSequencerIdFromAuthenticationPromiseUS,
                  asyncStub,
                )
              ) =>
            logger.info(
              s"Created a gRPC channel $ch to $p2pEndpointId, starting a connect worker"
            )

            // Notify the new connection for observability purposes
            p2pConnectionEventListener.onConnect(
              outgoingConnectionAttemptId.connectionSetupId,
              Some(p2pEndpointId),
            )

            val sequencerIdUS =
              maybeSequencerIdFromAuthenticationPromiseUS.getOrElse(
                // Authentication is disabled, the peer receiver will use the first message's sentBy to backfill
                PromiseUnlessShutdown.unsupervised[SequencerId]()
              )
            // Add the connection to the state asynchronously as soon as a sequencer ID is available
            val connectWorker =
              addPeerEndpointForOutgoingConnectionOnAuthenticationCompletion(
                p2pEndpoint,
                ch,
                acO,
                asyncStub,
                sequencerIdUS,
                outgoingConnectionAttemptId.connectionSetupId,
                configurationGeneration,
              )
            AtomicUtil
              .updateAndGetComputed(stateRef)(
                _.attemptTransitionToConnectingWithChannelAndWorker(
                  p2pEndpointId,
                  ch,
                  connectWorker,
                )
              )
              .logAndExtract(
                logger,
                prefix =
                  s"State transition for $p2pEndpointId when attempting to connect over gRPC channel with worker: ",
              )
            connectWorker

          case None =>
            FutureUnlessShutdown.unit
        }
    } else {
      logger.info(
        s"Not attempting to create a gRPC channel to connect to $p2pEndpointId due to shutdown"
      )
      FutureUnlessShutdown.unit
    }
  }

  private def addPeerEndpointForOutgoingConnectionOnAuthenticationCompletion(
      p2pEndpoint: P2PEndpoint,
      channel: ManagedChannel,
      authenticationContextO: Option[GrpcSequencerClientAuth],
      asyncStub: BftOrderingServiceGrpc.BftOrderingServiceStub,
      sequencerIdUS: PromiseUnlessShutdown[SequencerId],
      connectionSetupId: P2PConnectionSetupId,
      configurationGeneration: Option[UUID],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val p2pEndpointId = p2pEndpoint.id
    val peerSenderOT =
      createPeerSender(
        p2pEndpoint,
        channel,
        authenticationContextO,
        asyncStub,
        sequencerIdUS,
        connectionSetupId,
      )
    sequencerIdUS.futureUS
      .flatMap { sequencerId =>
        toUnitFutureUS(
          peerSenderOT
            .flatMap { peerSender =>
              logger.info(
                s"P2P endpoint $p2pEndpointId successfully connected and authenticated " +
                  s"as ${sequencerId.toProtoPrimitive}"
              )
              OptionT.liftF(
                completeConnectivitySetupAfterSuccessfulAuthentication(
                  sequencerId,
                  peerSender,
                  Some(p2pEndpoint),
                  maybeOutgoingChannel = Some(channel),
                  configurationGeneration = configurationGeneration,
                )
              )
            }
        )
      }
      .transformWith {
        case f @ Failure(exception) =>
          logger.info(
            s"Failed adding the P2P endpoint $p2pEndpointId, transitioning to disconnected and " +
              s"shutting down the gRPC channel $channel",
            exception,
          )
          val doShutdownChannel =
            AtomicUtil
              .updateAndGetComputed(stateRef)(
                _.attemptTransitionToDisconnectedAfterConnectWorkerFailed(p2pEndpointId, channel)
              )
              .logAndExtract(
                logger,
                s"State transition for $p2pEndpointId after connect worker failure: ",
              )
          if (doShutdownChannel) {
            shutdownGrpcChannelIfNeeded(p2pEndpointId, channel, authenticationContextO)
          } else {
            logger.debug(s"No gRPC channel to shutdown for $p2pEndpointId")
            FutureUnlessShutdown.unit
          }
        case s: Success[?] => FutureUnlessShutdown.unit
      }
  }

  private def completeConnectivitySetupAfterSuccessfulAuthentication(
      sequencerId: SequencerId,
      peerSender: PeerSender,
      // It may be None if the peer is connecting to us and did not communicate its endpoint
      maybeP2PEndpoint: Option[P2PEndpoint],
      // Set only for incoming connections: the peer's remote socket address, used to register the
      //  winning connection for server-side transport metrics (correlated by remote address).
      maybeServerRemoteAddress: Option[SocketAddress] = None,
      // Set only for outgoing connections: the client channel, used to register the winning
      //  connection for client-side transport metrics (correlated by channel identity).
      maybeOutgoingChannel: Option[ManagedChannel] = None,
      configurationGeneration: Option[UUID],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val bftNodeId = SequencerNodeId.toBftNodeId(sequencerId)
    peerSender.targetBftNodeIdRef.set(Some(bftNodeId))
    val maybeP2PEndpointId = maybeP2PEndpoint.map(_.id)
    logger.info(
      s"Associating P2P endpoint $maybeP2PEndpointId with $bftNodeId and new peer sender $peerSender"
    )
    maybeP2PEndpointId.map(
      p2pGrpcConnectionState.associateP2PEndpointIdToBftNodeId(
        _,
        bftNodeId,
        outgoingAttemptCompleting = maybeOutgoingChannel.isDefined,
      )
    ) match {

      // The self check lives in the endpoint association, which is skipped without an endpoint
      //  (e.g., PV36/37 incoming connections), so such a self-connection must be rejected here.
      case None if bftNodeId === thisNode =>
        FutureUnlessShutdown.failed(
          new IllegalStateException(s"Rejecting incoming self-connection from $bftNodeId")
        )

      case None | Some(Right(())) =>
        if (!p2pGrpcConnectionState.addSenderIfMissing(bftNodeId, peerSender)) {
          logger.info(
            s"Completing new peer sender $peerSender for $bftNodeId <-> $maybeP2PEndpointId " +
              "because one already exists"
          )
          completeGrpcStreamObserver(peerSender, logger)
        } else {
          // This sender won the connection race. Only now do we register it for transport metrics,
          //  tying the registration to this specific winning connection (its channel for outgoing,
          //  its remote address for incoming). Registering here rather than before `addSenderIfMissing`
          //  prevents a losing duplicate connection to the same peer from overwriting the active
          //  peer's metrics entry.
          maybeOutgoingChannel.foreach(channel =>
            transportMetricsPublisherO.foreach(_.register(bftNodeId, channel))
          )
          maybeServerRemoteAddress.foreach(remoteAddress =>
            transportMetricsPublisherO.foreach(
              _.registerServerPeer(bftNodeId, remoteAddress, peerSender)
            )
          )
        }

        // Prevents a stuck "sender present, network ref missing" state by ensuring a network ref is
        //  (re)asserted regardless of whether this connection "wins" the race.
        //
        //  This state is generally possible because, even though the sender and the network ref
        //  are both gated on successful authentication, they are created and registered asynchronously and
        //  independently, with potentially different failure reasons and modes.
        //
        //  A "sender present, ref missing" state would be a deadlocked connection-establishment state between two
        //  nodes, requiring manual intervention (restart, or admin remove/re-add), because:
        //
        //  - A registered sender prevents the establishment of a new connection to the same peer.
        //  - The network ref is needed to send messages.
        //  - A registered sender belonging to a failed stream that wasn't cleaned up by remote
        //    completion (e.g. the network dropping the peer's onError) can currently only be cleaned
        //    up by gRPC failing to send, which the missing network ref prevents.
        //
        //  Re-asserting here is safe and idempotent: `addNetworkRefIfMissing` doesn't touch the state
        //  when a ref exists.
        p2pConnectionEventListener.onNodeId(bftNodeId, maybeP2PEndpoint)

        maybeP2PEndpoint
          .fold {
            logger.info(
              s"No P2P endpoint was provided for $bftNodeId, " +
                "so it was not associated with any endpoint in the configured endpoints store"
            )
            FutureUnlessShutdown.unit
          } { p2pEndpoint =>
            logger.info(
              s"Associating P2P endpoint $p2pEndpoint with $bftNodeId in the configured endpoints store"
            )
            p2pEndpointsStore
              .associate(p2pEndpoint, bftNodeId)
              .map { updated =>
                if (updated)
                  logger.info(
                    s"Successfully associated P2P endpoint $p2pEndpoint with $bftNodeId " +
                      "in the configured endpoints store"
                  )
                else
                  logger.info(
                    s"P2P endpoint $p2pEndpoint did not exist in the configured endpoints store, " +
                      s"so it was not associated with $bftNodeId"
                  )
              }
              .futureUnlessShutdown()
          }
          .transform { result =>
            result match {
              case Success(UnlessShutdown.Outcome(_)) =>
                logger.info(
                  s"Successfully associated P2P endpoint $maybeP2PEndpointId " +
                    s"with $bftNodeId and new peer sender $peerSender"
                )
              case Success(UnlessShutdown.AbortedDueToShutdown) =>
                logger.info(
                  s"Association of P2P endpoint $maybeP2PEndpointId with $bftNodeId and new peer sender $peerSender " +
                    "aborted due to shutdown"
                )
              case Failure(exception) =>
                logger.warn(
                  s"Failed to associate P2P endpoint $maybeP2PEndpointId " +
                    s"with $bftNodeId and new peer sender $peerSender",
                  exception,
                )
            }
            result
          }

      case Some(Left(error)) =>
        error match {
          // A self-connection is not an equivocation nor, more generally, a security-relevant event,
          //  but may be due to an endpoint pointing back to this node that is part of the configured
          //  (or stored) P2P endpoints, i.e., a misconfiguration.
          case Error.CannotAssociateP2PEndpointIdsToSelf(p2pEndpointId, thisBftNodeId) =>
            logger.info(
              s"P2P endpoint $p2pEndpointId resolves to this node ($thisBftNodeId), " +
                "so the self-connection is being shut down; " +
                "consider removing this endpoint from the configured P2P endpoints"
            )
            // Validate and stop the connection in the module, serialized with endpoint removal and re-add.
            p2pConnectionEventListener.onSelfConnection(p2pEndpointId, configurationGeneration)
          case Error.P2PEndpointIdAlreadyAssociated(
                p2pEndpointId,
                previousBftNodeId,
                newBftNodeId,
              ) =>
            emitIdentityEquivocation(metrics, p2pEndpointId, newBftNodeId)
            logger.warn(
              s"Detected identity equivocation when trying to associate P2P endpoint $maybeP2PEndpointId " +
                s"with $bftNodeId: it is already associated with $previousBftNodeId. " +
                "Check the peer's identity and endpoint configuration; to accept a different identity, " +
                "remove and re-add the endpoint after correcting the configuration"
            )
        }
        FutureUnlessShutdown.failed(new RuntimeException(error.toString))
    }
  }

  private def openGrpcChannel(
      p2pEndpoint: P2PEndpoint,
      outgoingConnectionAttemptId: OutgoingConnectionAttemptId,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[OpenChannel]] = {
    val p2pEndpointId = p2pEndpoint.id

    logger.info(s"Creating a gRPC channel to $p2pEndpointId")

    for {
      channel <- createNettyClientChannelBuilder(
        clientChannelBuilder,
        p2pEndpoint.endpointConfig,
        channelCustomizer =
          builder => transportInstrumentationO.foreach(_.customize(builder).discard),
      ).toFutureUS(err => new IllegalArgumentException(s"Unable to build channel: $err"))
        .map(_.build())

      channelId = channel.toString

      authenticationContextO = authenticationInitialState.map(auth =>
        new GrpcSequencerClientAuth(
          auth.psId,
          member = auth.sequencerId,
          crypto = auth.authenticationServices.syncCryptoForAuthentication.crypto,
          endpoint = Endpoint(p2pEndpoint.address, p2pEndpoint.port),
          channel = channel,
          supportedProtocolVersions = Seq(auth.psId.protocolVersion),
          tokenManagerConfig = auth.authTokenConfig,
          metricsO = None,
          metricsContext = MetricsContext.Empty,
          clock = auth.clock,
          timeouts = timeouts,
          loggerFactory = loggerFactory,
        )
      )

      authenticationContextId = authenticationContextO.map(objId)

      success = AtomicUtil
        .updateAndGetComputed(stateRef)(
          _.attemptTransitionToConnectingWithChannel(
            p2pEndpointId,
            channel,
            authenticationContextO,
            expectedOutgoingConnectionAttemptIdO = Some(outgoingConnectionAttemptId),
          )
        )
        .logAndExtract(
          logger,
          prefix =
            s"State transition for $p2pEndpointId when attempting to start outgoing connection after creating a channel: ",
        )

      openChannel <-
        if (success) {
          logger.info(
            s"Created gRPC channel $channelId with authentication context $authenticationContextId to $p2pEndpointId"
          )

          // When authentication is enabled, the external address normally also
          //  appears as the P2P endpoint for this peer in other peers' configurations, so
          //  if the connecting peer always sends it (i.e., even when authentication is disabled),
          //  the server peer can use it to deduplicate connections:
          //
          // - If the server already connected to the peer with that endpoint or there is
          //   already an incoming connection from that peer, it will close the duplicate connection.
          // - Else it will associate the incoming connection with the endpoint and reuse it
          //   instead of creating a new outgoing connection to the same peer.
          def stubWithEndpointHeaderClientInterceptor[S <: AbstractStub[S]](
              stub: S,
              endpoint: P2PEndpoint,
          ) =
            stub.withInterceptors(
              new P2PAddEndpointHeaderGrpcClientInterceptor(
                endpoint,
                loggerFactory,
              )
            )

          def maybeAuthenticateStub[S <: AbstractStub[S]](stub: S) =
            serverToClientAuthenticationEndpoint.fold(stub) { endpoint =>
              val augmentedStub = stubWithEndpointHeaderClientInterceptor(stub, endpoint)
              authenticationContextO.fold(augmentedStub)(_.apply(augmentedStub))
            }

          val (potentiallyCheckedChannel, maybeSequencerIdFromAuthenticationPromiseUS) =
            maybeApplyServerAuthenticatingClientInterceptor(channel)

          FutureUnlessShutdown.pure(
            Some(
              OpenChannel(
                channel,
                authenticationContextO,
                maybeSequencerIdFromAuthenticationPromiseUS,
                maybeAuthenticateStub(
                  TraceContextGrpc.addTraceContextToCallOptions(
                    BftOrderingServiceGrpc.stub(potentiallyCheckedChannel)
                  )
                ),
              )
            )
          )
        } else {
          logger.info(
            s"Shutting down gRPC channel $channelId with authentication context $authenticationContextId " +
              s"to connect to $p2pEndpointId due to connection status having moved away from 'Connecting'"
          )
          shutdownGrpcChannelIfNeeded(p2pEndpointId, channel, authenticationContextO).map(_ =>
            Option.empty[OpenChannel]
          )
        }
    } yield openChannel
  }

  // Returns a tuple of the channel, with the server-authenticating gRPC client interceptor applied
  //  if authentication is enabled, and in that case also a promise that is completed with the sequencer ID
  //  by the gRPC client interceptor before the call is activated.
  //  NOTE: we could research again a less convoluted mechanism to retrieve the sequencer ID from the gRPC client
  //  authentication interceptor; unfortunately, the gRPC context seems to be a server-only mechanism.
  private def maybeApplyServerAuthenticatingClientInterceptor(
      channel: Channel
  ): (Channel, Option[PromiseUnlessShutdown[SequencerId]]) =
    authenticationInitialState
      .fold[(Channel, Option[PromiseUnlessShutdown[SequencerId]])](channel -> None) { auth =>
        val memberAuthenticationService = auth.authenticationServices.memberAuthenticationService
        val sequencerIdFromAuthenticationPromiseUS =
          PromiseUnlessShutdown.unsupervised[SequencerId]()
        val interceptor =
          new P2PCheckAuthenticationGrpcClientInterceptor(
            memberAuthenticationService,
            onAuthenticationSuccess = sequencerId =>
              if (!sequencerIdFromAuthenticationPromiseUS.isCompleted)
                sequencerIdFromAuthenticationPromiseUS.outcome_(sequencerId),
            onAuthenticationFailure = throwable =>
              if (!sequencerIdFromAuthenticationPromiseUS.isCompleted)
                sequencerIdFromAuthenticationPromiseUS.failure(throwable),
            loggerFactory,
          )
        ClientInterceptors.intercept(channel, List(interceptor).asJava) -> Some(
          sequencerIdFromAuthenticationPromiseUS
        )
      }

  @SuppressWarnings(Array("com.digitalasset.canton.DirectGrpcServiceInvocation"))
  private def createPeerSender(
      p2pEndpoint: P2PEndpoint,
      channel: ManagedChannel,
      authenticationContextO: Option[GrpcSequencerClientAuth],
      asyncStub: BftOrderingServiceGrpc.BftOrderingServiceStub,
      sequencerIdPromiseUS: PromiseUnlessShutdown[SequencerId],
      connectionSetupId: P2PConnectionSetupId,
      connectRetryDelay: NonNegativeFiniteDuration =
        p2pConnectionManagementConfig.initialConnectionRetryDelay.toInternal,
      attemptNumber: Int = 1,
  )(implicit traceContext: TraceContext): OptionT[
    FutureUnlessShutdown,
    PeerSender,
  ] =
    OptionT(synchronizeWithClosing("p2p-create-peer-sender") {
      val channelId = channel.toString
      val authenticationContextId = authenticationContextO.map(objId)
      val p2pEndpointId = p2pEndpoint.id
      val logPrefix = s"[Connect worker for channel $channelId w/authctx $authenticationContextId]:"

      def retry(
          failedOperationName: String,
          exception: Throwable,
          previousRetryDelay: NonNegativeFiniteDuration,
          attemptNumber: Int,
      ): OptionT[FutureUnlessShutdown, PeerSender] = {

        def logFailure(msg: => String, exc: Throwable): Unit =
          if (
            attemptNumber <= p2pConnectionManagementConfig.maxConnectionAttemptsBeforeWarning.value
          )
            logger.info(s"$logPrefix $msg", exc)
          else
            logger.warn(s"$logPrefix $msg", exc)

        val retryDelayBase =
          p2pConnectionManagementConfig.maxConnectionRetryDelay.toInternal
            .min(
              previousRetryDelay * p2pConnectionManagementConfig.connectionRetryDelayMultiplier
            )
            .toConfig
            .underlying
        val retryDelayBaseLength = retryDelayBase.length
        val jitteredRetryDelay =
          NonNegativeFiniteDuration
            .tryCreate(
              Duration(
                retryDelayBaseLength / 2 + random.nextLong(0, retryDelayBaseLength / 2),
                retryDelayBase.unit,
              ).toJava
            )
        if (!isClosing) {
          logFailure(
            s"failed to $failedOperationName during connection attempt $attemptNumber, " +
              s"retrying in $jitteredRetryDelay",
            exception,
          )
          for {
            _ <-
              // Wait for the retry delay
              OptionT[FutureUnlessShutdown, Unit](
                DelayUtil
                  .delayIfNotClosing("grpc-networking", jitteredRetryDelay.toScala, self)
                  .map(Some(_))
              )
            success =
              AtomicUtil
                .updateAndGetComputed(stateRef)(
                  _.attemptTransitionToRetryConnecting(
                    p2pEndpointId,
                    channel,
                  )
                )
                .logAndExtract(
                  logger,
                  prefix =
                    s"$logPrefix State transition for $p2pEndpointId when attempting to retry outgoing connection:",
                )
            result <-
              if (success) {
                logger.info(
                  s"$logPrefix failed to $failedOperationName during connection attempt $attemptNumber, retrying"
                )
                createPeerSender(
                  p2pEndpoint,
                  channel,
                  authenticationContextO,
                  asyncStub,
                  sequencerIdPromiseUS,
                  connectionSetupId,
                  jitteredRetryDelay,
                  attemptNumber,
                ) // Async-trampolined recursive retry
              } else {
                logger.info(
                  s"$logPrefix failed to $failedOperationName during attempt $attemptNumber, " +
                    "but not retrying and shutting down the gRPC channel",
                  exception,
                )
                OptionT(
                  shutdownGrpcChannelIfNeeded(p2pEndpointId, channel, authenticationContextO).map(
                    _ => Option.empty[PeerSender]
                  )
                )
              }
          } yield result
        } else {
          logger.info(
            s"$logPrefix failed to $failedOperationName during connection attempt $attemptNumber " +
              s"but not retrying due to shutdown",
            exception,
          )
          OptionT(
            shutdownGrpcChannelIfNeeded(p2pEndpointId, channel, authenticationContextO).map(_ =>
              Option.empty[PeerSender]
            )
          )
        }
      }

      // The gRPC streaming API needs to be passed a receiver and returns the sender,
      //  but we need the receiver to have a reference to the sender so that, when the receiver
      //  is shut down, it can correctly look up and clean up the associated connection state
      //  (which is looked up by sender, as it is uniquely associated to the node ID and thus the peer).
      //  So we create the receiver first, then the sender, and finally we provide the sender to
      //  the receiver via a promise that is guaranteed to complete or fail fast, and the
      //  shutdown logic in the receiver awaits on that promise before cleaning up.
      val peerSenderPromiseUS =
        PromiseUnlessShutdown.unsupervised[PeerSender]()
      // On the client side, the on-ready handler must be installed in `ClientResponseObserver.beforeStart`,
      //  before the call starts, because `ClientCallStreamObserver.setOnReadyHandler` does not work reliably
      //  after the call has already been initiated (the initial on-ready notification may have already fired
      //  and been missed). We use an `AtomicReference` to bridge between the handler installed in `beforeStart`
      //  (which fires early) and the actual `PeerSender` handler (which is set later, after the stub call
      //  returns and the `PeerSender` is created).
      val onReadyCallbackRef = new AtomicReference[Runnable](() => ())
      logger.info(
        s"$logPrefix Creating a P2P gRPC stream receiver for new outgoing connection to $p2pEndpointId"
      )
      val peerReceiver =
        new P2PGrpcStreamingReceiver(
          pvv,
          Some(p2pEndpointId),
          p2pNetworkIn,
          sequencerIdPromiseUS,
          isAuthenticationEnabled,
          metrics,
          p2pConnectionManagementConfig.rttProbeInterval.underlying,
          // Route RTT probes through the normal flow-controlled send path (not `immediateOnNext`),
          //  so they are subject to backpressure and never jump ahead of or block real traffic under
          //  load; a probe dropped by a full send queue simply yields no sample for that interval.
          //  The sender is completed into the promise slightly later (see below); by the time RTT
          //  probing starts (after authentication) it is available, so routing through the promise
          //  is safe.
          sendToPeer = msg => peerSenderPromiseUS.futureUS.map(_.onNext(msg)).discard,
          makeConnectionOpener = () => createConnectionOpener(thisNode),
          loggerFactory,
        ) with ClientResponseObserver[BftOrderingMessage, BftOrderingMessage] {
          override def beforeStart(
              requestStream: ClientCallStreamObserver[BftOrderingMessage]
          ): Unit =
            requestStream.setOnReadyHandler(() => onReadyCallbackRef.get().run())

          override def shutdown(): Unit =
            // Cleanup the outgoing connection by looking up the state through the unique peer sender
            //  as soon as it is available
            peerSenderPromiseUS.futureUS
              .transform(
                _.map(shutdownOutgoingConnectionDueToRemoteCompletion(p2pEndpointId, _)),
                identity,
              )
              .discard
        }

      val initialConnectionMaxDelay =
        p2pConnectionManagementConfig.initialConnectionMaxDelay.underlying
      val jitteredConnectDelay =
        Duration(
          random.nextLong(0, initialConnectionMaxDelay.length),
          initialConnectionMaxDelay.unit,
        )
      logger.info(
        s"$logPrefix Trying to create a stream $p2pEndpointId in $jitteredConnectDelay"
      )
      for {
        _ <- OptionT[FutureUnlessShutdown, Unit](
          DelayUtil
            .delayIfNotClosing(
              "grpc-networking",
              jitteredConnectDelay,
              self,
            )
            .map(Some(_))
        ) // Wait for the retry delay
        result <-
          // Try to connect
          Try(asyncStub.receive(peerReceiver)) match {

            case Failure(exception) =>
              // No need to complete the peer sender promise nor fail the receiver, as the receiver wasn't installed
              retry(
                failedOperationName =
                  s"create a stream to $p2pEndpointId over gRPC channel $channel",
                exception,
                connectRetryDelay,
                attemptNumber + 1,
              )

            case Success(sendingStreamObserver) =>
              GrpcStreamingUtils.withCallStreamObserverG(sendingStreamObserver)(
                OptionT.none[
                  FutureUnlessShutdown,
                  PeerSender,
                ]
              ) { (callSendingStreamObserver: CallStreamObserver[BftOrderingMessage]) =>
                val targetBftNodeIdRef = new AtomicReference[Option[BftNodeId]](None)
                val peerSender =
                  new PeerSender(
                    callSendingStreamObserver,
                    isOutgoingConnection = true,
                    p2pConnectionManagementConfig.flowControlEnabled,
                    p2pConnectionManagementConfig.flowControlBuffer,
                    p2pConnectionManagementConfig.flowControlBufferDropNewest,
                    p2pConnectionManagementConfig.flowControlReadyAllowance,
                    installOnReadyHandlerO = Some(handler => onReadyCallbackRef.set(handler)),
                    onBusyDuration = d => emitBusyDuration(targetBftNodeIdRef.get())(d),
                    onGrpcOnNext = d => emitGrpcOnNextLatency(targetBftNodeIdRef.get())(d),
                    onAsyncSendError = (ps, e) => handleSendFailure(Left(p2pEndpointId), ps, e),
                    targetBftNodeIdRef = targetBftNodeIdRef,
                    connectionSetupId = connectionSetupId,
                    maybeP2PEndpointId = Some(p2pEndpointId),
                  )
                // Complete the peer sender promise
                peerSenderPromiseUS.outcome_(peerSender)
                logger.info(
                  s"$logPrefix Stream to $p2pEndpointId created successfully, " +
                    "sending connection opener to preemptively check the connection " +
                    "and provide the sequencer ID (if needed)"
                )

                // Sending the opener regardless of gRPC's `isReady` being `true`, as for some reason it seems
                //   that, when the stream is created, it never is.
                Try(peerSender.immediateOnNext(createConnectionOpener(thisNode))) match {

                  case Failure(exception) =>
                    // Close the connection by failing the sender; no need to close the receiver as it will be
                    //  uninstalled by closing the connection and no state has been updated yet.
                    //
                    //  Failure due to flow control (call stream observer not ready) should not happen here,
                    //  as the connection opener is a small message and the stream was just created, but if it
                    //  does, the connection will be closed and retried.
                    failGrpcStreamObserver(peerSender, exception, logger)
                    retry(
                      failedOperationName =
                        s"send connection opener for $p2pEndpointId over gRPC channel $channel",
                      exception,
                      connectRetryDelay,
                      attemptNumber + 1,
                    )

                  case Success(_) =>
                    logger.info(
                      s"$logPrefix Sending connection opener to $p2pEndpointId succeeded, " +
                        "waiting for authentication"
                    )

                    // Retry also if the sequencer ID couldn't be retrieved, and we're not shutting down
                    val sequencerIdFUS = sequencerIdPromiseUS.futureUS
                    OptionT(
                      sequencerIdFUS.transformWith {

                        case Success(sequencerIdUS) =>
                          sequencerIdUS match {

                            case UnlessShutdown.Outcome(sequencerId) =>
                              logger.info(
                                s"$logPrefix P2P endpoint $p2pEndpointId " +
                                  s"successfully authenticated as ${sequencerId.toProtoPrimitive}"
                              )
                              val channelToShutdownO =
                                AtomicUtil
                                  .updateAndGetComputed(stateRef)(
                                    _.attemptConnectionOrDisconnectionCompletion(
                                      p2pEndpointId,
                                      channel,
                                      authenticationContextO,
                                    )
                                  )
                                  .logAndExtract(
                                    logger,
                                    prefix =
                                      s"$logPrefix State transition for $p2pEndpointId when attempting to complete " +
                                        "outgoing connection (or its disconnection, if requested): ",
                                  )
                              channelToShutdownO.fold {
                                logger.info(
                                  s"$logPrefix Connection to $p2pEndpointId successful, connect worker is ending"
                                )
                                FutureUnlessShutdown.pure(Option(peerSender))
                              } { case (channel, authenticationContextO) =>
                                logger.info(
                                  s"$logPrefix Connection to $p2pEndpointId just established needs to be closed, " +
                                    "closing the sender and shutting down the gRPC channel"
                                )
                                completeGrpcStreamObserver(peerSender, logger)
                                shutdownGrpcChannelIfNeeded(
                                  p2pEndpointId,
                                  channel,
                                  authenticationContextO,
                                ).map(_ => None)
                              }

                            case UnlessShutdown.AbortedDueToShutdown =>
                              logger.info(
                                s"$logPrefix Connection to $p2pEndpointId aborted due to shutdown"
                              )
                              transitionToDisconnected(p2pEndpointId, onlyIfNotConnected = false)
                                .logAndExtract(
                                  logger,
                                  prefix =
                                    s"$logPrefix State transition when shutting down outgoing connection " +
                                      s"for $p2pEndpointId due to shutdown",
                                ) match {
                                case Left(_) =>
                                  // The future is either unit or this very worker, so no need to wait for it,
                                  // just terminate. Always shut down the gRPC channel allocated for this worker
                                  completeGrpcStreamObserver(peerSender, logger)
                                  shutdownGrpcChannelIfNeeded(
                                    p2pEndpointId,
                                    channel,
                                    authenticationContextO,
                                  ).map(_ => None)
                                case Right(channel -> authenticationContextO) =>
                                  logger.debug(
                                    s"$logPrefix Closing the sender and " +
                                      s"shutting down the gRPC channel $channel to $p2pEndpointId"
                                  )
                                  completeGrpcStreamObserver(peerSender, logger)
                                  shutdownGrpcChannelIfNeeded(
                                    p2pEndpointId,
                                    channel,
                                    authenticationContextO,
                                  ).map(_ => None)
                              }
                          }

                        case Failure(exception) =>
                          logger.info(
                            s"$logPrefix P2P endpoint $p2pEndpointId authentication failed, " +
                              s"notifying an error to the sender"
                          )
                          // Close the connection by failing the sender; no need to close the receiver as it will be
                          //  uninstalled by closing the connection and no state has been updated yet.
                          failGrpcStreamObserver(peerSender, exception, logger)
                          retry(
                            s"create a stream to $p2pEndpointId over gRPC channel $channel",
                            exception,
                            connectRetryDelay,
                            attemptNumber + 1,
                          ).value // We are rebuilding the OptionT, so we need to extract the FUS by calling `value`
                      }
                    )
                }
              }
          }
      } yield result
    }.value.tapOnShutdown(sequencerIdPromiseUS.shutdown_()))

  private def createConnectionOpener(
      thisNode: BftNodeId
  )(implicit traceContext: TraceContext): BftOrderingMessage = {
    val networkSendInstant = Instant.now()
    BftOrderingMessage(
      traceContext.asW3CTraceContext.map(_.parent).getOrElse("").toProtoUnvalidated,
      Some(
        BftOrderingMessageBody(
          BftOrderingMessageBody.Message.ConnectionOpened(ConnectionOpened())
        )
      ),
      thisNode,
      Some(Timestamp(networkSendInstant.getEpochSecond, networkSendInstant.getNano)),
    )
  }

  private def shutdownGrpcChannelIfNeeded(
      p2pEndpointId: P2PEndpoint.Id,
      channel: ManagedChannel,
      authenticationContextO: Option[GrpcSequencerClientAuth],
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    val channelId = channel.toString
    transportMetricsPublisherO.foreach(_.unregisterChannel(channel))
    if (!channel.isShutdown) {
      val authenticationContextId = authenticationContextO.map(objId)
      def closeAuthenticationContextAndShutDownChannel(): ManagedChannel = {
        authenticationContextO.foreach { ac =>
          logger.info(
            s"Closing the authentication context $authenticationContextId for gRPC channel $channelId to $p2pEndpointId"
          )
          ac.close()
        }
        logger.info(s"Shutting down gRPC channel $channelId to $p2pEndpointId")
        channel.shutdownNow()
      }
      FutureUnlessShutdown.outcomeF(Future {
        // We ensure channels are terminated before returning in order to avoid orphans, but this requires blocking,
        //  so we use the execution context for long-running operations that will create threads as needed.
        val shutDownChannel = closeAuthenticationContextAndShutDownChannel()
        val terminated =
          blocking {
            shutDownChannel
              .awaitTermination(
                timeouts.closing.duration.toMillis,
                java.util.concurrent.TimeUnit.MILLISECONDS,
              )
          }
        if (!terminated) {
          logger.warn(
            s"Failed to terminate in ${timeouts.closing.duration} the gRPC channel $channelId to $p2pEndpointId"
          )
        } else {
          logger.info(
            s"Successfully terminated gRPC channel $channelId to $p2pEndpointId"
          )
        }
      }(longRunningExecutionContext).recover {
        // The long-running executor is shut down when the BFT orderer closes. A channel created
        //  concurrently, e.g. by a connection attempt during shutdown, must still be shut down,
        //  or gRPC reports it as orphaned; we don't wait for its termination in this case.
        case _: RejectedExecutionException =>
          logger.info(
            s"Executor shut down, shutting down gRPC channel $channelId to $p2pEndpointId directly"
          )
          closeAuthenticationContextAndShutDownChannel().discard
      }(directExecutionContext))
    } else {
      logger.info(
        s"No need to shut down gRPC channel $channelId with authentication context $authenticationContextO " +
          s"to $p2pEndpointId (already shut down)"
      )
      FutureUnlessShutdown.unit
    }
  }

  def getEndpointConfigurationGeneration(p2pEndpointId: P2PEndpoint.Id): Option[UUID] =
    p2pConnectionEventListener.getEndpointConfigurationGeneration(p2pEndpointId)

  // Called by the BFT ordering service when receiving a new gRPC streaming connection
  def createServerSidePeerReceiver(
      inputModule: ModuleRef[BftOrderingMessage],
      sendingStreamObserver: StreamObserver[BftOrderingMessage],
  )(implicit
      metricsContext: MetricsContext,
      traceContext: TraceContext,
  ): Option[UnlessShutdown[StreamObserver[BftOrderingMessage]]] = {
    val connectionSetupId = P2PConnectionSetupId()
    val maybeCommunicatedEndpoint =
      P2PAddAuthTokenHeaderGrpcServerInterceptor.peerEndpointContextKey.get()
    // Authenticated calls carry the snapshot taken before reverse authentication. Without that
    //  interceptor, capture at receiver creation instead.
    val configurationGeneration =
      P2PAddAuthTokenHeaderGrpcServerInterceptor.endpointGenerationContextKey
        .get()
        .getOrElse(
          maybeCommunicatedEndpoint.flatMap(endpoint =>
            getEndpointConfigurationGeneration(endpoint.id)
          )
        )
    // Captured by the transport metrics server interceptor (if installed); used to correlate the
    //  authenticated peer with its server socket for transport metrics.
    val maybeRemoteAddress =
      Option(P2PTransportMetricsServerInterceptor.remoteAddressContextKey.get()).flatten

    // Notify the new connection for observability purposes
    p2pConnectionEventListener.onConnect(connectionSetupId, maybeCommunicatedEndpoint.map(_.id))

    GrpcStreamingUtils.withCallStreamObserverG(sendingStreamObserver)(
      Option.empty[UnlessShutdown[StreamObserver[BftOrderingMessage]]]
    ) { (callSendingStreamObserver: CallStreamObserver[BftOrderingMessage]) =>
      val targetBftNodeIdRef = new AtomicReference[Option[BftNodeId]](None)
      val peerSender =
        new PeerSender(
          callSendingStreamObserver,
          isOutgoingConnection = false,
          p2pConnectionManagementConfig.flowControlEnabled,
          p2pConnectionManagementConfig.flowControlBuffer,
          p2pConnectionManagementConfig.flowControlBufferDropNewest,
          p2pConnectionManagementConfig.flowControlReadyAllowance,
          installOnReadyHandlerO = None,
          onBusyDuration = d => emitBusyDuration(targetBftNodeIdRef.get())(d),
          onGrpcOnNext = d => emitGrpcOnNextLatency(targetBftNodeIdRef.get())(d),
          onAsyncSendError = { (ps, e) =>
            targetBftNodeIdRef.get().foreach { bftNodeId =>
              handleSendFailure(Right(bftNodeId), ps, e)
            }
          },
          targetBftNodeIdRef = targetBftNodeIdRef,
          connectionSetupId = connectionSetupId,
          maybeP2PEndpointId = maybeCommunicatedEndpoint.map(_.id),
        )
      val peerSenderId = peerSender.toString
      if (!isClosing) {
        logger.info("Creating a peer receiver for an incoming connection")
        // Sending the opener regardless of gRPC's `isReady` being `true`, as for some reason it seems
        //   that, when the stream is created, it never is.
        Try(peerSender.immediateOnNext(createConnectionOpener(thisNode))) match {

          case Failure(exception) =>
            logger.info(
              s"Failed to send the connection opener message to peer sender $peerSenderId",
              exception,
            )
            // Reject setup and terminate the response once. Rethrowing after onError would let
            //  the enclosing authentication interceptor try to close the same server call again.
            failGrpcStreamObserver(peerSender, exception, logger)
            notifyIncomingSetupDisconnection(connectionSetupId, maybeCommunicatedEndpoint.map(_.id))
            None

          case Success(()) =>
            val sequencerIdPromiseUS = PromiseUnlessShutdown.unsupervised[SequencerId]()
            if (isAuthenticationEnabled)
              extractSequencerIdFromGrpcContextInto(sequencerIdPromiseUS)
            val peerReceiver =
              new P2PGrpcStreamingReceiver(
                pvv,
                maybeP2PEndpointId = None,
                inputModule,
                sequencerIdPromiseUS,
                isAuthenticationEnabled,
                metrics,
                p2pConnectionManagementConfig.rttProbeInterval.underlying,
                // Incoming connections are RTT reflectors, not probers, but the sender is still needed
                //  to echo received probes back. Route reflections through the normal flow-controlled
                //  send path (not `immediateOnNext`), so echoing on the gRPC inbound thread is subject
                //  to backpressure and never jumps ahead of or blocks real traffic under load.
                sendToPeer = msg => peerSender.onNext(msg),
                makeConnectionOpener = () => createConnectionOpener(thisNode),
                loggerFactory,
              ) {
                override def shutdown(): Unit =
                  shutdownIncomingConnectionDueToRemoteCompletion(peerSender)
              }
            val peerReceiverId = objId(peerReceiver)
            logger.info(
              s"Successfully created a peer receiver $peerReceiverId for an incoming connection"
            )
            logger.info(
              s"P2P endpoint communicated via the server context: $maybeCommunicatedEndpoint; " +
                "adding the connection to the state asynchronously as soon as a sequencer ID is available"
            )

            // Pre-PV38 callbacks cannot verify the advertised endpoint's owner, so the interceptor
            //  does not pass that endpoint to routing. A configured outgoing endpoint may then
            //  need a separate connection attempt before node-ID-based deduplication can occur.
            sequencerIdPromiseUS.futureUS
              .flatMap { sequencerId =>
                // Registration for server-side transport metrics happens inside connectivity setup,
                //  tied to the winning sender (see `completeConnectivitySetupAfterSuccessfulAuthentication`),
                //  so a losing duplicate cannot overwrite the active peer's entry.
                completeConnectivitySetupAfterSuccessfulAuthentication(
                  sequencerId,
                  peerSender,
                  maybeCommunicatedEndpoint,
                  maybeServerRemoteAddress = maybeRemoteAddress,
                  configurationGeneration = configurationGeneration,
                )
              }
              .transform(
                identity,
                { exception =>
                  logger.info(
                    s"Failed authenticating incoming connection with sender $peerSender, closing the sender",
                    exception,
                  )
                  // Close the connection by failing the sender; no need to close the receiver as it will be
                  //  uninstalled by closing the connection and no state has been updated yet.
                  failGrpcStreamObserver(peerSender, exception, logger)
                  // If this sender had already won and been registered for transport metrics before
                  //  connectivity setup failed, make sure its entry does not linger; the removal is
                  //  tied to this sender, so it is a no-op if it never won (and thus never registered).
                  unregisterServerPeerTransportMetrics(peerSender)
                  notifyIncomingSetupDisconnection(
                    peerSender.connectionSetupId,
                    peerSender.maybeP2PEndpointId,
                  )
                  exception
                },
              )
              .discard
            Some(UnlessShutdown.Outcome(peerReceiver))
        }
      } else {
        val msg =
          s"Not creating a P2P gRPC stream receiver for incoming connection with sender $peerSender " +
            "due to shutdown"
        logger.info(msg)
        notifyIncomingSetupDisconnection(connectionSetupId, maybeCommunicatedEndpoint.map(_.id))
        Some(UnlessShutdown.AbortedDueToShutdown)
      }
    }
  }

  private[grpc] def handleSendFailure(
      p2pAddressId: P2PAddress.Id,
      peerSender: PeerSender,
      exception: Exception,
  )(implicit traceContext: TraceContext): Unit = {
    // Failing the stream in case of an actual onNext exception
    //  is required by the gRPC streaming API
    failGrpcStreamObserver(peerSender, exception, logger)
    if (peerSender.isOutgoingConnection) {
      // The address may identify the node rather than the endpoint that created this sender.
      //  The sender was already failed above, so cleanup must not also complete it.
      cleanupOutgoingConnection(peerSender, p2pAddressId.left.toOption, completeSender = false)
    } else {
      // Remove the incoming sender and its ref atomically. Removing just the sender would prevent
      //  concurrent remote-completion cleanup from finding and closing the ref.
      cleanupIncomingConnection(peerSender)
    }
  }

  private def cleanupIncomingConnection(
      peerSender: PeerSender
  )(implicit traceContext: TraceContext): Unit = {
    unregisterServerPeerTransportMetrics(peerSender)
    // Capture outgoing connection attempt ownership before removing the sender/ref:
    //  closing the ref can already start a replacement, which must not be cancelled by this cleanup.
    val outgoingConnections = stateRef.get().p2pOutgoingConnectionsStatus
    val affectedP2PEndpointIds =
      p2pGrpcConnectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(peerSender)
    // An unregistered duplicate has no endpoints in connection state, but its advertised endpoint
    //  still needs a disconnect notification to balance its setup's onConnect.
    val endpointsToNotify = (
      affectedP2PEndpointIds ++ peerSender.maybeP2PEndpointId.toList
    ).distinct
    val stoppedOutgoingSetups =
      stopOutgoingConnectionAttemptsAfterRefCleanup(
        affectedP2PEndpointIds,
        outgoingConnections,
      )
    notifyEndpointDisconnections(Some(peerSender), endpointsToNotify, stoppedOutgoingSetups)
  }

  private def notifyEndpointDisconnections(
      peerSenderO: Option[PeerSender],
      affectedP2PEndpointIds: Seq[P2PEndpoint.Id],
      outgoingSetups: Seq[(P2PEndpoint.Id, P2PConnectionSetupId)],
  )(implicit traceContext: TraceContext): Unit = {
    // A sender without any endpoint still affects the authenticated peer count.
    if (affectedP2PEndpointIds.isEmpty)
      peerSenderO.foreach(sender =>
        p2pConnectionEventListener.onNodeDisconnect(sender.connectionSetupId)
      )
    affectedP2PEndpointIds.foreach { endpointId =>
      val senderSetupIdO = peerSenderO.map(_.connectionSetupId)
      val outgoingSetupIds =
        outgoingSetups.collect { case (`endpointId`, setupId) => setupId }
      val setupIds = (senderSetupIdO.toList ++ outgoingSetupIds).distinct
      // Even without a matching setup ID, this event triggers reconnecting configured endpoints.
      setupIds match {
        case Seq() => notifyEndpointDisconnection(P2PConnectionSetupId(), endpointId)
        case ids => ids.foreach(notifyEndpointDisconnection(_, endpointId))
      }
    }
  }

  // Stop outgoing connection attempts observed before ref cleanup, then check for outgoing
  //  connection attempts registered during cleanup whose owning refs have since been removed.
  //  Both steps preserve genuine replacements and return setup IDs to notify as disconnected.
  private def stopOutgoingConnectionAttemptsAfterRefCleanup(
      affectedP2PEndpointIds: Seq[P2PEndpoint.Id],
      outgoingConnectionSnapshot: UnlessShutdown[Map[P2PEndpoint.Id, P2POutgoingConnectionStatus]],
  )(implicit traceContext: TraceContext): Seq[(P2PEndpoint.Id, P2PConnectionSetupId)] = {
    val stoppedFromSnapshot = stopOutgoingConnectionAttemptsMatchingSnapshot(
      affectedP2PEndpointIds,
      outgoingConnectionSnapshot,
    )
    val stoppedWithoutOwningRefs =
      stopOutgoingConnectionAttemptsWithoutOwningRefs(affectedP2PEndpointIds)
    (stoppedFromSnapshot ++ stoppedWithoutOwningRefs).distinct
  }

  // Stop outgoing connection attempts for the affected endpoints only if their IDs still match
  //  the supplied snapshot. The ID check preserves replacements installed after the snapshot.
  //  Teardown must stop these outgoing connection attempts before notifying disconnection:
  //  PostStop no longer owns the removed ref, and admin removal may already see isDefined=false.
  private def stopOutgoingConnectionAttemptsMatchingSnapshot(
      affectedP2PEndpointIds: Seq[P2PEndpoint.Id],
      outgoingConnectionSnapshot: UnlessShutdown[Map[P2PEndpoint.Id, P2POutgoingConnectionStatus]],
  )(implicit
      traceContext: TraceContext
  ): Seq[(P2PEndpoint.Id, P2PConnectionSetupId)] =
    affectedP2PEndpointIds.flatMap { endpointId =>
      outgoingConnectionSnapshot.toOption.flatMap(_.get(endpointId)).map { outgoingConnection =>
        FutureUnlessShutdownUtil.doNotAwaitUnlessShutdown(
          shutdownOutgoingConnectionIfNeeded(
            endpointId,
            onlyIfNotFullyConnected = false,
            expectedOutgoingConnectionAttemptIdO = Some(outgoingConnection.attemptId),
          ),
          "shutdownOutgoingConnectionIfNeeded",
        )
        endpointId -> outgoingConnection.attemptId.connectionSetupId
      }
    }

  // Re-read outgoing connection attempts to catch registration after teardown's initial snapshot.
  //  Stop only those whose network ref no longer owns the endpoint, preserving genuine replacements.
  //  Registration also calls this after its post-CAS ownership check fails, covering registrations
  //  that happen after teardown's final scan. Matching snapshot IDs keeps stopping safe if another
  //  outgoing connection attempt replaces one between the ownership check and the shutdown CAS.
  private def stopOutgoingConnectionAttemptsWithoutOwningRefs(
      affectedP2PEndpointIds: Seq[P2PEndpoint.Id]
  )(implicit traceContext: TraceContext): Seq[(P2PEndpoint.Id, P2PConnectionSetupId)] = {
    val outgoingConnections = stateRef.get().p2pOutgoingConnectionsStatus
    val orphanedEndpointIds = affectedP2PEndpointIds.filter { endpointId =>
      outgoingConnections.toOption.flatMap(_.get(endpointId)).exists { outgoingConnection =>
        outgoingConnection.attemptId.owningNetworkRefO.exists { owningNetworkRef =>
          !p2pGrpcConnectionState.ownsNetworkRef(Left(endpointId), owningNetworkRef)
        }
      }
    }
    stopOutgoingConnectionAttemptsMatchingSnapshot(
      orphanedEndpointIds,
      outgoingConnections,
    )
  }

  private def emitBusyDuration(
      targetBftNodeIdO: Option[BftNodeId]
  )(busyDuration: java.time.Duration): Unit = {
    val mc = targetBftNodeIdO.fold(metricsContext)(target =>
      metricsContext.withExtraLabels(metrics.p2p.send.labels.TargetSequencer -> target)
    )
    BftOrderingMetrics.updateTimer(
      metrics.p2p.send.grpcFlowControlNotReadyLatency,
      busyDuration,
    )(mc)
  }

  private def emitGrpcOnNextLatency(
      targetBftNodeIdO: Option[BftNodeId]
  )(duration: java.time.Duration): Unit = {
    val mc = targetBftNodeIdO.fold(metricsContext)(target =>
      metricsContext.withExtraLabels(metrics.p2p.send.labels.TargetSequencer -> target)
    )
    BftOrderingMetrics.updateTimer(
      metrics.p2p.send.grpcOnNextLatency,
      duration,
    )(mc)
  }

  private def shutdownOutgoingConnectionIfNeeded(
      p2pEndpointId: P2PEndpoint.Id,
      onlyIfNotFullyConnected: Boolean,
      expectedOutgoingConnectionAttemptIdO: Option[OutgoingConnectionAttemptId] = None,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] =
    transitionToDisconnected(
      p2pEndpointId,
      onlyIfNotFullyConnected,
      expectedOutgoingConnectionAttemptIdO,
    )
      .logAndExtract(
        logger,
        prefix =
          s"State transition when potentially shutting down outgoing connection for $p2pEndpointId " +
            s"(onlyIfNotFullyConnected: $onlyIfNotFullyConnected): ",
      ) match {
      case Left(fus) => fus
      case Right(channel -> authenticationContextO) =>
        val channelId = channel.toString
        val authenticationContextId = authenticationContextO.map(objId)
        logger.debug(
          s"Shutting down the gRPC channel $channelId " +
            s"with authentication context $authenticationContextId to $p2pEndpointId"
        )
        shutdownGrpcChannelIfNeeded(p2pEndpointId, channel, authenticationContextO)
    }

  private def extractSequencerIdFromGrpcContextInto(
      sequencerIdPromiseUS: PromiseUnlessShutdown[SequencerId]
  )(implicit traceContext: TraceContext): Unit =
    IdentityContextHelper.storedMemberContextKey
      .get()
      .fold(
        abort(logger, "Authentication is enabled but the context does not contain a member ID!")
      ) {
        case sequencerId: SequencerId =>
          logger.info(
            s"Found sequencer ID ${sequencerId.toProtoPrimitive} in the context of the incoming connection"
          )
          sequencerIdPromiseUS.outcome_(sequencerId)
        case _ =>
          // If the context is not set, it means that authentication is not enabled or there is a bug,
          //  as the connection should have already been killed in that case.
          abort(logger, "Authentication is enabled but the peer is not a sequencer!")
      }

  private def transitionToDisconnected(
      p2pEndpointId: P2PEndpoint.Id,
      onlyIfNotConnected: Boolean,
      expectedOutgoingConnectionAttemptIdO: Option[OutgoingConnectionAttemptId] = None,
  ): ResultWithLogs[
    Either[FutureUnlessShutdown[Unit], (ManagedChannel, Option[GrpcSequencerClientAuth])]
  ] =
    AtomicUtil.updateAndGetComputed(stateRef)(
      _.transitionToDisconnected(
        p2pEndpointId,
        onlyIfNotConnected,
        expectedOutgoingConnectionAttemptIdO,
      )
    )
}

private[bftordering] object P2PGrpcConnectionManager {

  /** A thread-safe wrapper around the gRPC stream observer used to send messages to another peer.
    *
    * @param installOnReadyHandlerO
    *   A function that installs the on-ready handler on the stream observer. On the server side
    *   this defaults to calling `grpcStreamObserver.setOnReadyHandler`, which works because
    *   `ServerCallStreamObserver.setOnReadyHandler` can be called at any time. On the client side,
    *   however, the handler must be installed before the call starts (via
    *   `ClientResponseObserver.beforeStart`), so a custom installer captured during `beforeStart`
    *   must be provided.
    * @param connectionSetupId
    *   Identifies the setup notification associated with this sender, so teardown can balance it
    *   without removing another connection's notification.
    * @param maybeP2PEndpointId
    *   The endpoint advertised by an incoming peer or used by an outgoing attempt, retained so
    *   teardown can balance its onConnect notification even if the sender is no longer registered.
    */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  // Non-final for mocking in tests
  class PeerSender(
      val grpcStreamObserver: CallStreamObserver[BftOrderingMessage],
      val isOutgoingConnection: Boolean,
      flowControlEnabled: Boolean,
      maxSendQueueSize: PositiveInt,
      dropNewest: Boolean,
      readyAllowance: PositiveInt,
      installOnReadyHandlerO: Option[Runnable => Unit],
      onBusyDuration: java.time.Duration => Unit,
      onGrpcOnNext: java.time.Duration => Unit,
      onAsyncSendError: (PeerSender, Exception) => Unit,
      private[P2PGrpcConnectionManager] val targetBftNodeIdRef: AtomicReference[Option[BftNodeId]],
      val connectionSetupId: P2PConnectionSetupId = P2PConnectionSetupId(),
      val maybeP2PEndpointId: Option[P2PEndpoint.Id] = None,
  ) extends StreamObserver[BftOrderingMessage] {

    private val mutex = new Mutex

    private var notReadySinceO: Option[Instant] = None
    private var signalledReadyAgain: Boolean = true
    private val sendQueueO: Option[BoundedQueue[BftOrderingMessage]] =
      Option.when(flowControlEnabled)(
        new BoundedQueue(
          maxSendQueueSize.unwrap,
          if (dropNewest) DropStrategy.DropNewest else DropStrategy.DropOldest,
        )
      )
    private var leftReadyAllowance: Int = readyAllowance.unwrap

    private def timedOnNext(value: BftOrderingMessage): Unit = {
      val start = Instant.now()
      grpcStreamObserver.onNext(value)
      onGrpcOnNext(java.time.Duration.between(start, Instant.now()))
    }

    installOnReadyHandlerO.getOrElse(grpcStreamObserver.setOnReadyHandler _) { () =>
      mutex.exclusive { signalledReadyAgain = true }
      try {
        sendWhileReady()
      } catch {
        case e: Exception => onAsyncSendError(this, e)
      }
    }

    def immediateOnNext(value: BftOrderingMessage): Unit =
      mutex.exclusive(timedOnNext(value))

    override def onNext(value: BftOrderingMessage): Unit =
      if (!ifReadyOnNext(value))
        // A Send was discarded due to a full queue
        throw new PeerSender.FlowControlException

    override def onError(throwable: Throwable): Unit =
      mutex.exclusive(grpcStreamObserver.onError(throwable))

    override def onCompleted(): Unit =
      mutex.exclusive(grpcStreamObserver.onCompleted())

    // Returns false if a message was discarded due to a full queue, true otherwise
    private def ifReadyOnNext(msg: BftOrderingMessage): Boolean =
      sendQueueO.fold {
        immediateOnNext(msg)
        true
      } { sendQueue =>
        val queueHasRoom = mutex.exclusive {
          val hasRoom = sendQueue.sizeIs < maxSendQueueSize.unwrap
          sendQueue.enqueue(msg).discard
          hasRoom
        }
        sendWhileReady()
        queueHasRoom
      }

    @SuppressWarnings(Array("org.wartremover.warts.While"))
    private def sendWhileReady(): Unit = {
      // This sending loop must only be enabled when flow control is enabled,
      //  else it spins and breaks p2p connectivity
      @volatile var continueQueuePull = sendQueueO.isDefined
      while (continueQueuePull) {
        mutex.exclusive {
          sendQueueO.foreach { sendQueue =>
            if (sendQueue.isEmpty) {
              continueQueuePull = false
            } else {
              (notReadySinceO, signalledReadyAgain) match {
                case (None, true) =>
                  // Initial state: send the message, but check if we can next time.
                  timedOnNext(sendQueue.dequeue())
                  signalledReadyAgain = false // Potentially check next time
                case (None, false) =>
                  if (leftReadyAllowance > 0) {
                    // Just send without checking and decrement the allowance
                    timedOnNext(sendQueue.dequeue())
                    leftReadyAllowance -= 1
                  } else {
                    if (grpcStreamObserver.isReady) {
                      timedOnNext(sendQueue.dequeue())
                      // Ready again, restore allowance
                      leftReadyAllowance = readyAllowance.unwrap
                    } else {
                      notReadySinceO = Some(Instant.now())
                      continueQueuePull = false
                    }
                  }
                case (Some(notReadySince), true) =>
                  // The callback signalled that the stream is ready again, so send the message, restore the allowance,
                  //  emit the busy duration, and potentially check again next time.
                  timedOnNext(sendQueue.dequeue())
                  leftReadyAllowance = readyAllowance.unwrap
                  val busyDuration = java.time.Duration.between(notReadySince, Instant.now())
                  onBusyDuration(busyDuration)
                  notReadySinceO = None
                  signalledReadyAgain = false // Potentially check next time
                case (Some(_), false) =>
                  // Waiting for the callback to signal that the stream is ready again;
                  //  nothing to be done nor recorded.
                  continueQueuePull = false
              }
            }
          }
        }
      }
    }

    override def toString: String = s"PeerSender(${objId(grpcStreamObserver)})"
  }

  object PeerSender {

    class FlowControlException
        extends RuntimeException(
          "Flow control: the receiving side of the gRPC stream is not ready to receive (may be overloaded)"
        )
        with scala.util.control.NoStackTrace
  }

  private[grpc] final case class State(
      p2pOutgoingConnectionsStatus: UnlessShutdown[
        Map[P2PEndpoint.Id, P2POutgoingConnectionStatus]
      ] = UnlessShutdown.Outcome(Map.empty)
  ) {

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def attemptTransitionToConnecting(
        p2pEndpointId: P2PEndpoint.Id,
        outgoingConnectionAttemptId: OutgoingConnectionAttemptId = OutgoingConnectionAttemptId(),
    ): (State, ResultWithLogs[Boolean]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {
            case None =>
              // No connection [attempt], create gRPC channel and connect
              val newState = P2POutgoingConnectionStatus.Connecting(outgoingConnectionAttemptId)
              State(
                UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
              ) -> ResultWithLogs(
                true, // Start connection
                Level.INFO -> (() => s"Disconnected (not in state) -> $newState"),
              )

            case Some(status)
                if !status.attemptId.owningNetworkRefO.iterator
                  .corresponds(outgoingConnectionAttemptId.owningNetworkRefO)(_ eq _) =>
              this -> ResultWithLogs(
                false,
                Level.DEBUG -> (() =>
                  "Outgoing connection belongs to another network ref (unchanged)"
                ),
              )

            case Some(status) =>
              status match {

                case oldState @ P2POutgoingConnectionStatus.DisconnectingFromChannel(
                      ch,
                      acO,
                      cw,
                      _,
                    ) =>
                  // Connect worker still active on a gRPC channel and asked to disconnect, cancel disconnect request
                  val newState =
                    P2POutgoingConnectionStatus.ConnectingOnChannel(
                      ch,
                      acO,
                      Some(cw),
                      oldState.attemptId,
                    )
                  State(
                    UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
                  ) -> ResultWithLogs(false, Level.INFO -> (() => s"$oldState -> $newState"))

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  // Already connecting
                  this -> ResultWithLogs(false, Level.DEBUG -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.ConnectingOnChannel =>
                  // Already connecting
                  this -> ResultWithLogs(false, Level.DEBUG -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.ConnectedOnChannel =>
                  // Already connected
                  this -> ResultWithLogs(false, Level.DEBUG -> (() => s"$oldState (unchanged)"))
              }
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            false,
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }

    def attemptTransitionToConnectingWithChannel(
        p2pEndpointId: P2PEndpoint.Id,
        channel: ManagedChannel,
        authenticationContextO: Option[GrpcSequencerClientAuth],
        expectedOutgoingConnectionAttemptIdO: Option[OutgoingConnectionAttemptId] = None,
    ): (State, ResultWithLogs[Boolean]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status)
                if expectedOutgoingConnectionAttemptIdO.exists(_ =!= status.attemptId) =>
              this -> ResultWithLogs(
                false,
                Level.DEBUG -> (() => "Outgoing connection attempt replaced (unchanged)"),
              )

            case Some(status) =>
              status match {

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  val newState =
                    P2POutgoingConnectionStatus.ConnectingOnChannel(
                      channel,
                      authenticationContextO,
                      connectWorkerO = None,
                      attemptId = oldState.attemptId,
                    )
                  State(
                    UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
                  ) -> ResultWithLogs(true, Level.INFO -> (() => s"$oldState -> $newState)"))

                case oldState: P2POutgoingConnectionStatus.ConnectingOnChannel =>
                  this -> ResultWithLogs(false, Level.INFO -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.ConnectedOnChannel =>
                  this -> ResultWithLogs(false, Level.WARN -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.DisconnectingFromChannel =>
                  this -> ResultWithLogs(false, Level.WARN -> (() => s"$oldState (unchanged)"))
              }

            case None =>
              // gRPC channel shut down before recording the new channel
              this -> ResultWithLogs(
                false,
                Level.DEBUG -> (() => "Disconnected (not in state, unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            false,
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def attemptTransitionToConnectingWithChannelAndWorker(
        p2pEndpointId: P2PEndpoint.Id,
        channel: ManagedChannel,
        connectWorker: FutureUnlessShutdown[Unit],
    ): (State, ResultWithLogs[Unit]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status) =>
              status match {

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(ch, acO, cwO, _) =>
                  if ((ch eq channel) && cwO.isEmpty) {
                    // Record the connect worker {
                    val newState =
                      P2POutgoingConnectionStatus.ConnectingOnChannel(
                        channel,
                        acO,
                        Some(connectWorker),
                        oldState.attemptId,
                      )
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
                    ) -> ResultWithLogs((), Level.INFO -> (() => s"$oldState -> $newState"))
                  } else {
                    // A just-created channel could have been disconnected immediately due to connectivity issues,
                    //  and a new connection attempt with a new worker could already be running when we
                    //  try to progress the old one.
                    this -> ResultWithLogs((), Level.DEBUG -> (() => s"$oldState (unchanged)"))
                  }

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  this -> ResultWithLogs((), Level.INFO -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.DisconnectingFromChannel =>
                  this -> ResultWithLogs((), Level.WARN -> (() => s"$oldState (unchanged)"))

                case oldState: P2POutgoingConnectionStatus.ConnectedOnChannel =>
                  this -> ResultWithLogs((), Level.WARN -> (() => s"$oldState (unchanged)"))
              }

            case None =>
              // Disconnection requested, the connect worker will see that and clean up
              this -> ResultWithLogs(
                (),
                Level.DEBUG -> (() => "Disconnected (not in state) (unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            (),
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def attemptTransitionToRetryConnecting(
        p2pEndpointId: P2PEndpoint.Id,
        channel: ManagedChannel,
    ): (State, ResultWithLogs[Boolean]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status) =>
              status match {

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(ch, _, _, _) =>
                  val msg = s"$oldState (unchanged)"
                  if (ch eq channel)
                    // This connect worker is still valid
                    this -> ResultWithLogs(true, Level.DEBUG -> (() => msg))
                  else
                    this -> ResultWithLogs(false, Level.WARN -> (() => msg))

                case oldState @ P2POutgoingConnectionStatus.DisconnectingFromChannel(ch, _, _, _) =>
                  if (ch eq channel)
                    // Requested to disconnect
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId))
                    ) -> ResultWithLogs(
                      false,
                      Level.INFO -> (() => s"$oldState -> Disconnected (not in state)"),
                    )
                  else
                    this -> ResultWithLogs(false, Level.WARN -> (() => s"$oldState (unchanged)"))

                case oldState @ P2POutgoingConnectionStatus.ConnectedOnChannel(ch, _, _) =>
                  this -> ResultWithLogs(
                    false,
                    Level.WARN -> (() =>
                      s"$oldState ${if (ch eq channel)
                          "(this worker's channel, unchanged)"
                        else
                          "(another worker's channel, unchanged)"}"
                    ),
                  )

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  this -> ResultWithLogs(false, Level.WARN -> (() => s"$oldState (unchanged)"))
              }

            case None =>
              this -> ResultWithLogs(
                false,
                Level.WARN -> (() => "Disconnected (not in state, unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            false,
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def attemptConnectionOrDisconnectionCompletion(
        p2pEndpointId: P2PEndpoint.Id,
        channel: ManagedChannel,
        authenticationContextO: Option[GrpcSequencerClientAuth],
    ): (State, ResultWithLogs[Option[(ManagedChannel, Option[GrpcSequencerClientAuth])]]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status) =>
              status match {

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(ch, acO, _, _) =>
                  if (ch eq channel) {
                    // Mark connection as complete
                    val newState =
                      P2POutgoingConnectionStatus.ConnectedOnChannel(
                        channel,
                        acO,
                        oldState.attemptId,
                      )
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
                    ) -> ResultWithLogs(None, Level.INFO -> (() => s"$oldState -> $newState"))
                  } else {
                    this -> ResultWithLogs(
                      Some(channel -> acO),
                      Level.WARN -> (() => s"$oldState (unchanged)"),
                    )
                  }

                case oldState @ P2POutgoingConnectionStatus.DisconnectingFromChannel(
                      ch,
                      acO,
                      cw,
                      _,
                    ) =>
                  if (ch eq channel)
                    // Complete disconnection request
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId))
                    ) -> ResultWithLogs(
                      Some(channel -> acO),
                      Level.INFO -> (() => s"$oldState -> Disconnected (not in state)"),
                    )
                  else
                    this -> ResultWithLogs(
                      Some(channel -> acO),
                      Level.WARN -> (() => s"$oldState (unchanged)"),
                    )

                case oldState @ P2POutgoingConnectionStatus.ConnectedOnChannel(ch, acO, _) =>
                  this -> ResultWithLogs(
                    None,
                    Level.WARN -> (() =>
                      s"$oldState ${if (ch eq channel)
                          "(this worker's channel, unchanged)"
                        else
                          s"(another worker's channel, unchanged)"}"
                    ),
                  )

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  this -> ResultWithLogs(
                    Some(channel -> authenticationContextO),
                    Level.WARN -> (() => s"$oldState (unchanged)"),
                  )
              }

            case None =>
              // gRPC channel shut down before the running worker was recorded as assigned to it
              this -> ResultWithLogs(
                Some(channel -> authenticationContextO),
                Level.DEBUG -> (() => "Disconnected (not in state, unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            Some(channel -> authenticationContextO),
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def attemptTransitionToDisconnectedAfterConnectWorkerFailed(
        p2pEndpointId: P2PEndpoint.Id,
        channel: ManagedChannel,
    ): (State, ResultWithLogs[Boolean]) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status) =>
              // Shut down the channel whenever it's associated to this connect worker that failed
              //  and transition to Disconnected

              status match {

                case oldState @ P2POutgoingConnectionStatus.ConnectedOnChannel(ch, _, _) =>
                  if (ch eq channel)
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId))
                    ) -> ResultWithLogs(
                      true,
                      Level.INFO -> (() =>
                        s"$oldState (this worker's channel) -> Disconnected (not in state)"
                      ),
                    )
                  else
                    this -> ResultWithLogs(
                      false,
                      Level.DEBUG -> (() => s"$oldState (another worker's channel, unchanged)"),
                    )

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(ch, _, _, _) =>
                  if (ch eq channel)
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId))
                    ) -> ResultWithLogs(
                      true,
                      Level.INFO -> (() =>
                        s"$oldState (this worker's channel) -> Disconnected (not in state)"
                      ),
                    )
                  else
                    this -> ResultWithLogs(
                      false,
                      Level.DEBUG -> (() => s"$oldState (another worker's channel, unchanged)"),
                    )

                case oldState @ P2POutgoingConnectionStatus.DisconnectingFromChannel(ch, _, _, _) =>
                  if (ch eq channel)
                    State(
                      UnlessShutdown.Outcome(
                        p2pConnectionsStatus.removed(
                          p2pEndpointId
                        )
                      )
                    ) -> ResultWithLogs(
                      true,
                      Level.INFO -> (() =>
                        s"$oldState (this worker's channel) -> Disconnected (not in state)"
                      ),
                    )
                  else
                    this ->
                      ResultWithLogs(
                        false,
                        Level.DEBUG -> (() => s"$oldState (another worker's channel, unchanged)"),
                      )

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  this -> ResultWithLogs(false, Level.DEBUG -> (() => s"$oldState (unchanged)"))
              }

            case None =>
              this -> ResultWithLogs(
                true,
                Level.DEBUG -> (() => "Disconnected (not in state) (unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this ->
            ResultWithLogs(
              true,
              Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
            )
      }

    def transitionToDisconnected(
        p2pEndpointId: P2PEndpoint.Id,
        onlyIfNotConnected: Boolean,
        expectedOutgoingConnectionAttemptIdO: Option[OutgoingConnectionAttemptId] = None,
    ): (
        State,
        ResultWithLogs[
          Either[FutureUnlessShutdown[Unit], (ManagedChannel, Option[GrpcSequencerClientAuth])]
        ],
    ) =
      p2pOutgoingConnectionsStatus match {
        case UnlessShutdown.Outcome(p2pConnectionsStatus) =>
          p2pConnectionsStatus.get(p2pEndpointId) match {

            case Some(status)
                if expectedOutgoingConnectionAttemptIdO.exists(_ =!= status.attemptId) =>
              this -> ResultWithLogs(
                Left(FutureUnlessShutdown.unit),
                Level.DEBUG -> (() =>
                  s"Not disconnecting $p2pEndpointId because its outgoing attempt has been replaced"
                ),
              )

            case Some(p2pConnectionStatus) =>
              p2pConnectionStatus match {

                case oldState @ P2POutgoingConnectionStatus.ConnectedOnChannel(ch, acO, _) =>
                  if (onlyIfNotConnected) {
                    this ->
                      ResultWithLogs(
                        Left(FutureUnlessShutdown.unit),
                        Level.DEBUG -> (() => s"$oldState (unchanged)"),
                      )
                  } else {
                    // No connect worker, just close the channel
                    State(
                      UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId))
                    ) -> ResultWithLogs(
                      Right(ch -> acO),
                      Level.INFO -> (() => s"$oldState -> Disconnected (not in state)"),
                    )
                  }

                case oldState: P2POutgoingConnectionStatus.Connecting =>
                  // Let the gRPC channel setup logic orderly abort the connection attempt
                  State(UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId)))
                    -> ResultWithLogs(
                      Left(FutureUnlessShutdown.unit),
                      Level.INFO -> (() => s"$oldState -> Disconnected (not in state)"),
                    )

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(
                      ch,
                      acO,
                      Some(cw),
                      _,
                    ) =>
                  // Let the connect worker orderly abort the connection attempt
                  val newState =
                    P2POutgoingConnectionStatus.DisconnectingFromChannel(
                      ch,
                      acO,
                      cw,
                      oldState.attemptId,
                    )
                  State(
                    UnlessShutdown.Outcome(p2pConnectionsStatus.updated(p2pEndpointId, newState))
                  ) -> ResultWithLogs(
                    Left(cw),
                    Level.INFO -> (() => s"$oldState -> $newState"),
                  )

                case oldState @ P2POutgoingConnectionStatus.ConnectingOnChannel(ch, acO, None, _) =>
                  // Let the connect worker orderly abort the connection attempt
                  State(UnlessShutdown.Outcome(p2pConnectionsStatus.removed(p2pEndpointId)))
                    -> ResultWithLogs(
                      Right(ch -> acO),
                      Level.INFO -> (() => s"$oldState -> Disconnected (not in state)"),
                    )

                case oldState @ P2POutgoingConnectionStatus.DisconnectingFromChannel(_, _, cw, _) =>
                  // Let the connect worker finish aborting the connection attempt
                  this -> ResultWithLogs(Left(cw), Level.DEBUG -> (() => s"$oldState (unchanged)"))
              }

            case None =>
              // No connection established nor in progress
              this -> ResultWithLogs(
                Left(FutureUnlessShutdown.unit),
                Level.DEBUG -> (() => "Disconnected (not in state) (unchanged)"),
              )
          }

        case UnlessShutdown.AbortedDueToShutdown =>
          this -> ResultWithLogs(
            Left(FutureUnlessShutdown.unit),
            Level.DEBUG -> (() => "Disconnected (state shut down, unchanged)"),
          )
      }
  }

  /** Identifies an outgoing attempt and its owning network ref, so stale teardown cannot stop a
    * replacement attempt. Unlike the endpoint configuration generation, it changes for a
    * replacement attempt even if the endpoint remains configured. Its UUID also identifies the
    * attempt's connection setup for lifecycle notifications.
    */
  final case class OutgoingConnectionAttemptId(
      id: UUID = UUID.randomUUID(),
      owningNetworkRefO: Option[P2PNetworkRef[BftOrderingMessage]] = None,
  ) {
    val connectionSetupId: P2PConnectionSetupId = P2PConnectionSetupId(id)
  }

  object OutgoingConnectionAttemptId {
    implicit val eqOutgoingConnectionAttemptId: Eq[OutgoingConnectionAttemptId] =
      Eq.fromUniversalEquals
  }

  sealed trait P2POutgoingConnectionStatus
      extends Product
      with Serializable
      with PrettyPrintingFromCompanion {
    // Stable across state transitions, including channel creation, but distinct for replacements.
    def attemptId: OutgoingConnectionAttemptId
    val channelO: Option[(ManagedChannel, Option[GrpcSequencerClientAuth])] = None
    val connectWorkerO: Option[FutureUnlessShutdown[Unit]] = None
  }

  object P2POutgoingConnectionStatus {

    final case class Connecting(
        attemptId: OutgoingConnectionAttemptId = OutgoingConnectionAttemptId()
    ) extends P2POutgoingConnectionStatus {
      override def prettyCompanion: PrettyPrintingCompanion[Connecting] = Connecting
    }

    object Connecting extends PrettyPrintingCompanion[Connecting] {
      override protected val pretty: Pretty[Connecting] = prettyOfClass()
    }

    final case class ConnectingOnChannel(
        channel: ManagedChannel,
        authenticationContextO: Option[GrpcSequencerClientAuth],
        override val connectWorkerO: Option[FutureUnlessShutdown[Unit]],
        attemptId: OutgoingConnectionAttemptId = OutgoingConnectionAttemptId(),
    ) extends P2POutgoingConnectionStatus {

      override val channelO: Option[(ManagedChannel, Option[GrpcSequencerClientAuth])] =
        Some(channel -> authenticationContextO)

      override def prettyCompanion: PrettyPrintingCompanion[ConnectingOnChannel] =
        ConnectingOnChannel
    }

    object ConnectingOnChannel extends PrettyPrintingCompanion[ConnectingOnChannel] {

      override protected val pretty: Pretty[ConnectingOnChannel] =
        prettyOfClass(
          param("ch", _.channel.toString.unquoted),
          param("cwO", _.connectWorkerO.map(objId)),
          param("acO", _.authenticationContextO.map(objId)),
        )
    }

    final case class ConnectedOnChannel(
        channel: ManagedChannel,
        authenticationContextO: Option[GrpcSequencerClientAuth],
        attemptId: OutgoingConnectionAttemptId = OutgoingConnectionAttemptId(),
    ) extends P2POutgoingConnectionStatus {

      override val channelO: Option[(ManagedChannel, Option[GrpcSequencerClientAuth])] =
        Some(channel -> authenticationContextO)

      override def prettyCompanion: PrettyPrintingCompanion[ConnectedOnChannel] =
        ConnectedOnChannel
    }

    object ConnectedOnChannel extends PrettyPrintingCompanion[ConnectedOnChannel] {

      override protected val pretty: Pretty[ConnectedOnChannel] =
        prettyOfClass(
          param("ch", _.channel.toString.unquoted),
          param("acO", _.authenticationContextO.map(objId)),
        )
    }

    final case class DisconnectingFromChannel(
        channel: ManagedChannel,
        authenticationContextO: Option[GrpcSequencerClientAuth],
        connectWorker: FutureUnlessShutdown[Unit],
        attemptId: OutgoingConnectionAttemptId = OutgoingConnectionAttemptId(),
    ) extends P2POutgoingConnectionStatus {

      override val channelO: Option[(ManagedChannel, Option[GrpcSequencerClientAuth])] =
        Some(channel -> authenticationContextO)

      override val connectWorkerO: Option[FutureUnlessShutdown[Unit]] = Some(connectWorker)

      override def prettyCompanion: PrettyPrintingCompanion[DisconnectingFromChannel] =
        DisconnectingFromChannel
    }

    object DisconnectingFromChannel extends PrettyPrintingCompanion[DisconnectingFromChannel] {

      override protected val pretty: Pretty[DisconnectingFromChannel] =
        prettyOfClass(
          param("ch", _.channel.toString.unquoted),
          param("cw", objId(_)),
          param("acO", _.authenticationContextO.map(objId)),
        )
    }
  }

  private final case class OpenChannel(
      channel: ManagedChannel,
      maybeAuthenticationContext: Option[GrpcSequencerClientAuth],
      // A promise that will be present if authentication is enabled, and in that case it will be completed
      //  by the gRPC client interceptor with the sequencer ID
      maybeSequencerIdFromAuthenticationPromiseUS: Option[
        PromiseUnlessShutdown[SequencerId]
      ],
      asyncStub: BftOrderingServiceGrpc.BftOrderingServiceStub,
  )
}
