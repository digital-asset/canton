// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import cats.syntax.either.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FlagCloseable
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.synchronizer.metrics.SequencerChannelMetrics
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerChannelConfig
import com.digitalasset.canton.synchronizer.sequencing.authentication.MemberAuthenticationStore
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.IdentityContextHelper
import com.digitalasset.canton.synchronizer.sequencing.service.AuthenticationCheck
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  Internal,
  PoolCapacityExhausted,
  Unavailable,
}
import com.digitalasset.canton.time.{Clock, PositiveFiniteDuration}
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.{LoggerUtil, SingleUseCell}
import com.digitalasset.canton.version.ProtocolVersion
import io.grpc.StatusException
import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}

import scala.concurrent.{ExecutionContext, Future}

/** Sequencer channel service supporting the creation of bidirectional, GRPC-based sequencer
  * channels.
  */
private[synchronizer] final class GrpcSequencerChannelService(
    authenticationCheck: AuthenticationCheck,
    channelPool: GrpcSequencerChannelPool,
    protected val timeouts: ProcessingTimeout,
    protected val loggerFactory: NamedLoggerFactory,
) extends v30.SequencerChannelServiceGrpc.SequencerChannelService
    with NamedLogging
    with FlagCloseable {

  private val maxRequestSizeCell = new SingleUseCell[NonNegativeInt]

  /** Sets the inbound message size limit of the sequencer's public gRPC server, which channel
    * messages share. Must be set before the service is registered with the server.
    */
  def setMaxRequestSize(size: NonNegativeInt): Unit = maxRequestSizeCell.putIfAbsent(size).discard

  /** Create a new, uninitialized sequencer channel whose initialization occurs via the first entry
    * of the request stream observer returned by this call. Closes the call with an error if the
    * channel cannot be created, e.g. when shutting down or when the pool is full.
    *
    * @param responseObserver
    *   GRPC response observer for messages to the client
    */
  override def connectToSequencerChannel(
      responseObserver: StreamObserver[v30.ConnectToSequencerChannelResponse]
  ): StreamObserver[v30.ConnectToSequencerChannelRequest] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    withServerCallStreamObserver(responseObserver) { observer =>
      logger.debug("Received channel request - awaiting channel metadata.")
      for {
        _ <- Either.cond(!isClosing, (), Unavailable("Sequencer is being shut down."))
        maxRequestSize <- maxRequestSizeCell.get.toRight(
          Unavailable("Sequencer channel service is not initialized.")
        )
        // Checked before a slot is taken: without it, the slot would never be released.
        callEnd <- GrpcSequencerChannelCallEnd
          .current()
          .toRight(Internal("The end of the sequencer channel call is not tracked."))
        authenticatedMemberO = authenticationCheck.lookupCurrentMember()
        authenticationTokenO = IdentityContextHelper.getCurrentStoredAuthenticationToken
        flowControl = GrpcSequencerChannelFlowControl.install(observer)
        requestObserver <- channelPool
          .createUninitializedChannel(
            flowControl,
            callEnd,
            authenticatedMemberO,
            authenticationTokenO,
            // checks that the member is still authenticated when the channel is initialized
            authenticationCheck.authenticate(_, authenticatedMemberO),
            maxRequestSize,
            timeouts,
            loggerFactory,
          )
      } yield requestObserver
    }
  }

  override def ping(request: v30.PingRequest): Future[v30.PingResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    // Used to determine which sequencers support channels, and whether a connection
    // can be re-established after a disconnect. Fails if a call of this member would not get a
    // slot, by the pool's or by the member's limit. Ping does not know the call's channel, so
    // a call can still be rejected when it opens one: by the pool's maximum of channels, or by
    // the member's limit if only channels opened to the member gave it a slot.
    channelPool.checkFreeSlotForPing(authenticationCheck.lookupCurrentMember()) match {
      case Right(()) => Future.successful(v30.PingResponse())
      case Left(error) =>
        logger.debug(s"Rejecting ping: ${error.message}")
        Future.failed(SequencerChannelInternalError.toGrpcError(error))
    }
  }

  def disconnectMember(member: Member)(implicit traceContext: TraceContext): Unit =
    channelPool.closeChannels(Some(member))

  def disconnectAllMembers()(implicit traceContext: TraceContext): Unit =
    channelPool.closeChannels()

  /** Ensure response observer provided by GRPC is a ServerCallStreamObserver.
    *
    * If the handler rejects the call, logs the rejection at the error's level, closes the call with
    * the error and returns a request observer that ignores the rest of the call. Throwing instead
    * would make the server interceptors and gRPC close the already closed call again.
    *
    * @param observer
    *   response observer
    * @param handler
    *   handler requiring a ServerCallStreamObserver
    */
  private def withServerCallStreamObserver[Response, Request](
      observer: StreamObserver[Response]
  )(
      handler: ServerCallStreamObserver[Response] => Either[
        SequencerChannelInternalError,
        StreamObserver[Request],
      ]
  )(implicit traceContext: TraceContext): StreamObserver[Request] =
    (observer match {
      case serverCallStreamObserver: ServerCallStreamObserver[Response] =>
        handler(serverCallStreamObserver)
      case _ => Left(Internal("Unexpected non-server stream observer type"))
    }).valueOr { error =>
      val grpcError = SequencerChannelInternalError.toGrpcError(error)
      val member =
        authenticationCheck.lookupCurrentMember().map(_.toString).getOrElse("[unauthenticated]")
      // Who holds the calls of a full pool. Confidential, as it names other members: only for the
      // sequencer's log, never for the gRPC error sent to the member.
      val heldBy = error match {
        case PoolCapacityExhausted =>
          val holders = channelPool.callHolders.map { case (memberO, calls) =>
            s"${memberO.fold("[unauthenticated]")(_.toString)}=$calls"
          }
          s" Calls held by: ${holders.mkString(", ")}"
        case _ => ""
      }
      val message =
        s"Failed to create sequencer channel for $member: ${grpcError.getMessage}$heldBy"
      error match {
        case Internal(_, Some(cause)) => LoggerUtil.logThrowableAtLevel(error.level, message, cause)
        case _ => LoggerUtil.logAtLevel(error.level, message)
      }
      observer.onError(new StatusException(grpcError.getStatus, grpcError.getTrailers))
      new StreamObserver[Request] {
        override def onNext(value: Request): Unit = ()
        override def onError(t: Throwable): Unit = ()
        override def onCompleted(): Unit = ()
      }
    }

  override def onClosed(): Unit =
    channelPool.close()
}

object GrpcSequencerChannelService {

  def apply(
      authenticationCheck: AuthenticationCheck,
      memberAuthenticationStore: MemberAuthenticationStore,
      clock: Clock,
      protocolVersion: ProtocolVersion,
      timeouts: ProcessingTimeout,
      config: SequencerChannelConfig,
      metrics: SequencerChannelMetrics,
      loggerFactory: NamedLoggerFactory,
  )(implicit executionContext: ExecutionContext): GrpcSequencerChannelService =
    new GrpcSequencerChannelService(
      authenticationCheck,
      new GrpcSequencerChannelPool(
        clock,
        memberAuthenticationStore,
        protocolVersion,
        timeouts,
        config.maxActiveSequencerChannels,
        config.maxActiveSequencerChannelsPerMember,
        PositiveFiniteDuration.fromConfig(config.sequencerChannelTtl),
        PositiveFiniteDuration.fromConfig(config.maxMetadataWaitingTime),
        metrics,
        loggerFactory,
      ),
      timeouts,
      loggerFactory,
    )
}
