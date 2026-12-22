// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import cats.Eq
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FlagCloseable
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.channel.ConnectToSequencerChannelRequest
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelMetadata,
}
import com.digitalasset.canton.synchronizer.sequencing.service.CloseNotification
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  InvalidRequest,
  PermissionDenied,
}
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext}
import com.digitalasset.canton.util.EqInstances.eqGrpcStatusCode
import com.digitalasset.canton.util.{LoggerUtil, SingleUseCell, StampedLockWithHandle}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import io.grpc.stub.StreamObserver
import io.grpc.{Status, StatusRuntimeException}
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference

/** The [[GrpcSequencerChannel]] represents a sequencer channel on the sequencer server between two
  * members. On the sequencer channel service side, the two members are handled symmetrically in a
  * bidirectional communication with each member communicating via its
  * [[GrpcSequencerChannelMemberMessageHandler]].
  *
  * To the sequencer server, the only attribute distinguishing the two members is the order in which
  * the members connect to the channel.
  *
  * The first member to connect initiates the creation of a channel, and when the second member
  * connects, the GrpcSequencerChannel links the two member message handlers in such a way that
  * messages, the completion, and a termination error are forwarded from one handler to the other.
  *
  * Terms: the first member '''opens''' the channel and names the second member. The channel then
  * '''waits''' until the second member '''joins''' it.
  *
  * @param channelId
  *   Channel id unique to the sequencer
  * @param firstMember
  *   Initial member that creates and connects to the channel
  * @param secondMember
  *   Subsequent member that connects to the channel
  * @param firstMemberFlowControl
  *   Flow control of the initial member's call, including its response observer, passed to the
  *   member's handler
  */
private[channel] final class GrpcSequencerChannel(
    val channelId: SequencerChannelId,
    val firstMember: Member,
    val secondMember: Member,
    firstMemberFlowControl: GrpcSequencerChannelFlowControl[v30.ConnectToSequencerChannelResponse],
    protocolVersion: ProtocolVersion,
    maxRequestSize: NonNegativeInt,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
) extends FlagCloseable
    with CloseNotification
    with NamedLogging {

  private val secondMemberHandler = new SingleUseCell[GrpcSequencerChannelMemberMessageHandler]
  // This read-write lock prevents message forwarding among a partially initialized pair
  // of message handlers. Once initialization starts, both sides see "Connected" as the first
  // message.
  private val twoMemberHandlerInitialization = new StampedLockWithHandle()
  private val closedMemberHandlers = new AtomicReference(
    Set.empty[GrpcSequencerChannelMemberMessageHandler]
  )
  private val memberLeavingAction = new SingleUseCell[() => Unit]

  private[channel] val firstMemberHandler = new GrpcSequencerChannelMemberMessageHandler(
    channelId,
    firstMember,
    firstMemberFlowControl,
    // Let the first member message handler know how to forward messages to the second handler,
    // once the second member connects.
    () =>
      twoMemberHandlerInitialization.withReadLock[Option[GrpcSequencerChannelMemberMessageHandler]](
        secondMemberHandler.get
      ),
    () => memberLeaving(),
    onHandlerClosed,
    protocolVersion,
    maxRequestSize,
    timeouts,
    loggerFactory.append("member", firstMember.toProtoPrimitive),
  )

  /** When the second member connects, build the second handler and link the two handlers.
    */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  def addSecondMemberToConnectHandler(
      secondMemberFlowControl: GrpcSequencerChannelFlowControl[
        v30.ConnectToSequencerChannelResponse
      ]
  )(implicit
      traceContext: TraceContext
  ): Either[SequencerChannelInternalError, GrpcSequencerChannelMemberMessageHandler] = {
    val secondHandler = new GrpcSequencerChannelMemberMessageHandler(
      channelId,
      secondMember,
      secondMemberFlowControl,
      () =>
        twoMemberHandlerInitialization
          .withReadLock[Option[GrpcSequencerChannelMemberMessageHandler]](
            Some(firstMemberHandler)
          ),
      () => memberLeaving(),
      onHandlerClosed,
      protocolVersion,
      maxRequestSize,
      timeouts,
      loggerFactory.append("member", secondMember.toProtoPrimitive),
    )

    for {
      // Write lock prevents message forwarding from sending messages before both members have
      // received the "Connected" message.
      res <- twoMemberHandlerInitialization.withWriteLock[
        Either[SequencerChannelInternalError, GrpcSequencerChannelMemberMessageHandler]
      ] {
        for {
          // Note that we now have the second member.
          _ <- secondMemberHandler
            .putIfAbsent(secondHandler)
            .fold(Either.unit[SequencerChannelInternalError])(handler =>
              Either.cond(
                handler eq secondHandler,
                (),
                InvalidRequest(
                  s"Different second member message handler for $secondMember already added"
                ),
              )
            )
          // And then notify both members that the respective other member has connected to the channel.
          _ = Seq(firstMemberHandler, secondHandler).foreach(_.notifyMembersConnected())
        } yield secondHandler
      }
      // Run the request outside the write lock, as recipient lookup acquires the read lock.
      _ = Seq(firstMemberHandler, secondHandler).foreach(_.requestNextIfRecipientReady())
    } yield res
  }

  /** Exposes whether all members have already connected to the channel.
    */
  def isFullyConnected: Boolean = secondMemberHandler.get.isDefined

  /** Registers `action` to run when a member leaves the channel, before the other member is told.
    */
  def onMemberLeaving(action: () => Unit): Unit = memberLeavingAction.putIfAbsent(action).discard

  private def memberLeaving(): Unit = memberLeavingAction.get.foreach(_())

  private def onHandlerClosed(handler: GrpcSequencerChannelMemberMessageHandler): Unit = {
    val closedHandlers = closedMemberHandlers.updateAndGet(_ + handler)
    // If the second member has not connected yet, only wait for the first member handler to close.
    val expectedCloses = secondMemberHandler.get
      .fold(Set(firstMemberHandler))(secondHandler => Set(firstMemberHandler, secondHandler))
    val awaitingCloses = expectedCloses -- closedHandlers
    logger.info(
      s"Closed handler ${handler.member} for channel $channelId - down to $awaitingCloses"
    )(
      TraceContext.empty
    )
    if (awaitingCloses.isEmpty) {
      // Let the sequencer channel pool know to stop tracking this channel.
      notifyClosed()
    }
  }

  override def onClosed(): Unit = {
    secondMemberHandler.get.foreach(_.close())
    firstMemberHandler.close()
  }
}

/* Helper to look up the existing channel in the pool or create the channel if we are the first member to connect.
 * Returns the member message handler for the channel needed to initialize the GRPC request observer.
 */
private[channel] trait CreatesSequencerChannelMemberMessageHandler {
  protected def ensureChannelAndConnect(
      metadata: SequencerChannelMetadata,
      uninitializedChannel: UninitializedGrpcSequencerChannel,
      tokenExpiresAt: Option[CantonTimestamp],
      createChannel: SequencerChannelMetadata => GrpcSequencerChannel,
      traceContext: TraceContext,
  ): Either[SequencerChannelInternalError, GrpcSequencerChannelMemberMessageHandler]
}

/** Represents an "uninitialized" GRPC sequencer channel to bridge the gap until the channel
  * metadata is received in the first message of the request stream. This helps separate
  * initialization-phase specific logic from the initialized GrpcSequencerChannel.
  *
  * @param flowControl
  *   Manual inbound flow control of this call; also owns the response observer used to send
  *   messages to the channel client
  * @param authenticatedMemberO
  *   The authenticated member that opened this stream.
  * @param authTokenExpiresAtO
  *   The expiration time of the authentication token, if "sequencer-authentication-token" available
  *   on the GRPC context
  * @param authenticationCheck
  *   Checks that the initiating member matches the "sequencer-authentication-member" on the GRPC
  *   context
  * @param onInitializationError
  *   Called with the error before this call is completed because of it; counts the call as rejected
  *   unless the pool has already detached it
  */
private[channel] abstract class UninitializedGrpcSequencerChannel(
    private[channel] val flowControl: GrpcSequencerChannelFlowControl[
      v30.ConnectToSequencerChannelResponse
    ],
    private[channel] val authenticatedMemberO: Option[Member],
    authTokenExpiresAtO: Option[CantonTimestamp],
    authenticationCheck: Member => Either[String, Unit],
    onUninitializedChannelCompleted: UninitializedGrpcSequencerChannel => Unit,
    onInitializationError: (
        UninitializedGrpcSequencerChannel,
        SequencerChannelInternalError,
    ) => Unit,
    protocolVersion: ProtocolVersion,
    maxRequestSize: NonNegativeInt,
    timeouts: ProcessingTimeout,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit traceContext: TraceContext)
    extends CompletesGrpcResponseObserver[v30.ConnectToSequencerChannelResponse]
    with CreatesSequencerChannelMemberMessageHandler
    with NamedLogging
    with AutoCloseable {
  // This adapter bridges the gap between an uninitialized and initialized channel because channel metadata
  // is not available initially and is only sent in the first streamed request message.
  private[service] val requestObserverAdapter
      : StreamObserver[v30.ConnectToSequencerChannelRequest] =
    new StreamObserver[v30.ConnectToSequencerChannelRequest] {
      val initializedRequestStreamObserver =
        new SingleUseCell[StreamObserver[v30.ConnectToSequencerChannelRequest]]

      override def onNext(value: v30.ConnectToSequencerChannelRequest): Unit =
        initializedRequestStreamObserver.get.fold({
          flowControl.messageReceived()
          value match {
            case requestP @ v30.ConnectToSequencerChannelRequest(_, traceContextO) =>
              (for {
                traceContext <-
                  SerializableTraceContext
                    .fromProtoV30Opt(traceContextO)
                    .bimap(err => InvalidRequest(err.message), _.unwrap)
                request <-
                  ConnectToSequencerChannelRequest
                    .fromProtoV30(ProtocolVersionValidation.PV(protocolVersion), requestP)
                    .leftMap(err => InvalidRequest(err.toString))
                metadata <- request.request match {
                  case ConnectToSequencerChannelRequest.Metadata(metadata) =>
                    Right(metadata)
                  case ConnectToSequencerChannelRequest.SessionKey(_) =>
                    Left(InvalidRequest("received session key instead of metadata"))
                  case ConnectToSequencerChannelRequest.SessionKeyAck(_) =>
                    Left(
                      InvalidRequest(
                        "received session key acknowledgment instead of metadata"
                      )
                    )
                  case ConnectToSequencerChannelRequest.Payload(_) =>
                    Left(InvalidRequest("received payload instead of metadata"))
                }
                _ <- authenticationCheck(metadata.initiatingMember).leftMap(PermissionDenied(_))
                channelMemberHandler <- ensureChannelAndConnect(
                  metadata,
                  UninitializedGrpcSequencerChannel.this,
                  authTokenExpiresAtO,
                  createChannel,
                  traceContext,
                )
                _ = logger.info(
                  s"Successfully initialized channel ${metadata.channelId} from ${metadata.initiatingMember} to ${metadata.receivingMember}"
                )(traceContext)
                _ = initializedRequestStreamObserver
                  .putIfAbsent(channelMemberHandler.requestObserver)
                  .discard
              } yield ()).leftMap { channelErr =>
                propagateRequestStreamErrorToResponseStream(channelErr)(traceContext)
              }.merge
          }
        })(_.onNext(value))

      override def onError(t: Throwable): Unit =
        initializedRequestStreamObserver.get.fold {
          val logLevel = t match {
            case statusEx: StatusRuntimeException
                if statusEx.getStatus.getCode === Status.Code.CANCELLED =>
              // This may happen if something goes wrong constructing the stream observers, e.g.,
              // if the channel ID or processor is reused
              Level.INFO
            case _ => Level.WARN
          }
          LoggerUtil.logAtLevel(
            logLevel,
            s"Request stream error ${t.getMessage} before initialization.",
          )
          // Flag response stream as complete as we cannot send anything after an error.
          complete(_ => ())
        }(_.onError(t))

      override def onCompleted(): Unit = initializedRequestStreamObserver.get.fold {
        logger.info(
          "Request stream completed before initialization. Completing response stream on assumption channel not needed anymore."
        )
        complete()
      }(_.onCompleted())
    }

  private def propagateRequestStreamErrorToResponseStream(
      err: SequencerChannelInternalError
  )(implicit traceContext: TraceContext): Unit = {
    val description = s"Sequencer channel initialization error: ${err.message}"
    LoggerUtil.logAtLevel(err.level, description)
    onInitializationError(this, err)
    complete(
      _.onError(
        SequencerChannelInternalError.toGrpcError(err)
      )
    )
  }

  private def createChannel(metadata: SequencerChannelMetadata): GrpcSequencerChannel = {
    val SequencerChannelMetadata(channelId, initiatingMember, receivingMember) = metadata
    logger.debug(
      s"Received initial channel request $channelId from $initiatingMember to $receivingMember"
    )
    new GrpcSequencerChannel(
      channelId,
      initiatingMember,
      receivingMember,
      flowControl,
      protocolVersion,
      maxRequestSize,
      timeouts,
      loggerFactory,
    )
  }

  override protected def notifyOnComplete(): Unit = onUninitializedChannelCompleted(this)

  override def close(): Unit = complete()
}

private[channel] object UninitializedGrpcSequencerChannel {
  implicit val eqUninitializedGrpcSequencerChannel: Eq[UninitializedGrpcSequencerChannel] =
    Eq.fromUniversalEquals
}
