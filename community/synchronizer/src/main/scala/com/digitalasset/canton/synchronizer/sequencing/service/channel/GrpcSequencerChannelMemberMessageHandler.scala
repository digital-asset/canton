// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FlagCloseable
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencer.api.v30.ConnectToSequencerChannelRequest.Request as v30_ChannelRequest
import com.digitalasset.canton.sequencer.api.v30.ConnectToSequencerChannelResponse.Response as v30_ChannelResponse
import com.digitalasset.canton.sequencing.channel.ConnectToSequencerChannelResponse
import com.digitalasset.canton.sequencing.protocol.channel.SequencerChannelId
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext, TraceContextGrpc}
import com.digitalasset.canton.version.ProtocolVersion
import io.grpc.StatusRuntimeException
import io.grpc.stub.StreamObserver

import java.util.concurrent.atomic.AtomicBoolean

/** The member message handler represents one side/member of a sequencer channel on the sequencer
  * channel service and forwards messages from the member to another "recipient" member message
  * handler.
  *
  * To prevent log noise arising from GRPC StreamObserver exceptions, the handler tracks the
  * lifetime of its bidirectional GRPC request according to GRPC semantics:
  *   - an inbound onError call on the member observer stops the ability to send messages via the
  *     response observer
  *   - an outbound onComplete call on the member observer (forwarded to the recipient member
  *     message handler) limits the time for the recipient member message handler to complete the
  *     opposite direction. (Even when the recipient's channel client completes the opposite side of
  *     the channel immediately in response to an inbound onComplete, the recipient's onComplete
  *     reaction is not forwarded to the sequencer channel service "about half the time".) This in
  *     part motivates the decision to complete the overall sequencer channel the moment either side
  *     of the channel calls onComplete.
  *
  * Lifetime tracking also notifies the GrpcSequencerChannel when the handler has completed its
  * work.
  *
  * @param member
  *   The member associated with this member message handler.
  * @param flowControl
  *   Manual inbound flow control of this member's call; also owns the response observer used to
  *   send to this member's client.
  * @param getRecipientMemberMessageHandler
  *   Function returning the "recipient" member message handler to whom this handler forwards
  *   requests.
  * @param onLeaving
  *   Called when this member leaves the channel, before that is forwarded to the recipient.
  * @param onHandlerCompleted
  *   Callback to notify the sequencer channel when this handler has completed.
  * @param maxRequestSize
  *   Largest serialized request that the sequencer accepts, reported to the member on connect.
  */
private[channel] final class GrpcSequencerChannelMemberMessageHandler(
    channelId: SequencerChannelId,
    val member: Member,
    private[channel] val flowControl: GrpcSequencerChannelFlowControl[
      v30.ConnectToSequencerChannelResponse
    ],
    getRecipientMemberMessageHandler: () => Option[GrpcSequencerChannelMemberMessageHandler],
    onLeaving: () => Unit,
    onHandlerCompleted: GrpcSequencerChannelMemberMessageHandler => Unit,
    protocolVersion: ProtocolVersion,
    maxRequestSize: NonNegativeInt,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
) extends FlagCloseable
    with CompletesGrpcResponseObserver[v30.ConnectToSequencerChannelResponse]
    with NamedLogging {

  // When this member's response stream drains, the other member (whose messages we forward here)
  // may send again.
  flowControl.setOnReadyHandler(() =>
    getRecipientMemberMessageHandler().foreach(_.requestNextIfRecipientReady())
  )

  // Set once this member has been told that all members are connected.
  private[channel] val connectedNotified = new AtomicBoolean(false)

  private[channel] val requestObserver =
    new StreamObserver[v30.ConnectToSequencerChannelRequest] {
      override def onNext(requestP: v30.ConnectToSequencerChannelRequest): Unit = {
        flowControl.messageReceived()
        val responseE = requestP.request match {
          case v30_ChannelRequest.SessionKey(keyP) =>
            Right(v30_ChannelResponse.SessionKey(keyP): v30_ChannelResponse)
          case v30_ChannelRequest.SessionKeyAcknowledgement(ackP) =>
            Right(v30_ChannelResponse.SessionKeyAcknowledgement(ackP): v30_ChannelResponse)
          case v30_ChannelRequest.Payload(payloadP) =>
            Right(v30_ChannelResponse.Payload(payloadP): v30_ChannelResponse)
          case v30_ChannelRequest.Metadata(metadataP) =>
            Left(s"Unexpectedly asked to forward sequencer channel metadata $metadataP")
          case v30_ChannelRequest.Empty =>
            Left("Unexpectedly asked to forward empty request")
        }
        implicit val traceContext: TraceContext = SerializableTraceContext
          .fromProtoSafeV30Opt(noTracingLogger)(requestP.traceContext)
          .unwrap
        responseE.fold(
          error => {
            val errorMsg = s"[$channelId] Error converting request: $error"
            logger.warn(errorMsg)
            val throwable = new StatusRuntimeException(
              io.grpc.Status.INVALID_ARGUMENT.withDescription(errorMsg)
            )
            // Propagate unexpected sequencer channel message as error to both response observers.
            forwardToRecipient(_.receiveOnError(throwable), errorMsg)
            complete(_.onError(throwable))
          },
          responseP => {
            if (logger.underlying.isDebugEnabled()) {
              logger.debug(msg(s"[$channelId] Received payload", "payload"))
            }
            forwardToRecipient(
              recipient => {
                recipient.receiveOnNext(
                  v30.ConnectToSequencerChannelResponse(responseP, requestP.traceContext)
                )
                // If the recipient requests multiple messages, it may remain ready after receiving one.
                // Since onReadyHandler only fires on false-to-true transitions, it won't trigger again.
                // Request the next message here to prevent the channel from stalling.
                // The method checks recipient readiness and uses the atomic requestPending flag
                // to prevent concurrent request(1) calls.
                requestNextIfRecipientReady()
              },
              s"payload ${traceContext.traceId}",
              () => {
                // Defensive fallback: practically unreachable since the first member is no longer
                // asked for messages before the recipient exists.
                val error =
                  s"Sequencer channel error: Sequencer channel service received payload before recipient is ready"
                logger.warn(s"[$channelId] " + error)
                complete(
                  _.onError(
                    new StatusRuntimeException(io.grpc.Status.INTERNAL.withDescription(error))
                  )
                )
              },
            )
          },
        )
      }

      override def onError(t: Throwable): Unit = {
        implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
        val doubleQuotedError = s"\"${t.getMessage}\""
        logger.warn(
          msg(s"[$channelId] Member message handler received error $doubleQuotedError.", "error")
        )
        onLeaving()
        forwardToRecipient(_.receiveOnError(t), s"error $doubleQuotedError")

        // An error on the request observer implies that this handler's response observer is already closed
        // so mark the member message handler as complete without sending a response.
        complete(_ => ())
      }

      override def onCompleted(): Unit = {
        implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
        logger.info(msg(s"[$channelId] Completed request stream.", "completion"))
        onLeaving()
        forwardToRecipient(_.receiveOnCompleted(), s"completion")

        // Completing the request stream on a channel request implies that the response stream is also complete.
        // This helps avoid complexity related to having to track two separate directions for closing a channel
        // and also simplifies the interaction of bidirectional GRPC requests.
        logger.info(s"[$channelId] Completing response stream after request stream completion")
        complete()
      }

      // Helper to produce log message adding suffix only if recipient is available.
      private def msg(message: String, operation: String): String =
        getRecipientMemberMessageHandler().fold(message)(recipient =>
          message + s" Forwarding $operation to recipient ${recipient.member}."
        )
    }

  /** Generate response notification that both members are connected.
    */
  private[channel] def notifyMembersConnected()(implicit traceContext: TraceContext): Unit = {
    val connectedToMembersResponse =
      ConnectToSequencerChannelResponse
        .connectedToAllEndpoints(maxRequestSize, protocolVersion)
        .toProtoV30
    sendIfOpen(_.onNext(connectedToMembersResponse)).discard
    // Only now may messages be requested from this member or forwarded to it, so that the
    // notification precedes any payload and is not concurrent with forwarded messages.
    connectedNotified.set(true)
  }

  /** Forwards a message to the recipient member message handler if the recipient is available.
    *
    * If the recipient is not available, invoke optional onMissingRecipientHandler.
    */
  private def forwardToRecipient(
      callToForward: GrpcSequencerChannelMemberMessageHandler => Unit,
      message: String,
      onMissingRecipientHandler: () => Unit = () => (),
  )(implicit traceContext: TraceContext): Unit = getRecipientMemberMessageHandler().fold {
    onMissingRecipientHandler()
  } { recipientRequestHandler =>
    synchronizeWithClosingSync(s"forward $message to recipient")(
      callToForward(recipientRequestHandler)
    ).onShutdown(())
  }

  // Methods to receive onNext/onCompleted/onError calls from the other member message handler to
  // this member message handler's response observer.
  private[channel] def receiveOnNext(
      response: v30.ConnectToSequencerChannelResponse
  )(implicit traceContext: TraceContext): Unit =
    if (!sendIfOpen(_.onNext(response))) {
      logger.info(
        s"[$channelId] Not forwarding a message because the response stream is already closed"
      )
    }

  private[channel] def receiveOnCompleted()(implicit traceContext: TraceContext): Unit = {
    logger.info(s"[$channelId] Completing response stream.")
    complete()
  }

  private[channel] def receiveOnError(t: Throwable)(implicit traceContext: TraceContext): Unit = {
    logger.warn(s"[$channelId] Request stream error \"${t.getMessage}\" has terminated connection")
    complete(_.onError(t))
  }

  private[channel] def requestNextIfRecipientReady(): Unit =
    getRecipientMemberMessageHandler().foreach { recipientHandler =>
      if (
        connectedNotified.get && recipientHandler.connectedNotified.get &&
        !isCompleted && !flowControl.responseObserver.isCancelled && recipientHandler.flowControl.isReady
      )
        flowControl.requestNextUnlessPending()
    }

  override protected def notifyOnComplete(): Unit = onHandlerCompleted(this)

  override def onClosed(): Unit =
    complete()
}
