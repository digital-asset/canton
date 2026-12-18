// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.channel

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FlagCloseable, FutureUnlessShutdown}
import com.digitalasset.canton.logging.NamedLogging
import com.digitalasset.canton.networking.grpc.GrpcError.GrpcServiceUnavailable
import com.digitalasset.canton.sequencing.channel.errors.SequencerChannelErrors.PoolCapacityExhausted
import com.digitalasset.canton.sequencing.client.SubscriptionCloseReason
import com.digitalasset.canton.sequencing.client.channel.endpoint.SequencerChannelClientEndpoint
import com.digitalasset.canton.sequencing.client.transports.GrpcSubscriptionError
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, LoggerUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext
import scala.util.{Failure, Success, Try}

/** Interface for purpose-specific channel-users to interact with the sequencer channel client. The
  * SequencerChannelProtocolProcessor provides implementations with methods to send and receive
  * messages via a sequencer channel and requires implementations to handle incoming messages.
  */
trait SequencerChannelProtocolProcessor extends FlagCloseable with NamedLogging {
  import SequencerChannelProtocolProcessor.{ChannelState, SendPayloadError}

  implicit def executionContext: ExecutionContext

  // The channel endpoint and connection flags held in a single atomic reference, so that
  // transitions updating several of them at once are never observed partially applied.
  private val channelState = new AtomicReference[ChannelState](ChannelState.initial)

  /** Sets the channel endpoint once the sequencer channel client connects to the channel or
    * reconnects to a new channel after a disconnect.
    */
  private[channel] def setChannelEndpoint(
      endpoint: SequencerChannelClientEndpoint
  ): Either[String, Unit] = {
    val previous = channelState.getAndUpdate(state =>
      if (state.endpoint.isEmpty)
        state.copy(endpoint = Some(endpoint), hasCompleted = false, hasBeenDisconnected = false)
      else state
    )
    Either.cond(
      previous.endpoint.isEmpty,
      (),
      "Channel protocol processor already connected to a different channel endpoint, but expect to disconnect first. Coding bug",
    )
  }

  protected def psid: PhysicalSynchronizerId
  protected def protocolVersion: ProtocolVersion = psid.protocolVersion

  // These accessors enable tests to observe and interact with all protocol processor implementations.
  def isChannelConnected: Boolean = channelState.get().isConnected
  def hasChannelCompleted: Boolean = channelState.get().hasCompleted
  def hasChannelEndpoint: Boolean = channelState.get().endpoint.nonEmpty
  def hasChannelBeenDisconnected: Boolean = channelState.get().hasBeenDisconnected
  def channelDisconnectCount: Long = channelState.get().disconnectCount

  /** Notification that the processor is now connected and can begin sending and receiving messages.
    */
  def onConnected()(implicit
      @scala.annotation.unused // unused trace context used by inheritors
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    EitherTUtil
      .condUnitET[FutureUnlessShutdown](
        !channelState.getAndUpdate(_.copy(isConnected = true)).isConnected,
        "Channel already connected",
      )

  /** Handles payload from the channel. */
  def handlePayload(payload: ByteString)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit]

  /** Notification that the processor has been disconnected, either cleanly by the remote processor
    * completing or with the specified error if status is a left.
    *
    * Returns if the channel endpoint has been removed.
    */
  def onDisconnected(
      @scala.annotation.unused // unused parameters used by inheritors
      status: Either[String, Unit]
  )(implicit
      @scala.annotation.unused
      traceContext: TraceContext
  ): Boolean =
    channelState
      .getAndUpdate(state =>
        state.copy(
          endpoint = None,
          isConnected = false,
          hasBeenDisconnected = true,
          disconnectCount = state.disconnectCount + 1,
        )
      )
      .endpoint
      .nonEmpty

  /** Rejects an attempt to send without a connected channel endpoint. A send racing with a
    * disconnect is expected, as the processor reconnects, so only log a warning if the processor
    * has not been disconnected, which indicates a coding bug.
    */
  private def rejectSend(state: ChannelState, err: String)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    if (state.hasBeenDisconnected)
      logger.info(s"$err, as the channel has been disconnected")
    else logger.warn(err)
    EitherT.leftT[FutureUnlessShutdown, Unit](err)
  }

  /** Sends payload to channel
    *
    * Overrideable for testing
    */
  protected def sendPayload(operation: String, payload: ByteString)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    sendPayloadWithinLimits(operation, payload).leftMap(_.message)

  /** Sends payload to channel, telling a payload above the channel's size limits apart from other
    * failures, so that the caller can react to it.
    */
  protected def sendPayloadWithinLimits(operation: String, payload: ByteString)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SendPayloadError, Unit] =
    synchronizeWithClosing(operation) {
      val state = channelState.get()
      state.endpoint match {
        case None =>
          rejectSend(state, s"Attempt to send payload \"$operation\" before channel endpoint set")
            .leftMap(SendPayloadError.Failed(_): SendPayloadError)
        case Some(_) if !state.isConnected =>
          rejectSend(state, s"Attempt to send payload \"$operation\" before processor is connected")
            .leftMap(SendPayloadError.Failed(_): SendPayloadError)
        case Some(endpoint) =>
          endpoint.sendPayload(operation, payload)
      }
    }

  /** Sends channel completion thereby ending the ability to send subsequent messages.
    *
    * Overrideable for testing
    */
  protected def sendCompleted(status: String)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    synchronizeWithClosing(s"complete with $status") {
      val state = channelState.get()
      state.endpoint.fold(
        rejectSend(
          state,
          s"Attempt to send complete with status \"$status\" before channel endpoint set",
        )
      )(endpoint => endpoint.sendCompleted(status).map(_ => markCompletedIfStill(endpoint)))
    }

  /** Sends channel error thereby ending the ability to send subsequent messages.
    *
    * Overrideable for testing
    */
  protected def sendError(error: String)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Unit] =
    synchronizeWithClosing(s"send error $error") {
      val state = channelState.get()
      state.endpoint.fold(
        rejectSend(state, s"Attempt to send error $error before channel endpoint set")
      )(endpoint => endpoint.sendError(error).map(_ => markCompletedIfStill(endpoint)))
    }

  /** Largest payload that the channel accepts whatever its content, or None without a securely
    * connected channel. Channel users split larger messages; whether a payload above it fits
    * depends on how well it compresses, which [[sendPayloadWithinLimits]] decides.
    */
  protected def maxPayloadSize: Option[NonNegativeInt] =
    channelState.get().endpoint.flatMap(_.maxPayloadSize)

  protected def getCryptoClient: Option[SynchronizerCryptoClient] =
    channelState.get().endpoint.map(_.synchronizerCryptoApi)

  /** Handles end of channel endpoint (successful or error) */
  final private[channel] def handleClose(
      channel: String,
      closeReasonTry: Try[SubscriptionCloseReason[String]],
  )(implicit traceContext: TraceContext): Unit = {
    val errorE = closeReasonTry match {
      case Success(SubscriptionCloseReason.Closed) =>
        logger.debug(s"$channel is being closed")
        Either.unit
      case Success(GrpcSubscriptionError(err))
          if err.decodedCantonError.exists(_.code.id === PoolCapacityExhausted.id) =>
        // The sequencer channel pool is full; transient, the caller is expected to retry later.
        logger.info(s"$channel is being closed because the sequencer channel pool is full: $err")
        Left(s"$channel closed due to PoolCapacityExhausted (sequencer channel pool is full)")
      case Success(GrpcSubscriptionError(sequencerUnavailable: GrpcServiceUnavailable)) =>
        // Log GrpcServiceUnavailable as info which happens when a reconnect after a disconnect fails
        // because the sequencer is not ready yet.
        logger.info(s"$channel is being closed with $sequencerUnavailable")
        Left(s"$channel closed with GrpcServiceUnavailable")
      case Success(reason) =>
        logger.warn(s"$channel is being closed with $reason")
        Left(reason.toString)
      case Failure(t) =>
        LoggerUtil.logThrowableAtLevel(Level.WARN, channel, t)
        Left(t.getMessage)
    }
    onDisconnected(errorE).discard
    markCompleted()
  }

  private def markCompleted(): Unit =
    channelState.updateAndGet(_.copy(hasCompleted = true)).discard

  /** Marks the channel completed unless the endpoint has been replaced in the meantime by a
    * reconnect, whose connection must not be marked completed.
    */
  private def markCompletedIfStill(endpoint: SequencerChannelClientEndpoint): Unit =
    channelState
      .updateAndGet(state =>
        if (state.endpoint.exists(_ eq endpoint)) state.copy(hasCompleted = true) else state
      )
      .discard
}

object SequencerChannelProtocolProcessor {

  sealed trait SendPayloadError extends Product with Serializable {
    def message: String
  }

  object SendPayloadError {

    /** The receiving member would not decompress the payload, or the sequencer would not accept its
      * request. The message names the size and the limit.
      */
    final case class PayloadTooLarge(message: String) extends SendPayloadError

    final case class Failed(message: String) extends SendPayloadError
  }

  /** Channel endpoint and connection state of a protocol processor.
    *
    * @param endpoint
    *   the channel endpoint, set once the sequencer channel client connects to the channel or
    *   reconnects to a new channel after a disconnect, and cleared upon disconnect
    * @param isConnected
    *   whether the processor is currently connected to the channel, false after disconnect
    * @param hasCompleted
    *   whether the channel has been completed, by sending completion or error, or by closing
    * @param hasBeenDisconnected
    *   whether the processor has been disconnected since it was last given a channel endpoint, so
    *   that sends racing with a disconnect are recognized as such
    * @param disconnectCount
    *   the number of disconnects, so that operations can recognize a disconnect during their
    *   execution even if the processor has reconnected in the meantime
    */
  private final case class ChannelState(
      endpoint: Option[SequencerChannelClientEndpoint],
      isConnected: Boolean,
      hasCompleted: Boolean,
      hasBeenDisconnected: Boolean,
      disconnectCount: Long,
  )

  private object ChannelState {
    val initial: ChannelState =
      ChannelState(
        endpoint = None,
        isConnected = false,
        hasCompleted = false,
        hasBeenDisconnected = false,
        disconnectCount = 0L,
      )
  }
}
