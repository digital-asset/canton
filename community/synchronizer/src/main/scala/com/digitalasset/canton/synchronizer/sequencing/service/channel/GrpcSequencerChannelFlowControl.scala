// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import io.grpc.stub.ServerCallStreamObserver

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.util.chaining.scalaUtilChainingOps

/** Manual inbound flow control for one channel call. Owns the call's response observer, on which
  * auto-request is disabled. Created only by [[GrpcSequencerChannelFlowControl.install]].
  *
  * @param responseObserver
  *   Auto-request is disabled. Use it to send to the client; request messages and register on-ready
  *   callbacks only through this class, never on the observer directly
  */
private[channel] final class GrpcSequencerChannelFlowControl[T] private (
    val responseObserver: ServerCallStreamObserver[T]
) {

  responseObserver.disableAutoRequest()

  private val onReadyRef = new AtomicReference[Runnable](() => ())
  responseObserver.setOnReadyHandler(() => onReadyRef.get().run())

  // Tracks whether a message has already been requested to prevent concurrent
  // request(1) calls from exceeding the intended demand.
  private val requestPending = new AtomicBoolean(false)

  def setOnReadyHandler(handler: Runnable): Unit = onReadyRef.set(handler)

  def isReady: Boolean = responseObserver.isReady

  /** Clears the pending request, so that the next message can be requested (see
    * requestNextUnlessPending).
    */
  def messageReceived(): Unit = requestPending.set(false)

  /** Atomically mark the request as pending to prevent concurrent calls from requesting more than
    * one additional message. If another thread has already requested a message, do nothing.
    */
  def requestNextUnlessPending(): Unit =
    if (requestPending.compareAndSet(false, true)) responseObserver.request(1)

}

object GrpcSequencerChannelFlowControl {

  /** Must be called synchronously inside the gRPC service method, before it returns the request
    * observer. grpc-stub freezes disableAutoRequest/setOnReadyHandler afterwards and throws
    * IllegalStateException.
    *
    * Requests the first (metadata) message.
    *
    * @param responseObserver
    *   the ServerCallStreamObserver to be controlled
    * @return
    *   the flow control for this call, with the metadata message already requested
    */
  def install[T](
      responseObserver: ServerCallStreamObserver[T]
  ): GrpcSequencerChannelFlowControl[T] =
    new GrpcSequencerChannelFlowControl(responseObserver).tap(_.requestNextUnlessPending())
}
