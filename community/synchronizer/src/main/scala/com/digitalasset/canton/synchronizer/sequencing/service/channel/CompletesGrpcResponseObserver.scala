// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.canton.util.Mutex
import io.grpc.stub.ServerCallStreamObserver

import java.util.concurrent.atomic.AtomicBoolean

/** Helper trait to ensure that a GRPC response StreamObserver is only completed or terminated with
  * an error once and to notify the owner upon completion.
  */
private[channel] trait CompletesGrpcResponseObserver[T] {
  this: AutoCloseable =>

  private[channel] def flowControl: GrpcSequencerChannelFlowControl[T]

  private lazy val responseObserverClosed = new AtomicBoolean(false)
  private val lock = new Mutex()

  /** Notify the owner that this instance has completed, no longer needs to be tracked, and is ready
    * for closing.
    */
  protected def notifyOnComplete(): Unit

  /** Completes the response observer in various ways. By default, calls onCompleted, but the caller
    * can also specify onError or a no-op to only flag completion.
    */
  final protected def complete(
      onComplete: ServerCallStreamObserver[T] => Unit = _.onCompleted()
  ): Unit =
    lock.exclusive {
      if (!responseObserverClosed.get()) {
        onComplete(flowControl.responseObserver)
        responseObserverClosed.set(true)
        notifyOnComplete()
      }
    }

  /** Sends via the response observer unless it is already completed or cancelled. Serialized with
    * [[complete]] and other sends, as gRPC requires calls on one observer to not run concurrently.
    *
    * @return
    *   whether `send` was invoked
    */
  final protected def sendIfOpen(send: ServerCallStreamObserver[T] => Unit): Boolean =
    lock.exclusive {
      if (!responseObserverClosed.get() && !flowControl.responseObserver.isCancelled) {
        send(flowControl.responseObserver)
        true
      } else false
    }

  final protected def isCompleted: Boolean = responseObserverClosed.get()
}
