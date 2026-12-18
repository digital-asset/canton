// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.test

import com.digitalasset.canton.util.Mutex
import io.grpc.Context.CancellableContext
import io.grpc.stub.StreamObserver

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.FiniteDuration

@SuppressWarnings(
  Array("org.wartremover.warts.Null")
)
final class TimeBoundObserver[A](
    duration: FiniteDuration,
    delegate: StreamObserver[A],
    cancellableContext: CancellableContext,
) extends StreamObserver[A] {

  private val done: AtomicBoolean = new AtomicBoolean(false)
  private val lock: Mutex = new Mutex

  val timer = new java.util.Timer("testing-utils");
  timer.schedule(
    new java.util.TimerTask() {
      def run(): Unit = lock.exclusive {
        if (done.compareAndSet(false, true)) {
          delegate.onCompleted()
          val _ = cancellableContext.cancel(null)
          ()
        }
      }
    },
    duration.toMillis,
  )

  override def onNext(value: A): Unit = lock.exclusive {
    if (!done.get()) {
      delegate.onNext(value)
    }
  }

  override def onError(t: Throwable): Unit = lock.exclusive {
    if (done.compareAndSet(false, true)) {
      delegate.onError(t)
      val _ = cancellableContext.cancel(null)
    }
  }

  override def onCompleted(): Unit = lock.exclusive {
    if (done.compareAndSet(false, true)) {
      delegate.onCompleted()
      val _ = cancellableContext.cancel(null)
    }
  }
}
