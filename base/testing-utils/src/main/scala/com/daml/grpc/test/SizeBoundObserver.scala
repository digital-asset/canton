// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.test

import com.digitalasset.canton.util.Mutex
import io.grpc.Context.CancellableContext
import io.grpc.stub.StreamObserver

import java.util.concurrent.atomic.AtomicLong

@SuppressWarnings(
  Array("org.wartremover.warts.Null")
)
private[test] final class SizeBoundObserver[A](
    sizeCap: Int,
    delegate: StreamObserver[A],
    cancellableContext: CancellableContext,
) extends StreamObserver[A] {
  private val lock: Mutex = new Mutex

  if (sizeCap < 0) {
    throw new IllegalArgumentException(
      s"sizeCap = $sizeCap. The size of the stream cannot be less than 0."
    )
  } else if (sizeCap == 0) {
    delegate.onCompleted()
    val _ = cancellableContext.cancel(null)
  }

  private val counter: AtomicLong = new AtomicLong(0)

  override def onNext(value: A): Unit = lock.exclusive {
    delegate.onNext(value)
    val current = counter.incrementAndGet()
    if (current == sizeCap) {
      delegate.onCompleted()
      val _ = cancellableContext.cancel(null)
    }
  }

  override def onError(t: Throwable): Unit = lock.exclusive {
    delegate.onError(t)
    val _ = cancellableContext.cancel(null)
  }

  override def onCompleted(): Unit = lock.exclusive {
    delegate.onCompleted()
    val _ = cancellableContext.cancel(null)
  }
}
