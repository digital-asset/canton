// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.adapter.utils

import com.digitalasset.canton.discard.Implicits.DiscardOps
import io.grpc.stub.{ClientCallStreamObserver, ClientResponseObserver}

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.Promise

class BufferingObserver[T](limit: Option[Int] = None) extends ClientResponseObserver[Any, T] {
  private val promise = Promise[Vector[T]]()
  private val requestStream = new AtomicReference[ClientCallStreamObserver[Any]]()
  val buffer = new ConcurrentLinkedQueue[T]()
  val size = new AtomicInteger(0)
  def resultsF = promise.future

  override def beforeStart(stream: ClientCallStreamObserver[Any]): Unit =
    requestStream.set(stream)

  override def onError(t: Throwable): Unit = {
    val _ = promise.tryFailure(t)
  }

  override def onCompleted(): Unit = {
    val vec = Vector.newBuilder[T]
    buffer.forEach((e) => vec += e)
    promise.trySuccess(vec.result()).discard
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  override def onNext(value: T): Unit = {
    size.updateAndGet { curr =>
      if (limit.fold(false)(_ <= curr)) {
        onCompleted()
        Option(requestStream.get()).foreach(_.cancel("limit reached", null))
        curr
      } else {
        buffer.add(value)
        curr + 1
      }
    }
    ()
  }
}
