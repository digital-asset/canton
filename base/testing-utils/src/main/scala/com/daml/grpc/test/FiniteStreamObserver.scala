// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.test

import com.digitalasset.canton.util.Mutex
import io.grpc.stub.StreamObserver

import scala.concurrent.{Future, Promise}

/** Implementation of [[StreamObserver]] designed to expose a finite amount of items
  *
  * THIS WILL NEVER COMPLETE IF FED AN UNBOUND STREAM!!!
  */
private[test] final class FiniteStreamObserver[A] extends StreamObserver[A] {

  private[this] val promise = Promise[Vector[A]]()
  private[this] val items = Vector.newBuilder[A]
  private val lock: Mutex = new Mutex

  val result: Future[Vector[A]] = promise.future

  override def onNext(value: A): Unit = lock.exclusive {
    val _ = items += value
  }

  override def onError(t: Throwable): Unit = {
    val _ = promise.tryFailure(t)
  }

  override def onCompleted(): Unit = lock.exclusive {
    val _ = promise.trySuccess(items.result())
  }

}
