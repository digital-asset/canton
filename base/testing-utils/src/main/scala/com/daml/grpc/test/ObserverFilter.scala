// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.test

import com.digitalasset.canton.util.Mutex
import io.grpc.stub.StreamObserver

private[test] final class ObserverFilter[A](predicate: A => Boolean)(delegate: StreamObserver[A])
    extends StreamObserver[A] {

  private val lock: Mutex = new Mutex

  override def onNext(value: A): Unit = lock.exclusive {
    if (predicate(value)) {
      delegate.onNext(value)
    }
  }

  override def onError(t: Throwable): Unit = lock.exclusive {
    delegate.onError(t)
  }

  override def onCompleted(): Unit = lock.exclusive {
    delegate.onCompleted()
  }
}
