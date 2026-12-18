// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.testing.utils

import com.daml.resources
import com.daml.resources.AbstractResourceOwner

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Await
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.reflect.ClassTag

final class OwnedResource[Context, T: ClassTag](
    owner: AbstractResourceOwner[Context, T],
    acquisitionTimeout: FiniteDuration = 30.seconds,
    releaseTimeout: FiniteDuration = 30.seconds,
)(implicit context: Context)
    extends ManagedResource[T] {
  private val resource: AtomicReference[resources.Resource[Context, T]] = new AtomicReference()

  override def construct(): T = {
    val acquired = owner.acquire()
    resource.set(acquired)
    Await.result(acquired.asFuture, acquisitionTimeout)
  }

  override def destruct(value: T): Unit =
    Await.result(resource.get().release(), releaseTimeout)
}
