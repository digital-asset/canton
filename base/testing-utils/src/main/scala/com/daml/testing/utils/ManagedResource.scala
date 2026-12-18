// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.testing.utils

import com.digitalasset.canton.util.Mutex

import java.util.concurrent.atomic.AtomicReference
import scala.reflect.ClassTag

abstract class ManagedResource[Value: ClassTag] extends Resource[Value] {
  private val resource: AtomicReference[Option[Value]] = new AtomicReference(None)
  private val lock: Mutex = new Mutex

  protected def construct(): Value

  protected def destruct(resource: Value): Unit

  final override def value: Value =
    resource.get().getOrElse {
      throw new IllegalStateException(
        s"Attempted to read non-initialized resource of ${implicitly[ClassTag[Value]].runtimeClass}"
      )
    }

  final override def setup(): Unit =
    lock.exclusive {
      if (resource.get().isEmpty) resource.set(Some(construct()))
    }

  final override def close(): Unit =
    lock.exclusive {
      resource.getAndSet(None).foreach(destruct)
    }
}
