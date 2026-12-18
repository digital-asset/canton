// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.testing.utils

import io.grpc.*

import java.net.SocketAddress
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

final class GrpcServerResource(
    services: () => Iterable[BindableService with AutoCloseable],
    port: Option[SocketAddress],
) extends ManagedResource[ServerWithChannelProvider] {

  private val boundServices: AtomicReference[Iterable[BindableService with AutoCloseable]] =
    new AtomicReference(Nil)

  override protected def construct(): ServerWithChannelProvider = {
    val services_ = services()
    boundServices.set(services_)
    ServerWithChannelProvider.fromServices(
      services_,
      port,
      s"server_${UUID.randomUUID().toString}",
    )
  }

  override protected def destruct(resource: ServerWithChannelProvider): Unit = {
    resource.server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
    boundServices.getAndSet(Nil).foreach(_.close())
  }
}
