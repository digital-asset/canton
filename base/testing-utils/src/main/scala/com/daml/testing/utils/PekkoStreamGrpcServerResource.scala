// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.testing.utils

import io.grpc.BindableService
import org.apache.pekko.stream.Materializer

import java.net.SocketAddress
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class PekkoStreamGrpcServerResource(
    constructServices: Materializer => Iterable[BindableService],
    actorMaterializerResource: Resource[Materializer],
    address: Option[SocketAddress],
) extends DerivedResource[Materializer, ServerWithChannelProvider](actorMaterializerResource) {

  private val runningServices: AtomicReference[Iterable[BindableService]] = new AtomicReference(Nil)

  def getRunningServices: Iterable[BindableService] = runningServices.get()

  override protected def construct(source: Materializer): ServerWithChannelProvider = {

    val services = constructServices(actorMaterializerResource.value)
    runningServices.set(services)
    ServerWithChannelProvider.fromServices(
      services,
      address,
      "serverPekkoStreamGrpcServerResource",
    )

  }

  override protected def destruct(resource: ServerWithChannelProvider): Unit = {
    val server = derivedValue.server

    server.shutdownNow()

    runningServices.getAndSet(Nil).foreach {
      case closeable: AutoCloseable => closeable.close()
      case _ => ()
    }

    server.awaitTermination(10, TimeUnit.SECONDS)
    ()
  }
}

object PekkoStreamGrpcServerResource {
  def apply(
      constructServices: Materializer => Iterable[BindableService],
      actorSystemName: String = "",
      address: Option[SocketAddress],
  ) =
    new PekkoStreamGrpcServerResource(
      constructServices,
      new ActorMaterializerResource(actorSystemName),
      address,
    )
}
