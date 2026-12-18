// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.grpc.adapter.operation

import com.daml.grpc.sampleservice.implementations.HelloServiceReferenceImplementation
import com.daml.platform.hello.HelloServiceGrpc
import com.daml.platform.hello.HelloServiceGrpc.HelloServiceStub
import com.daml.testing.utils.{GrpcServiceFixture, SuiteResourceManagementAroundAll}

import java.util.concurrent.TimeUnit

trait ReferenceServiceFixture
    extends GrpcServiceFixture[HelloServiceStub]
    with SuiteResourceManagementAroundAll {

  protected lazy val channel = suiteResource.value.channel()
  protected lazy val clientStub = HelloServiceGrpc.stub(channel)

  override protected def afterAll(): Unit = {
    // The cancellation tests end before the server has processed the cancellation, so the server
    // may still be writing to that stream. Closing the connection or shutting down the server
    // forcefully would then fail the pending writes and make Netty log a "Stream Error" warning.
    // Shut down the server gracefully first, so that it lets its calls finish.
    suiteResource.value.server.shutdown().awaitTermination(5, TimeUnit.SECONDS)
    channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
    super.afterAll()
  }

  override protected def services =
    List(new HelloServiceReferenceImplementation())

}
