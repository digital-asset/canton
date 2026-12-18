// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.daml.grpc.test.StreamConsumer
import com.daml.ledger.api.v2.state_service.{
  GetHostedPartiesRequest,
  GetHostedPartiesResponse,
  StateServiceGrpc,
}
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}

import scala.concurrent.Future

final class GetHostedPartiesAuthIT extends PublicServiceCallAuthTests {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def serviceCallName: String = "StateService#GetHostedParties"

  private lazy val request = GetHostedPartiesRequest(
    hostedAtOffset = None,
    filter = None,
    streamContinuationToken = None,
  )

  override def serviceCall(context: ServiceCallContext)(implicit
      env: TestConsoleEnvironment
  ): Future[Any] = {
    val service = stub(StateServiceGrpc.stub(channel), context.token)
    new StreamConsumer[GetHostedPartiesResponse](service.getHostedParties(request, _)).all()
  }
}
