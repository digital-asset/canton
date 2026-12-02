// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.digitalasset.canton.auth.ClaimApiArea
import com.digitalasset.canton.integration.TestConsoleEnvironment
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.tests.ledgerapi.services.SubmitDummyCommand

import scala.concurrent.Future

final class SubmitAuthIT
    extends SyncServiceCallAuthTests
    with SubmitDummyCommand
    with ExecuteAsAuthTests
    with ActAsAnyPartyAuthTests
    with ApiAreaScopeServiceCallAuthTests
    with DebitTrafficFromAuthTests
    with AwaitInFlightSubmissionsAfterAll {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def serviceCallName: String = "CommandSubmissionService#Submit"

  override def apiAreaScopeBaseToken = standardToken(mainActorActUser)
  override def apiAreaScopeRestrictions = List(
    List(ClaimApiArea.ledgerAct.area) -> true,
    List(ClaimApiArea.ledgerRead.area) -> false,
  )

  override def serviceCall(context: ServiceCallContext)(implicit
      env: TestConsoleEnvironment
  ): Future[Any] =
    serviceCallWithAccountId(context, accountId = "")

  override def serviceCallWithAccountId(context: ServiceCallContext, accountId: String)(implicit
      env: TestConsoleEnvironment
  ): Future[Any] =
    submit(context.token, getMainActorId, context.userId, accountId)
}
