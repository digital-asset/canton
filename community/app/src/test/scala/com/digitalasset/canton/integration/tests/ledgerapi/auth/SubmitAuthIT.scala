// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.digitalasset.canton.auth.ClaimApiArea
import com.digitalasset.canton.data.CantonTimestamp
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
    with DebitTrafficFromAuthTests {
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

  // CommandSubmissionService#Submit returns before the transaction is processed, so the suite can
  // end while the contracts of the last submissions are stored but their Ledger API events are not
  // indexed yet. The Ledger API store integrity check run at environment teardown flags such
  // contracts. Wait until participant1 has no in-flight submissions left: they are removed only
  // after the indexer has persisted the corresponding events.
  override def afterAll(): Unit =
    try {
      implicit val env: TestConsoleEnvironment = provideEnvironment
      import env.*
      val inFlightSubmissionStore =
        participant1.underlying.value.sync.participantNodePersistentState.value.inFlightSubmissionStore
      val synchronizerIds = participant1.synchronizers.list_connected().map(_.synchronizerId)
      eventually() {
        synchronizerIds.foreach { synchronizerId =>
          inFlightSubmissionStore
            .lookupUnsequencedUptoUnordered(synchronizerId, CantonTimestamp.MaxValue)
            .futureValueUS shouldBe empty
          inFlightSubmissionStore
            .lookupSequencedUptoUnordered(synchronizerId, CantonTimestamp.MaxValue)
            .futureValueUS shouldBe empty
        }
      }
    } finally super.afterAll()
}
