// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.ledgerapi.auth

import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.TestConsoleEnvironment

/** For suites whose service call returns before the transaction is processed, such as
  * CommandSubmissionService#Submit. Such a suite can end while the contracts of the last
  * submissions are stored but their Ledger API events are not indexed yet, and the Ledger API store
  * integrity check run at environment teardown flags those contracts. Wait until participant1 has
  * no in-flight submissions left: they are removed only after the indexer has persisted the
  * corresponding events.
  */
trait AwaitInFlightSubmissionsAfterAll extends ServiceCallAuthTests {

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
