// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests

import com.digitalasset.canton.HasExecutionContext
import com.digitalasset.canton.integration.plugins.UsePostgres
import com.digitalasset.canton.integration.util.TestUtils
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
}

/** Unregistering a synchronizer (`repair.delete_synchronizer_config` with `unregister = true`) on
  * the active replica must also be visible on the replica that takes over after a fail-over.
  */
final class ReplicatedParticipantDeleteSynchronizerConfigTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with HasExecutionContext
    with ReplicatedParticipantTestSetup {

  setupPlugins(new UsePostgres(loggerFactory))

  override lazy val environmentDefinition: EnvironmentDefinition =
    baseEnvironmentDefinition.withManualStart
      .withSetup(setupReplicas(_))
      .withTrafficControl(
        TestUtils.waitForTargetTimeOnSynchronizerNode(wallClock.now, logger),
        topUpAllMembers = true,
      )

  "A replicated participant" must {
    "not know an unregistered synchronizer on the replica that takes over" in { implicit env =>
      import env.*

      activePing(participant1, participant3)

      participant1.synchronizers.disconnect(daName)
      participant1.repair.delete_synchronizer_config(daId, unregister = true)
      participant1.underlying.value.sync.aliasManager.synchronizerIdForAlias(daName) shouldBe None

      participant1.replication.set_passive()
      waitActive(participant2)

      participant2.underlying.value.sync.aliasManager.synchronizerIdForAlias(daName) shouldBe None

      // failing back works too
      participant2.replication.set_passive()
      waitActive(participant1)
      participant1.underlying.value.sync.aliasManager.synchronizerIdForAlias(daName) shouldBe None
    }
  }
}
