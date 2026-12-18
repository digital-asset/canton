// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.upgrade.lsu

import cats.syntax.option.*
import com.digitalasset.canton.admin.api.client.data.SynchronizerConnectionConfig
import com.digitalasset.canton.console.{CommandFailure, LocalSequencerReference}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.EnvironmentDefinition.S1M1
import com.digitalasset.canton.integration.bootstrap.NetworkBootstrapper
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.upgrade.lsu.LsuBase.Fixture
import com.digitalasset.canton.integration.util.TestUtils.waitForTargetTimeOnSequencer
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.*
import com.digitalasset.canton.topology.{KnownPhysicalSynchronizerId, PhysicalSynchronizerId}
import com.digitalasset.nonempty.NonEmpty

import java.time.Duration

/** Ensure that no synchronizer can be registered during an LSU (when both synchronizers are
  * inactive), and that `list_connected` reports the sequencer connections of the connected physical
  * synchronizer when several configs are stored for the same alias.
  */
final class LsuSynchronizerConnectivityServiceIntegrationTest extends LsuBase {

  override protected def testName: String = "lsu-synchronizer-connectivity-service"

  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2")),
    )
  )
  registerPlugin(new UsePostgres(loggerFactory))

  override protected lazy val newOldSequencers: Map[String, String] =
    Map("sequencer2" -> "sequencer1")
  override protected lazy val newOldMediators: Map[String, String] = Map("mediator2" -> "mediator1")
  override protected lazy val upgradeTime: CantonTimestamp = CantonTimestamp.Epoch.plusSeconds(30)

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1S2M2_Config
      .withNetworkBootstrap { implicit env =>
        new NetworkBootstrapper(S1M1)
      }
      .addConfigTransforms(configTransforms*)
      .withSetup { implicit env =>
        defaultEnvironmentSetup(connectParticipants = false)
      }

  private var fixture: Fixture = _
  private var currentConfig: SynchronizerConnectionConfig = _
  private var successorConfig: SynchronizerConnectionConfig = _

  private def getConfigStore()(implicit
      env: TestConsoleEnvironment
  ): SynchronizerConnectionConfigStore =
    env.participant1.underlying.value.sync.synchronizerConnectionConfigStore

  private def getSynchronizerStatuses()(implicit
      env: TestConsoleEnvironment
  ): Map[Option[PhysicalSynchronizerId], Status] =
    getConfigStore()
      .getAll()
      .map(c => c.configuredPsid.toOption -> c.status)
      .toMap

  private def storedConfig(psid: PhysicalSynchronizerId)(implicit
      env: TestConsoleEnvironment
  ): SynchronizerConnectionConfig =
    SynchronizerConnectionConfig.fromInternal(getConfigStore().get(psid).value.config)

  private def assertListConnectedSynchronizers(
      psid: PhysicalSynchronizerId,
      expectedSequencer: LocalSequencerReference,
  )(implicit env: TestConsoleEnvironment): Unit = {
    import env.*

    val result = participant1.synchronizers.list_connected().loneElement
    result.synchronizerAlias shouldBe daName
    result.physicalSynchronizerId shouldBe psid

    val connections = result.sequencerConnections.value
    connections shouldBe storedConfig(psid).sequencerConnections
    connections.aliasToConnection.values.flatMap(_.sequencerId).toSet shouldBe Set(
      expectedSequencer.id
    )
  }

  "Synchronizer connectivity service" should {
    "prepare scenario" in { implicit env =>
      import env.*

      fixture = fixtureWithDefaults()
      currentConfig = SynchronizerConnectionConfig(
        synchronizerAlias = daName,
        sequencerConnections = sequencer1,
        synchronizerId = Some(fixture.currentPsid),
      )

      participant1.synchronizers.connect_by_config(defaultSynchronizerConnectionConfig())
      participant1.health.ping(participant1)
      performSynchronizerNodesLsu(fixture)

      eventually() {
        getSynchronizerStatuses() shouldBe Map(
          fixture.currentPsid.some -> Active,
          fixture.newPsid.some -> LsuTarget,
        )
      }

      successorConfig = SynchronizerConnectionConfig.fromInternal(
        getConfigStore().get(fixture.newPsid).value.config
      )
    }

    "list the sequencer connections of the current synchronizer before LSU" in { implicit env =>
      import env.*

      // Both configs are stored under the same alias, with different sequencer connections
      storedConfig(fixture.currentPsid).synchronizerAlias shouldBe daName
      storedConfig(fixture.newPsid).synchronizerAlias shouldBe daName
      storedConfig(fixture.currentPsid).sequencerConnections should not be
        storedConfig(fixture.newPsid).sequencerConnections

      assertListConnectedSynchronizers(fixture.currentPsid, sequencer1)
    }

    "not allow registering synchronizers during LSU" in { implicit env =>
      import env.*

      // Simulate LSU that crashes in the middle (successor is not yet active)
      getConfigStore()
        .setStatus(
          daName,
          KnownPhysicalSynchronizerId(fixture.currentPsid),
          expectedStatuses = NonEmpty(Set, Active: Status),
          newStatus = LsuSource,
        )
        .futureValueUS
        .value

      getSynchronizerStatuses() shouldBe Map(
        fixture.currentPsid.some -> LsuSource,
        fixture.newPsid.some -> LsuTarget,
      )

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant1.synchronizers.register_by_config(currentConfig),
        _.errorMessage should (include(
          s"The synchronizer with alias $daName cannot be registered: The operation is not allowed when an LSU is ongoing. Found LSU from ${fixture.currentPsid} to ${fixture.newPsid}."
        )),
      )

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant1.synchronizers.register_by_config(successorConfig),
        _.errorMessage should (include(
          s"The synchronizer with alias $daName cannot be registered: The operation is not allowed when an LSU is ongoing. Found LSU from ${fixture.currentPsid} to ${fixture.newPsid}."
        )),
      )

      getSynchronizerStatuses() shouldBe Map(
        fixture.currentPsid.some -> LsuSource,
        fixture.newPsid.some -> LsuTarget,
      )

      // Reset to sane state
      getConfigStore()
        .setStatus(
          daName,
          KnownPhysicalSynchronizerId(fixture.currentPsid),
          expectedStatuses = NonEmpty(Set, LsuSource: Status),
          newStatus = Active,
        )
        .futureValueUS
        .value
    }

    "Do LSU" in { implicit env =>
      import env.*

      environment.simClock.foreach(_.advanceTo(upgradeTime.immediateSuccessor))
      transferTraffic()

      eventually() {
        environment.simClock.foreach(_.advance(Duration.ofSeconds(1)))
        participant1.synchronizers.is_connected(fixture.newPsid) shouldBe true
        participant1.synchronizers.is_connected(fixture.currentPsid) shouldBe false
      }

      waitForTargetTimeOnSequencer(sequencer2, upgradeTime.immediateSuccessor, logger)
      participant1.health.ping(participant1)
    }

    "list the sequencer connections of the successor synchronizer after LSU" in { implicit env =>
      import env.*

      // The config of the old synchronizer is still stored under the same alias
      getConfigStore().get(fixture.currentPsid).value.config.synchronizerAlias shouldBe daName

      assertListConnectedSynchronizers(fixture.newPsid, sequencer2)
    }
  }
}
