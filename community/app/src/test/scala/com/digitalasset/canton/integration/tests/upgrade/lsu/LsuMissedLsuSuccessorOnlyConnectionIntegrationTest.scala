// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.upgrade.lsu

import com.digitalasset.canton.admin.api.client.data.SynchronizerPredecessor
import com.digitalasset.canton.console.{
  CommandFailure,
  InstanceReference,
  LocalParticipantReference,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.error.LsuError
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.EnvironmentDefinition.S1M1
import com.digitalasset.canton.integration.bootstrap.NetworkBootstrapper
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.upgrade.lsu.LogicalUpgradeUtils.SynchronizerNodes
import com.digitalasset.canton.integration.tests.upgrade.lsu.LsuBase.Fixture
import com.digitalasset.canton.integration.util.TestUtils.waitForTargetTimeOnSequencer
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.admin.data.LsuForceFlag
import com.digitalasset.canton.participant.store.SynchronizerConnectivityStatusStore
import com.digitalasset.canton.participant.synchronizer.SynchronizerRegistryError.HandshakeErrors.{
  SynchronizerIdMismatch,
  SynchronizerUpgradeMissed,
}
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreId
import com.digitalasset.canton.util.ResourceUtil
import com.digitalasset.canton.version.ProtocolVersion

import java.time.Duration
import scala.annotation.nowarn

/*
 * Regression test for https://github.com/DACH-NY/canton/issues/38671.
 *
 * Scenario:
 *   - Both participants follow a first upgrade.
 *   - Participant 2 is disconnected and misses the announcement of a second upgrade.
 *   - Its connection is pointed at the successor's sequencers without a synchronizer ID, as Splice
 *     does with a fixed sequencer URL.
 *   - Before the fix, the participant created successor state with the wrong predecessor. Now the
 *     handshake fails with SYNCHRONIZER_UPGRADE_MISSED and leaves no state for the successor.
 *   - Since participant 2 was disconnected before the announcement, it then upgrades through the
 *     predecessor's sequencers.
 *
 * The test also checks that a participant refuses a connection to its predecessor's sequencers, and
 * that a late LSU is refused over leftover successor state.
 */
@nowarn("msg=dead code")
final class LsuMissedLsuSuccessorOnlyConnectionIntegrationTest extends LsuBase {
  override protected def testName: String = "lsu-missed-lsu-successor-only-connection"

  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2"), Set("sequencer3")),
    )
  )
  registerPlugin(new UsePostgres(loggerFactory))

  override protected lazy val newOldSequencers: Map[String, String] =
    throw new IllegalAccessException("Use fixtures instead")
  override protected lazy val newOldMediators: Map[String, String] =
    throw new IllegalAccessException("Use fixtures instead")

  private lazy val upgradeTime1: CantonTimestamp = CantonTimestamp.Epoch.plusSeconds(30)
  private lazy val upgradeTime2: CantonTimestamp = CantonTimestamp.Epoch.plusSeconds(90)

  override protected lazy val upgradeTime: CantonTimestamp = throw new IllegalAccessException(
    "Use upgradeTime1 and upgradeTime2 instead"
  )

  override protected def configTransforms: Seq[ConfigTransform] =
    lsuNodeConfigTransforms(Set("sequencer2", "sequencer3", "mediator2", "mediator3"))

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      .buildBaseEnvironmentDefinition(
        numParticipants = 2,
        numSequencers = 3,
        numMediators = 3,
      )
      .withManualStart
      .withNetworkBootstrap { implicit env =>
        new NetworkBootstrapper(S1M1)
      }
      .addConfigTransforms(configTransforms*)
      .withSetup { implicit env =>
        import env.*

        participants.local.start()
        participants.all.synchronizers.connect(defaultSynchronizerConnectionConfig())
        setDefaultsDynamicSynchronizerParameters(daId, synchronizerOwners1)
        participant1.health.ping(participant2)
      }

  private def persistentState(p: LocalParticipantReference) =
    p.underlying.value.sync.syncPersistentStateManager

  private def storePredecessor(p: LocalParticipantReference, psid: PhysicalSynchronizerId) =
    persistentState(p).get(psid).value.topologyStore.predecessor

  private def activePsids(p: LocalParticipantReference): Seq[Option[PhysicalSynchronizerId]] =
    p.synchronizers.list_registered().map(_._2.toOption)

  private def registeredPredecessor(
      p: LocalParticipantReference,
      psid: PhysicalSynchronizerId,
  ): Option[SynchronizerPredecessor] =
    p.synchronizers
      .list_all_registered()
      .find(_.psid.toOption.contains(psid))
      .flatMap(_.predecessor)

  private def synchronizerStores(p: LocalParticipantReference) =
    p.topology.stores.list().collect { case s: TopologyStoreId.Synchronizer => s.id }

  "A participant" should {
    "refuse a connection to another serial, recover from a missed LSU through the predecessor's sequencers, and refuse a late LSU over leftover successor state (#38671)" in {
      implicit env =>
        import env.*

        val fixture1 = Fixture(
          currentPsid = daId,
          upgradeTime = upgradeTime1,
          oldSynchronizerNodes = SynchronizerNodes(Seq(sequencer1), Seq(mediator1)),
          newSynchronizerNodes = SynchronizerNodes(Seq(sequencer2), Seq(mediator2)),
          newOldNodesResolution = Map("sequencer2" -> "sequencer1", "mediator2" -> "mediator1"),
          oldSynchronizerOwners = Set[InstanceReference](sequencer1, mediator1),
          newPV = ProtocolVersion.dev,
          newSerial = daId.serial.increment.value.toNonNegative,
        )

        val fixture2 = Fixture(
          currentPsid = fixture1.newPsid,
          upgradeTime = upgradeTime2,
          oldSynchronizerNodes = fixture1.newSynchronizerNodes,
          newSynchronizerNodes = SynchronizerNodes(Seq(sequencer3), Seq(mediator3)),
          newOldNodesResolution = Map("sequencer3" -> "sequencer2", "mediator3" -> "mediator2"),
          oldSynchronizerOwners = Set[InstanceReference](sequencer2, mediator2),
          newPV = ProtocolVersion.dev,
          newSerial = fixture1.newSerial.increment.value.toNonNegative,
        )

        // LSU1: both participants upgrade on time
        fixture1.newSynchronizerNodes.all.start()
        performSynchronizerNodesLsu(fixture1)
        environment.simClock.value.advanceTo(fixture1.upgradeTime.immediateSuccessor)
        transferTraffic(Some(fixture1))
        eventually() {
          environment.simClock.value.advance(Duration.ofSeconds(1))
          participants.all.forall(_.synchronizers.is_connected(fixture1.newPsid)) shouldBe true
        }
        fixture1.oldSynchronizerNodes.all.stop()
        waitForTargetTimeOnSequencer(sequencer2, environment.clock.now, logger)

        // Disconnect participant 2 so it misses the second upgrade announcement.
        participant2.synchronizers.disconnect_all()

        fixture2.newSynchronizerNodes.all.start()
        performSynchronizerNodesLsu(fixture2)
        environment.simClock.value.advanceTo(fixture2.upgradeTime.immediateSuccessor)
        transferTraffic(Some(fixture2))
        eventually() {
          environment.simClock.value.advance(Duration.ofSeconds(1))
          participant1.synchronizers.is_connected(fixture2.newPsid) shouldBe true
        }

        // Participant 1 has upgraded, but the predecessor's sequencer is still running.
        participant1.synchronizers.disconnect(daName)
        participant1.synchronizers.modify(
          daName,
          _.copy(sequencerConnections = sequencer2, synchronizerId = None),
        )
        loggerFactory.assertThrowsAndLogsSeq[CommandFailure](
          participant1.synchronizers.reconnect(daName, retry = false),
          forAtLeast(1, _) { entry =>
            entry.message should include(SynchronizerIdMismatch.id)
            entry.message should include(s"'expected=>${fixture2.newPsid}'")
            entry.message should include(s"'observed=>${fixture2.currentPsid}'")
          },
        )
        participant1.synchronizers.is_connected(fixture2.currentPsid) shouldBe false
        participant1.synchronizers.is_connected(fixture2.newPsid) shouldBe false
        activePsids(participant1) shouldBe Seq(Some(fixture2.newPsid))
        storePredecessor(
          participant1,
          fixture2.currentPsid,
        ).value.psid shouldBe fixture1.currentPsid

        participant1.synchronizers.modify(daName, _.copy(sequencerConnections = sequencer3))
        participant1.synchronizers.reconnect(daName)
        eventually() {
          environment.simClock.value.advance(Duration.ofSeconds(1))
          participant1.synchronizers.is_connected(fixture2.newPsid) shouldBe true
        }

        // Splice leaves the synchronizer ID unset when it uses `domains.global.url`.
        participant2.synchronizers.modify(
          daName,
          _.copy(sequencerConnections = sequencer3, synchronizerId = None),
        )
        loggerFactory.assertThrowsAndLogsSeq[CommandFailure](
          participant2.synchronizers.reconnect(daName, retry = true),
          forAtLeast(1, _)(
            _.shouldBeCantonError(
              SynchronizerUpgradeMissed,
              messageAssertion = message => {
                message should include(daName.toString)
                message should include(fixture2.currentPsid.toString)
                message should include(fixture2.newPsid.toString)
              },
            )
          ),
        )

        participant2.synchronizers.is_connected(fixture2.currentPsid) shouldBe false
        participant2.synchronizers.is_connected(fixture2.newPsid) shouldBe false
        participant2.synchronizers.config(fixture2.newPsid) shouldBe empty
        activePsids(participant2) shouldBe Seq(Some(fixture2.currentPsid))
        persistentState(participant2).get(fixture2.newPsid) shouldBe empty
        synchronizerStores(participant2) should not contain Right(fixture2.newPsid)
        persistentState(participant2).latestKnownPsid(daId.logical) shouldBe Some(
          fixture2.currentPsid
        )
        participant2.underlying.value.sync.aliasManager
          .synchronizerIdsForAlias(daName)
          .value
          .forgetNE should not contain fixture2.newPsid

        participant2.synchronizers.modify(daName, _.copy(sequencerConnections = sequencer2))
        participant2.synchronizers.reconnect(daName)
        eventually() {
          environment.simClock.value.advance(Duration.ofSeconds(1))
          participant2.synchronizers.is_connected(fixture2.newPsid) shouldBe true
        }

        val predecessor = registeredPredecessor(participant2, fixture2.newPsid).value
        predecessor.psid shouldBe fixture2.currentPsid
        predecessor.isLateUpgrade shouldBe false
        storePredecessor(participant2, fixture2.newPsid).value.psid shouldBe fixture2.currentPsid

        fixture2.oldSynchronizerNodes.all.stop()
        waitForTargetTimeOnSequencer(sequencer3, environment.clock.now, logger)
        participant2.health.ping(participant1)

        val successorConfig = participant1.synchronizers
          .config(fixture2.newPsid)
          .value
          .copy(synchronizerId = Some(fixture2.newPsid))

        def assertLateLsuRefused(successor: PhysicalSynchronizerId) = {
          loggerFactory.assertThrowsAndLogsSeq[CommandFailure](
            participant2.repair.perform_late_lsu(
              currentPhysicalSynchronizerId = fixture2.newPsid,
              successorPhysicalSynchronizerId = successor,
              announcedUpgradeTime = fixture2.upgradeTime.plusSeconds(60),
              successorConfig = successorConfig.copy(synchronizerId = Some(successor)),
              // loadedPsid skips a serial, because rowOnlyPsid still has leftover state
              forceFlags = Set(LsuForceFlag.AllowNonConsecutiveSerial),
            ),
            forAtLeast(1, _)(_.message should include(LsuError.LeftoverSuccessorState.id)),
          )
          participant2.synchronizers.config(successor) shouldBe empty
          participant2.synchronizers.is_connected(fixture2.newPsid) shouldBe true
        }
        val staticParameters =
          persistentState(participant2).get(fixture2.newPsid).value.staticSynchronizerParameters

        // After a restart, the guard detects leftover successor state through this row.
        // We use later serials because fixture2.newPsid is already in use.
        val rowOnlyPsid = fixture2.newPsid.incrementSerial.value
        ResourceUtil
          .withResourceM[FutureUnlessShutdown](
            SynchronizerConnectivityStatusStore(
              persistentState(participant2).storage,
              rowOnlyPsid,
              timeouts,
              loggerFactory,
            )
          )(_.setParameters(staticParameters))
          .futureValueUS
        assertLateLsuRefused(rowOnlyPsid)

        // Without a restart, the leftover state is also loaded.
        val loadedPsid = rowOnlyPsid.incrementSerial.value
        persistentState(participant2)
          .lookupOrCreatePersistentState(loadedPsid, staticParameters, predecessor = None)
          .value
          .futureValueUS
          .value
        assertLateLsuRefused(loadedPsid)
    }
  }
}
