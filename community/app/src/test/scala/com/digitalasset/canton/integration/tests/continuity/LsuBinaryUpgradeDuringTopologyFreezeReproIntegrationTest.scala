// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.continuity

import com.digitalasset.canton.SynchronizerAlias
import com.digitalasset.canton.admin.api.client.data.StaticSynchronizerParameters
import com.digitalasset.canton.admin.api.client.data.crypto.{SigningAlgorithmSpec, SigningKeySpec}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{CryptoConfig, DbConfig, StorageConfig}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.UseExternalProcess.ReleasePath
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UseExternalProcess,
  UsePostgres,
}
import com.digitalasset.canton.integration.tests.upgrade.lsu.LogicalUpgradeUtils
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.util.ReleaseUtils
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import monocle.macros.syntax.lens.*

import scala.concurrent.duration.*

/** Regression test for: upgrading a participant's binary during the LSU topology freeze prevents it
  * from reconnecting, since it tries to vet the changed built-in packages (which fails because of
  * the freeze).
  *
  * Deployment:
  *   - initial synchronizer nodes: current, pv=36
  *   - initial participant nodes: 3.6.4, pv=36
  *   - successor synchronizer nodes: main, pv=38
  *
  * Scenario:
  *   - LSU and sequencer successor are announced
  *   - Binary of participant1 is upgraded during the topology freeze
  *   - Binary of participant2 is upgraded after upgrade time
  */
final class LsuBinaryUpgradeDuringTopologyFreezeReproIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with LogicalUpgradeUtils {

  override protected def testName: String = "lsu-binary-upgrade-during-topology-freeze-repro"

  private val oldRelease = ReleaseVersion.tryCreate("3.6.4")
  private val upgradeTimeDelay = 2.minutes
  private val lsuTimeout = 3.minutes

  private val alias: SynchronizerAlias = SynchronizerAlias.tryCreate("synchronizer1")

  registerPlugin(new UsePostgres(loggerFactory))

  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2")),
    )
  )

  private lazy val external =
    new UseExternalProcess(
      loggerFactory,
      externalSequencers = Set("sequencer1"),
      externalMediators = Set("mediator1"),
      externalParticipants = Set("participant1", "participant2"),
      fileNameHint = this.getClass.getSimpleName,
      configTransforms = Seq(
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.storage).modify(enableMigrateAndStart)
        )
      ),
    )
  registerPlugin(external)

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition
      .buildBaseEnvironmentDefinition(
        numParticipants = 2,
        numSequencers = 2,
        numMediators = 2,
      )
      .withManualStart
      .addConfigTransforms(
        ConfigTransforms.disableAutoInit(Set("sequencer2", "mediator2")),
        ConfigTransforms.enableNonStandardConfig,
        _.focus(_.parameters.enableKeyDownload).replace(true),
      )

  private def enableMigrateAndStart(storage: StorageConfig): StorageConfig = storage match {
    case postgres: DbConfig.Postgres => postgres.focus(_.parameters.migrateAndStart).replace(true)
    case other => other
  }

  private def startUsingOldRelease(nodeName: String)(implicit env: TestConsoleEnvironment): Unit = {
    import env.environment.executionContext
    external.start(
      nodeName,
      ReleasePath(ReleaseUtils.retrieve(oldRelease).futureValue),
      failOnUnknownConfigKeys = false,
    )
  }

  private def restartOnCurrentBinary(name: String)(implicit
      env: TestConsoleEnvironment
  ): Unit = {
    external.kill(name, force = false)
    external.startCurrentVersion(name)
    env.rp(name).health.wait_for_initialized()
  }

  private var currentPsid: PhysicalSynchronizerId = _
  private var successorPsid: PhysicalSynchronizerId = _
  private var upgradeTime: CantonTimestamp = _

  "Participant nodes can upgrade their binaries around LSUs" should {
    "Setup using pv=36" in { implicit env =>
      import env.*

      Seq("sequencer1", "mediator1").foreach(external.startCurrentVersion(_))
      Seq("participant1", "participant2").foreach(startUsingOldRelease)

      participants.remote.foreach(_.health.wait_for_initialized())
      remoteSequencer1.health.wait_for_ready_for_initialization()
      remoteMediator1.health.wait_for_ready_for_initialization()

      val psid = bootstrap.synchronizer(
        alias.unwrap,
        sequencers = Seq(remoteSequencer1),
        mediators = Seq(remoteMediator1),
        synchronizerOwners = Seq(remoteSequencer1),
        synchronizerThreshold = PositiveInt.one,
        staticSynchronizerParameters = StaticSynchronizerParameters
          .defaults(CryptoConfig(), ProtocolVersion.v36)
          .focus(_.requiredSigningSpecs.algorithms)
          .modify(_.filterNot(_ == SigningAlgorithmSpec.MlDsa65))
          .focus(_.requiredSigningSpecs.keys)
          .modify(_.filterNot(_ == SigningKeySpec.MlDsa65)),
      )
      currentPsid = psid

      participants.all.synchronizers.connect_local(remoteSequencer1, alias)
      participants.all.foreach(p => p.health.ping(p))
    }

    "announce the upgrade to pv=38" in { implicit env =>
      import env.*

      upgradeTime = CantonTimestamp.now().add(upgradeTimeDelay)
      val successorParameters = StaticSynchronizerParameters.defaults(
        CryptoConfig(),
        ProtocolVersion.v38,
        NonNegativeInt.tryCreate(currentPsid.serial.unwrap + 1),
      )
      successorPsid =
        PhysicalSynchronizerId(currentPsid.logical, successorParameters.toInternal.value)

      remoteSequencer1.topology.lsu.announcement.propose(successorPsid, upgradeTime)
      eventually() {
        participants.all
          .foreach(
            _.topology.lsu.announcement
              .list(store = Some(currentPsid))
              .loneElement
              .item
              .successorSynchronizerId shouldBe successorPsid.opaque
          )
      }

      val exportDirectory = exportNodesData(
        Seq(remoteSequencer1),
        Seq(remoteMediator1),
        successorPsid,
        sequencerLsuStateTsOverride = None,
      )

      sequencer2.start()
      migrateSequencer(
        sequencer2,
        successorParameters,
        exportDirectory,
        remoteSequencer1.name,
        synchronizerId = currentPsid.logical,
      )

      mediator2.start()
      migrateMediator(mediator2, successorPsid, Seq(sequencer2), exportDirectory, "mediator1")

      remoteSequencer1.topology.lsu.sequencer_successors.propose_successor(
        sequencerId = remoteSequencer1.id,
        endpoints = sequencer2.sequencerConnection.endpoints.map(_.toURI(useTls = false)),
        successorSynchronizerId = successorPsid,
      )
    }

    "participant1 can be upgraded during the topology freeze" in { implicit env =>
      import env.*

      restartOnCurrentBinary("participant1")
      remoteParticipant1.synchronizers.reconnect_all()

      CantonTimestamp.now() should be < upgradeTime
    }

    "participant1 performs LSU, not participant2" in { implicit env =>
      import env.*

      eventually(
        timeUntilSuccess = upgradeTimeDelay + lsuTimeout
      ) {
        // P1 perform LSU and connect to successor
        remoteParticipant1.synchronizers.is_connected(successorPsid) shouldBe true

        // P2 cannot perform LSU because successor pv is unsupported
        remoteParticipant2.synchronizers.is_connected(currentPsid) shouldBe true
        remoteParticipant2.synchronizers.is_connected(successorPsid) shouldBe false
      }
    }

    "participant2 performs the LSU after binary upgrade" in { implicit env =>
      import env.*

      restartOnCurrentBinary("participant2")
      remoteParticipant2.synchronizers.reconnect_all()

      eventually() {
        remoteParticipant2.synchronizers.is_connected(successorPsid) shouldBe true
      }
    }
  }
}
