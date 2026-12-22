// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import com.digitalasset.canton.config
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.plugins.UseH2
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.digitalasset.canton.topology.Party
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{Confirmation, Submission}
import org.slf4j.event.Level

/** Hosts local parties of the old node (`participant1`), those of its namespace, on the new node
  * (`participant2`) with `replicate-local-parties.canton`.
  *
  * This is the first step of a migration: the new node confirms for a local party, as in the
  * documented procedure, and its permission goes up to Submission in a later step.
  */
final class SecureNodeMigrationReplicatePartiesIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {

  registerPlugin(new UseH2(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      .addConfigTransform(ConfigTransforms.enableInteractiveSubmissionTransforms)
      .withSetup { implicit env =>
        import env.*
        participants.local.synchronizers.connect_local(sequencer1, daName)
        participants.local.dars.upload(CantonExamplesPath)
        alice = localParty("Alice")
        bob = localParty("Bob")
        // A party that isn't local to the old node: in the namespace of the new node
        other = newNode.parties.testing.enable("Other", synchronizeParticipants = Seq(oldNode))
        // which the old node hosts as well
        Seq(newNode, oldNode).foreach(
          _.topology.party_to_participant_mappings.propose_delta(
            party = other,
            adds = Seq(oldNode.id -> Submission),
            store = daId,
          )
        )
        eventually()(
          hosting(other) shouldBe Set(newNode.id -> Submission, oldNode.id -> Submission)
        )
        // Let the onboarding flag clear quickly, which depends on these timeouts, and on the reconciliation interval
        // (so don't make it long, as the other tests of party replication do to avoid ACS commitment mismatches)
        sequencer1.topology.synchronizer_parameters.propose_update(
          daId,
          _.update(
            confirmationResponseTimeout = config.NonNegativeFiniteDuration.ofSeconds(3),
            mediatorReactionTimeout = config.NonNegativeFiniteDuration.ofSeconds(3),
          ),
        )
      }

  private var alice: Party = _
  private var bob: Party = _
  private var other: Party = _
  private def workDir = tmpDir / "replication"

  private def hosting(party: Party)(implicit env: TestConsoleEnvironment) =
    currentPtp(party).item.participants.map(h => h.participantId -> h.permission).toSet

  /** A local party of the old node, with a contract */
  private def localParty(name: String)(implicit env: TestConsoleEnvironment): Party = {
    val party = oldNode.parties.testing.enable(name, synchronizeParticipants = Seq(newNode))
    party.partyId.uid.namespace shouldBe oldNode.namespace
    createCycleContract(oldNode, party, s"asset-$name").discard
    party
  }

  private def replicate(parties: Seq[Party], overrides: (String, String)*)(implicit
      env: TestConsoleEnvironment
  ): Either[String, Unit] = {
    val vars = Map(
      "OLD_NODE" -> oldNode.name,
      "NEW_NODE" -> newNode.name,
      "SYNCHRONIZER_ALIAS" -> env.daName.unwrap,
      "NEW_NODE_BACKED_UP" -> "yes",
      "WORK_DIR" -> workDir.pathAsString,
      "PARTIES" -> parties.map(_.toProtoPrimitive).mkString(","),
    ) ++ overrides
    runConsoleScript("replicate-local-parties.canton", vars.toSeq*).left.map(_.toString)
  }

  private def replicateAll()(implicit env: TestConsoleEnvironment): Either[String, Unit] =
    replicate(Seq.empty, "ALL_LOCAL_PARTIES" -> "yes")

  private def manualConnect(implicit env: TestConsoleEnvironment): Boolean =
    newNode.synchronizers.config(env.daName).value.manualConnect

  private def errorOf(result: Either[String, Unit]): String =
    result.swap.getOrElse(fail("The script was expected to fail, and it succeeded"))

  private def assertReplicated(party: Party)(implicit env: TestConsoleEnvironment): Unit = {
    hosting(party) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
    currentPtp(party).item.participants.exists(_.onboarding) shouldBe false
    cycleIds(newNode, party) shouldBe cycleIds(oldNode, party)
  }

  /** Makes the export of the party fail after the old node authorized the hosting: the path of its
    * snapshot in the script (`snapshotOf`) is a directory
    */
  private def blockSnapshot(party: Party): Unit =
    (workDir / s"${party.toProtoPrimitive.replace("::", "__")}.acs.gz").createDirectories().discard

  private def assertHostedOnlyOnOld(party: Party)(implicit env: TestConsoleEnvironment) =
    hosting(party) shouldBe Set(oldNode.id -> Submission)

  "Replicating local parties with the script" should {

    "refuse to run without a confirmed backup of the new node" in { implicit env =>
      errorOf(replicate(Seq(alice), "NEW_NODE_BACKED_UP" -> "no")) should include(
        "NEW_NODE_BACKED_UP"
      )
      assertHostedOnlyOnOld(alice)
    }

    "refuse the same node as old and new node" in { implicit env =>
      errorOf(replicate(Seq(alice), "NEW_NODE" -> oldNode.name)) should include(
        "must be different"
      )
      assertHostedOnlyOnOld(alice)
    }

    "refuse a list without a party" in { implicit env =>
      errorOf(replicate(Seq.empty, "PARTIES" -> " , ")) should include("no party")
    }

    "refuse to be given both a list of parties and all the local parties, or neither" in {
      implicit env =>
        errorOf(replicate(Seq(alice), "ALL_LOCAL_PARTIES" -> "yes")) should include(
          "exactly one of"
        )
        errorOf(replicate(Seq.empty)) should include("PARTIES or ALL_LOCAL_PARTIES")
        errorOf(replicate(Seq.empty, "ALL_LOCAL_PARTIES" -> "true")) should include(
          "must be \"yes\""
        )
        assertHostedOnlyOnOld(alice)
    }

    "host a local party with Confirmation, with its contracts" in { implicit env =>
      replicate(Seq(alice)) shouldBe Right(())

      assertReplicated(alice)
      cycleIds(newNode, alice) should have size 1
      // The snapshot holds contract data: it doesn't stay
      workDir.list.toSeq shouldBe empty
      // The new node is connected and works
      newNode.synchronizers.list_connected().map(_.synchronizerAlias) should contain(env.daName)
      newNode.health.ping(oldNode.id)
      manualConnect shouldBe false
    }

    "refuse the list when a party of it is already replicated, and do nothing" in { implicit env =>
      errorOf(replicate(Seq(bob, alice))) should include(
        s"is already replicated to ${newNode.name}"
      )
      assertHostedOnlyOnOld(bob)
      // The refusal comes before the settings are changed
      manualConnect shouldBe false
    }

    "refuse a clearance timeout that is not a number of seconds from 0 to 86400" in {
      implicit env =>
        Seq("-1", "86401", "ten").foreach { timeout =>
          errorOf(replicate(Seq(bob), "CLEARANCE_TIMEOUT_SECONDS" -> timeout)) should include(
            "must be a number of seconds from 0 to 86400"
          )
        }
        assertHostedOnlyOnOld(bob)
    }

    "refuse a party in the namespace of the old node that it doesn't host" in { implicit env =>
      val ghost = s"Ghost::${oldNode.namespace.toProtoPrimitive}"
      errorOf(replicate(Seq.empty, "PARTIES" -> ghost)) should include("is not hosted on")
      manualConnect shouldBe false
    }

    "refuse a list without a local party" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        errorOf(replicate(Seq(other))) should include("None of the parties is local"),
        (entries: Seq[LogEntry]) =>
          entries
            .map(_.warningMessage)
            .exists(m => m.contains("is not a local party") && m.contains("skipped")) shouldBe true,
      )
    }

    "warn about a party that isn't local, skip it, and replicate the others" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        replicate(Seq(bob, other)) shouldBe Right(()),
        (entries: Seq[LogEntry]) =>
          entries
            .map(_.warningMessage)
            .exists(m => m.contains("is not a local party") && m.contains("skipped")) shouldBe true,
      )
      assertReplicated(bob)
      // Nothing was done for `other`
      hosting(other) shouldBe Set(newNode.id -> Submission, oldNode.id -> Submission)
    }

    "replicate once a party that is listed twice, and put back the settings it turned off" in {
      implicit env =>
        // Auto-reconnect is off before the run, and stays off. The schedule is on, and comes back
        newNode.synchronizers.modify(env.daName, _.copy(manualConnect = true))
        oldNode.pruning.set_participant_schedule(
          "0 0 20 * * ?",
          config.PositiveDurationSeconds.ofHours(2),
          config.PositiveDurationSeconds.ofDays(30),
          pruneInternallyOnly = true,
        )
        val schedule = oldNode.pruning.get_participant_schedule()
        val erin = localParty("Erin")
        try {
          replicate(Seq(erin, erin)) shouldBe Right(())

          assertReplicated(erin)
          newNode.health.ping(oldNode.id)
          manualConnect shouldBe true
          oldNode.pruning.get_participant_schedule() shouldBe schedule
          schedule.map(_.pruneInternallyOnly) shouldBe Some(true)
        } finally {
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
          oldNode.pruning.clear_schedule()
        }
    }

    "replicate all the local parties that the new node doesn't host, and no other" in {
      implicit env =>
        // Alice, Bob and Erin are replicated by the tests before this one, which has to run before the
        // tests that leave a local party half done (Carol, Dave), as they are created in those tests.
        // Remove Other from the new node, so that only the namespace check keeps ALL_LOCAL_PARTIES from
        // replicating it: it is hosted by the old node, but is not local
        newNode.topology.party_to_participant_mappings.propose_delta(
          party = other,
          removes = Seq(newNode.id),
          store = env.daId,
        )
        eventually()(hosting(other) shouldBe Set(oldNode.id -> Submission))
        val frank = localParty("Frank")
        val gina = localParty("Gina")

        replicateAll() shouldBe Right(())

        Seq(frank, gina).foreach { party =>
          assertReplicated(party)
        }
        hosting(other) shouldBe Set(oldNode.id -> Submission)
        manualConnect shouldBe false

        // Nothing is left
        errorOf(replicateAll()) should include("no local party")
    }

    "leave the settings off and refuse the party when a run fails after the ACS import" in {
      implicit env =>
        val carol = localParty("Carol")
        oldNode.pruning.set_participant_schedule(
          "0 0 20 * * ?",
          config.PositiveDurationSeconds.ofHours(2),
          config.PositiveDurationSeconds.ofDays(30),
        )
        try {
          // The clearance of the onboarding flag can't be immediate: the run fails after the import
          val failure = loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            errorOf(replicate(Seq(carol), "CLEARANCE_TIMEOUT_SECONDS" -> "0")),
            (entries: Seq[LogEntry]) => {
              val errors = entries.map(_.errorMessage)
              // The log shortens the party id
              errors.exists(_.contains("The ACS of Carol::")) shouldBe true
              errors.exists(_.contains("is imported on")) shouldBe true
              errors.exists(_.contains("manualConnect = false")) shouldBe true
              // Pasteable in a console, where `config` is not a name
              errors.exists(m =>
                m.contains("set_participant_schedule") && m.contains(
                  " PositiveDurationSeconds.ofSeconds("
                )
              ) shouldBe true
            },
          )
          failure should include("is not cleared within")
          // The script turned the pruning off, and doesn't restore it
          oldNode.pruning.get_participant_schedule() shouldBe None
          // The script turned it off, and doesn't restore it
          manualConnect shouldBe true
          // Before or after the clearance in the background, carol isn't replicated again
          errorOf(replicate(Seq(carol))) should include("is already")
        } finally {
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
          oldNode.pruning.clear_schedule()
        }
        eventually()(currentPtp(carol).item.participants.exists(_.onboarding) shouldBe false)
        cycleIds(newNode, carol) shouldBe cycleIds(oldNode, carol)
    }

    "show the new node the contracts that are created after the replication" in { implicit env =>
      Seq(alice, bob).foreach { party =>
        createCycleContract(oldNode, party, s"after-${party.partyId.identifier}").discard
        eventually()(cycleIds(newNode, party) should have size 2)
      }
    }

    "tell how to finish by hand when a console command fails before the ACS is imported" in {
      implicit env =>
        val dave = localParty("Dave")
        blockSnapshot(dave)
        try {
          loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            replicate(Seq(dave)).isLeft shouldBe true,
            (entries: Seq[LogEntry]) => {
              val errors = entries.map(_.errorMessage)
              errors.exists(m =>
                m.contains("ACS of Dave::") && m.contains("is not imported") &&
                  m.contains("beginOffsetExclusive=")
              ) shouldBe true
              errors.exists(_.contains("manualConnect = false")) shouldBe true
            },
          )
          manualConnect shouldBe true
          // The all local parties mode refuses dave, who is onboarding
          errorOf(replicateAll()) should include("still onboarding")
        } finally {
          // dave stays onboarding, with no ACS: only the connection of the next tests is put back
          newNode.synchronizers.reconnect(env.daName)
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
        }
    }

    "tell what to do for the party that fails after another one was replicated" in { implicit env =>
      val first = localParty("Ivy")
      val second = localParty("Jack")
      blockSnapshot(second)
      try {
        loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
          replicate(Seq(first, second)).isLeft shouldBe true,
          (entries: Seq[LogEntry]) => {
            val errors = entries.map(_.errorMessage)
            // The progress of the first party doesn't leak into the hint of the second
            errors.exists(m =>
              m.contains("ACS of Jack::") && m.contains("is not imported")
            ) shouldBe true
            errors.exists(_.contains("is imported on")) shouldBe false
          },
        )
        assertReplicated(first)
      } finally {
        newNode.synchronizers.reconnect(env.daName)
        newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
      }
    }

    "not replicate the admin party of the old node" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        errorOf(
          replicate(Seq.empty, "PARTIES" -> oldNode.id.adminParty.toProtoPrimitive)
        ) should include("None of the parties is local"),
        (entries: Seq[LogEntry]) => {
          val warnings = entries.map(_.warningMessage)
          // The progress of the first party doesn't leak into the hint of the second
          warnings.exists(m => m.contains("skipped")) shouldBe true
          warnings.exists(_.contains("is imported on")) shouldBe false
        },
      )
    }

    "refuse to run while the new node is not connected to the synchronizer" in { implicit env =>
      // Last: hank stays unreplicated, which the all local parties mode would pick up
      val hank = localParty("Hank")
      newNode.synchronizers.disconnect(env.daName)
      try errorOf(replicate(Seq(hank))) should include("is not connected")
      finally newNode.synchronizers.reconnect(env.daName)
      assertHostedOnlyOnOld(hank)
    }
  }
}
