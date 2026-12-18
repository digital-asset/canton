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
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{Confirmation, Submission}
import com.digitalasset.canton.topology.{Party, PartyKind}
import org.slf4j.event.Level

import scala.concurrent.duration.*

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
        // A party that isn't local to the old node: in the namespace of the new node. It must be
        // local to the new node: the implicit PartyKind is External in the external_parties_test
        // job.
        other = newNode.parties.testing
          .enable("Other", synchronizeParticipants = Seq(oldNode))(PartyKind.Local)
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
        // Let the onboarding flag clear quickly
        setDecisionTimeouts(3)
      }

  private var alice: Party = _
  private var bob: Party = _
  private var other: Party = _

  /** A local party of the old node, with a contract. The kind is pinned: the implicit PartyKind is
    * External in the external_parties_test job, and an external party is not in the namespace of
    * the old node.
    */
  private def localParty(name: String)(implicit env: TestConsoleEnvironment): Party = {
    val party = oldNode.parties.testing
      .enable(name, synchronizeParticipants = Seq(newNode))(PartyKind.Local)
    party.partyId.uid.namespace shouldBe oldNode.namespace
    createCycleContract(oldNode, party, s"asset-$name").discard
    party
  }

  private def replicateAll()(implicit env: TestConsoleEnvironment): Either[String, Unit] =
    replicateLocalParties(Seq.empty, "ALL_LOCAL_PARTIES" -> "yes")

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
    (replicationDir / s"${fileNameOf(party)}.acs.gz").createDirectories().discard

  private def assertHostedOnlyOnOld(party: Party)(implicit env: TestConsoleEnvironment) =
    hosting(party) shouldBe Set(oldNode.id -> Submission)

  "Replicating local parties with the script" should {

    "refuse to run without a confirmed backup of the new node" in { implicit env =>
      errorOf(replicateLocalParties(Seq(alice), "NEW_NODE_BACKED_UP" -> "no")) should include(
        "NEW_NODE_BACKED_UP"
      )
      assertHostedOnlyOnOld(alice)
    }

    "refuse the same node as old and new node" in { implicit env =>
      errorOf(replicateLocalParties(Seq(alice), "NEW_NODE" -> oldNode.name)) should include(
        "must be different"
      )
      assertHostedOnlyOnOld(alice)
    }

    "refuse a list without a party" in { implicit env =>
      errorOf(replicateLocalParties(Seq.empty, "PARTIES" -> " , ")) should include("no party")
    }

    "refuse to be given both a list of parties and all the local parties, or neither" in {
      implicit env =>
        errorOf(replicateLocalParties(Seq(alice), "ALL_LOCAL_PARTIES" -> "yes")) should include(
          "exactly one of"
        )
        errorOf(replicateLocalParties(Seq.empty)) should include("PARTIES or ALL_LOCAL_PARTIES")
        errorOf(replicateLocalParties(Seq.empty, "ALL_LOCAL_PARTIES" -> "true")) should include(
          "must be \"yes\""
        )
        assertHostedOnlyOnOld(alice)
    }

    "host a local party with Confirmation, with its contracts" in { implicit env =>
      replicateLocalParties(Seq(alice)) shouldBe Right(())

      assertReplicated(alice)
      cycleIds(newNode, alice) should have size 1
      // The snapshot holds contract data: it doesn't stay
      replicationDir.list.toSeq shouldBe empty
      // The new node is connected and works
      newNode.synchronizers.list_connected().map(_.synchronizerAlias) should contain(env.daName)
      newNode.health.ping(oldNode.id)
      manualConnect shouldBe false
    }

    "refuse the list when a party of it is already replicated, and do nothing" in { implicit env =>
      errorOf(replicateLocalParties(Seq(bob, alice))) should include(
        s"is already replicated to ${newNode.name}"
      )
      assertHostedOnlyOnOld(bob)
      // The refusal comes before the settings are changed
      manualConnect shouldBe false
    }

    "refuse a clearance timeout that is not a number of seconds from 1 to 86400" in {
      implicit env =>
        Seq("-1", "0", "86401", "ten").foreach { timeout =>
          errorOf(
            replicateLocalParties(Seq(bob), "CLEARANCE_TIMEOUT_SECONDS" -> timeout)
          ) should include(
            "must be a number of seconds from 1 to 86400"
          )
        }
        assertHostedOnlyOnOld(bob)
    }

    "refuse a party in the namespace of the old node that it doesn't host" in { implicit env =>
      val ghost = s"Ghost::${oldNode.namespace.toProtoPrimitive}"
      errorOf(replicateLocalParties(Seq.empty, "PARTIES" -> ghost)) should include(
        "is not hosted on"
      )
      manualConnect shouldBe false
    }

    "refuse a list without a local party" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        errorOf(replicateLocalParties(Seq(other))) should include("None of the parties is local"),
        (entries: Seq[LogEntry]) =>
          entries
            .map(_.warningMessage)
            .exists(m => m.contains("is not a local party") && m.contains("skipped")) shouldBe true,
      )
    }

    "warn about a party that isn't local, skip it, and replicate the others" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        replicateLocalParties(Seq(bob, other)) shouldBe Right(()),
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
          replicateLocalParties(Seq(erin, erin)) shouldBe Right(())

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

    "leave pruning and auto-reconnect off and refuse the party when a run fails after the ACS import" in {
      implicit env =>
        val carol = localParty("Carol")
        oldNode.pruning.set_participant_schedule(
          "0 0 20 * * ?",
          config.PositiveDurationSeconds.ofHours(2),
          config.PositiveDurationSeconds.ofDays(30),
        )
        try {
          // The clearance of the onboarding flag can't be immediate: with the shortest timeout, the run fails after the
          // import. The new node can clear the flag only some time after its onboarding, which these timeouts set
          setDecisionTimeouts(30)
          val failure = loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            errorOf(replicateLocalParties(Seq(carol), "CLEARANCE_TIMEOUT_SECONDS" -> "1")),
            (entries: Seq[LogEntry]) => {
              val errors = entries.map(_.errorMessage)
              errors.exists(_.contains("The ACS of Carol::")) shouldBe true
              errors.exists(_.contains("is imported on")) shouldBe true
              // Everything is imported: what is left is the clearance of the flag
              errors.exists(m =>
                m.contains("clear the onboarding flag") && m.contains("target ledger end ")
              ) shouldBe
                true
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
          // Nor the auto-reconnect
          manualConnect shouldBe true
          // Before or after the clearance in the background, carol isn't replicated again
          errorOf(replicateLocalParties(Seq(carol))) should include("is already")
        } finally {
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
          oldNode.pruning.clear_schedule()
          setDecisionTimeouts(3)
        }
        eventually(3.minutes)(
          currentPtp(carol).item.participants.exists(_.onboarding) shouldBe false
        )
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
            replicateLocalParties(Seq(dave)).isLeft shouldBe true,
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

    "tell what to do for the party whose ACS is not imported, after another one was imported" in {
      implicit env =>
        val first = localParty("Ivy")
        val second = localParty("Jack")
        blockSnapshot(second)
        try {
          loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            replicateLocalParties(Seq(first, second)).isLeft shouldBe true,
            (entries: Seq[LogEntry]) => {
              val errors = entries.map(_.errorMessage)
              errors.exists(m =>
                m.contains("ACS of Ivy::") && m.contains("is imported on")
              ) shouldBe
                true
              // What to do by hand is for the party that is not imported only
              val notImported =
                errors
                  .flatMap(_.split("If the ACS of ").drop(1))
                  .map(_.split(" is not imported").head)
              notImported.exists(_.contains("Jack::")) shouldBe true
              notImported.exists(_.contains("Ivy::")) shouldBe false
              errors.exists(_.contains("beginOffsetExclusive=")) shouldBe true
            },
          )
          // One disconnection for both: the new node is still disconnected when the second party fails
          newNode.synchronizers.list_connected() shouldBe empty
          // The flag of the first party is not cleared either, as it would be with one disconnection per party
          oldNode.topology.party_to_participant_mappings
            .list(env.daId, filterParty = first.filterString)
            .loneElement
            .item
            .participants
            .exists(h => h.participantId == newNode.id && h.onboarding) shouldBe true
          // The ACS of the first party is imported, the one of the second is not
          cycleIds(newNode, first) shouldBe cycleIds(oldNode, first)
          cycleIds(newNode, first) should not be empty
          cycleIds(newNode, second) shouldBe empty
        } finally {
          newNode.synchronizers.reconnect(env.daName)
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
        }
    }

    "not replicate the admin party of the old node" in { implicit env =>
      loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
        errorOf(
          replicateLocalParties(Seq.empty, "PARTIES" -> oldNode.id.adminParty.toProtoPrimitive)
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
      try errorOf(replicateLocalParties(Seq(hank))) should include("is not connected")
      finally newNode.synchronizers.reconnect(env.daName)
      assertHostedOnlyOnOld(hank)
    }
  }
}
