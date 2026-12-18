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
import com.digitalasset.canton.topology.{ExternalParty, Party, PartyKind}
import org.slf4j.event.Level

/** Hosts the external parties of the old node (`participant1`) on the new node (`participant2`)
  * with `replicate-external-parties-propose.canton` and
  * `replicate-external-parties-complete.canton`: their keys sign the hosting offline, in between.
  */
final class SecureNodeMigrationReplicateExternalPartiesIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {
  import SecureNodeMigrationTestSupport.TestKey

  registerPlugin(new UseH2(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      .addConfigTransform(ConfigTransforms.enableInteractiveSubmissionTransforms)
      .withSetup { implicit env =>
        import env.*
        participants.local.synchronizers.connect_local(sequencer1, daName)
        participants.local.dars.upload(CantonExamplesPath)
        // Let the onboarding flag clear quickly, which depends on these timeouts
        setDecisionTimeouts(3)
        // A local party and external parties on the old node, with a contract each. Alice must be
        // local, in the namespace of the old node: the scripts refuse exactly those. The kind is
        // pinned because the implicit PartyKind is External in the external_parties_test job.
        alice = oldNode.parties.testing
          .enable("Alice", synchronizeParticipants = Seq(newNode))(PartyKind.Local)
        externals = externalKinds.map(kind =>
          allocateExternalParty(s"External${kind.label.replaceAll("[^A-Za-z0-9]", "")}", kind)
        )
        externalParties.foreach { external =>
          eventually()(
            newNode.topology.party_to_participant_mappings
              .list(daId, filterParty = external.filterString) should have size 1
          )
          oldNode.ledger_api.commands.external
            .submit(external, Seq(createCycleCommand(external, s"asset-${fileNameOf(external)}")))
        }
      }

  private var alice: Party = _
  // External parties, whose namespace keys are in signing providers: Ed25519, ECDSA P-256 and P-384
  private val externalKinds =
    keyKinds.filter(kind => Set("Ed25519", "ECDSA P-256", "ECDSA P-384").contains(kind.label))
  private var externals: Seq[(ExternalParty, TestKey)] = Seq.empty
  private def externalParties: Seq[ExternalParty] = externals.map(_._1)

  private def workDir = tmpDir / "replication"

  private def run(script: String, parties: Seq[Party], extra: Map[String, String])(implicit
      env: TestConsoleEnvironment
  ): Either[String, Unit] = {
    val vars = Map(
      "OLD_NODE" -> oldNode.name,
      "NEW_NODE" -> newNode.name,
      "SYNCHRONIZER_ALIAS" -> env.daName.unwrap,
      "PARTIES" -> parties.map(_.toProtoPrimitive).mkString(","),
      "WORK_DIR" -> workDir.pathAsString,
    ) ++ extra
    runConsoleScript(script, vars.toSeq*).left.map(_.toString)
  }

  private def propose(parties: Seq[Party])(implicit
      env: TestConsoleEnvironment
  ): Either[String, Unit] =
    run("replicate-external-parties-propose.canton", parties, Map.empty)

  private def complete(parties: Seq[Party], overrides: (String, String)*)(implicit
      env: TestConsoleEnvironment
  ): Either[String, Unit] =
    run(
      "replicate-external-parties-complete.canton",
      parties,
      Map("NEW_NODE_BACKED_UP" -> "yes") ++ overrides,
    )

  // The new node should still be connected, with auto-reconnect `true` as before
  private def assertNewNodeConnectedWithAutoReconnect()(implicit
      env: TestConsoleEnvironment
  ): Unit = {
    newNode.synchronizers.list_connected().map(_.synchronizerAlias) shouldBe Seq(env.daName)
    newNode.synchronizers.config(env.daName).value.manualConnect shouldBe false
  }

  "Replicating external parties with the script" should {

    "refuse a local party, and change nothing" in { implicit env =>
      propose(alice +: externalParties).swap.getOrElse("") should include(
        s"is a local party of ${oldNode.name}"
      )
      complete(alice +: externalParties).swap.getOrElse("") should include(
        s"is a local party of ${oldNode.name}"
      )
      // A party in the namespace of the new node is not an external party either. It must be local
      // (in that namespace) to be refused: an external party has a namespace of its own, so the
      // scripts would accept it.
      val ofNewNode =
        newNode.parties.testing
          .enable("OfNewNode", synchronizeParticipants = Seq(oldNode))(PartyKind.Local)
      Seq(propose(Seq(ofNewNode)), complete(Seq(ofNewNode))).foreach(
        _.swap.getOrElse("") should include(s"is in the namespace of ${newNode.name}")
      )
      hosting(alice) shouldBe Set(oldNode.id -> Submission)
      workDir.exists shouldBe false
    }

    "only propose the hosting, which stays pending until the keys have signed" in { implicit env =>
      // The proposal does not disconnect the new node
      propose(externalParties) shouldBe Right(())
      def hashes =
        externalParties.map(e => (workDir / s"${fileNameOf(e)}.replication.hash").contentAsString)
      val proposed = hashes
      // Proposing again changes nothing, and rewrites the same files
      propose(externalParties) shouldBe Right(())
      hashes shouldBe proposed

      assertNewNodeConnectedWithAutoReconnect()
      externalParties.foreach { external =>
        // the old node can't authorize the hosting of an external party: it is only proposed
        hosting(external) shouldBe Set(oldNode.id -> Confirmation)
        (workDir / s"${fileNameOf(external)}.replication.tx").exists shouldBe true
        (workDir / s"${fileNameOf(external)}.replication.hash").contentAsString.trim should not be empty
        (workDir / s"${fileNameOf(external)}.replication.signed").exists shouldBe false
      }
    }

    "refuse to complete a party that is not signed, and change nothing" in { implicit env =>
      complete(externalParties).swap.getOrElse("") should include("replication.signed is missing")
      externalParties.foreach(hosting(_) shouldBe Set(oldNode.id -> Confirmation))
      assertNewNodeConnectedWithAutoReconnect()
    }

    "refuse to complete without a confirmed backup of the new node" in { implicit env =>
      signAndAssemble(
        workDir,
        s"${fileNameOf(externalParties.head)}.replication",
        externals.head._2,
      )
      complete(Seq(externalParties.head), "NEW_NODE_BACKED_UP" -> "no").swap.getOrElse(
        ""
      ) should include("Back up")
      externalParties.foreach(hosting(_) shouldBe Set(oldNode.id -> Confirmation))
      assertNewNodeConnectedWithAutoReconnect()
    }

    "refuse the signed transaction of another party, and change nothing" in { implicit env =>
      val (first, second) = (externalParties.headOption.value, externalParties(1))
      (workDir / s"${fileNameOf(first)}.replication.signed")
        .copyTo(workDir / s"${fileNameOf(second)}.replication.signed")
      complete(Seq(first, second)).swap.getOrElse("") should include(
        "does not sign the transaction"
      )
      externalParties.foreach(hosting(_) shouldBe Set(oldNode.id -> Confirmation))
      assertNewNodeConnectedWithAutoReconnect()
    }

    "refuse the files of another party under the name of a party, and change nothing" in {
      implicit env =>
        val (first, second) = (externalParties.headOption.value, externalParties(1))
        Seq("tx", "hash", "signed").foreach { extension =>
          (workDir / s"${fileNameOf(first)}.replication.$extension")
            .copyTo(workDir / s"${fileNameOf(second)}.replication.$extension", overwrite = true)
        }
        // The hash is the one of the transaction, but the transaction is for another party
        complete(Seq(second)).swap.getOrElse("") should include("does not make")
        hosting(second) shouldBe Set(oldNode.id -> Confirmation)
        assertNewNodeConnectedWithAutoReconnect()
        // Proposing rewrites the files of the party
        propose(Seq(second)) shouldBe Right(())
        (workDir / s"${fileNameOf(second)}.replication.hash").contentAsString should not be
          (workDir / s"${fileNameOf(first)}.replication.hash").contentAsString
    }

    "refuse a signed file that is not a transaction, and change nothing" in { implicit env =>
      val second = externalParties(1)
      (workDir / s"${fileNameOf(second)}.replication.signed").overwrite("garbage")
      complete(Seq(second)).swap.getOrElse("") should include("is not a signed transaction")
      hosting(second) shouldBe Set(oldNode.id -> Confirmation)
      assertNewNodeConnectedWithAutoReconnect()
    }

    "replicate the signed parties in one run, and leave the others alone" in { implicit env =>
      signAndAssemble(workDir, s"${fileNameOf(externalParties(1))}.replication", externals(1)._2)
      val signed = externalParties.take(2)
      complete(signed) shouldBe Right(())

      signed.foreach { external =>
        hosting(external) shouldBe Set(oldNode.id -> Confirmation, newNode.id -> Confirmation)
        cycleIds(newNode, external) shouldBe cycleIds(oldNode, external)
        cycleIds(newNode, external) should not be empty
      }
      hosting(externalParties(2)) shouldBe Set(oldNode.id -> Confirmation)
      (workDir / s"${fileNameOf(externalParties(2))}.replication.tx").exists shouldBe true
      assertNewNodeConnectedWithAutoReconnect()
    }

    "host the external parties with Confirmation, once their keys have signed through their providers" in {
      implicit env =>
        // each owner has its key in a signing provider, of a different kind for each party, which signs the hash
        val (last, key) = externals(2)
        signAndAssemble(workDir, s"${fileNameOf(last)}.replication", key)
        // Auto-reconnect is off before the run, and stays off. The schedule is on, and comes back
        newNode.synchronizers.modify(env.daName, _.copy(manualConnect = true))
        oldNode.pruning.set_participant_schedule(
          "0 0 20 * * ?",
          config.PositiveDurationSeconds.ofHours(2),
          config.PositiveDurationSeconds.ofDays(30),
          pruneInternallyOnly = true,
        )
        val schedule = oldNode.pruning.get_participant_schedule()
        try {
          complete(Seq(last)) shouldBe Right(())

          newNode.synchronizers.config(env.daName).value.manualConnect shouldBe true
          oldNode.pruning.get_participant_schedule() shouldBe schedule
          schedule.map(_.pruneInternallyOnly) shouldBe Some(true)
        } finally {
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
          oldNode.pruning.clear_schedule()
        }

        externals.foreach { case (external, key) =>
          withClue(key.kind.label) {
            hosting(external) shouldBe Set(oldNode.id -> Confirmation, newNode.id -> Confirmation)
            eventually()(currentPtp(external).item.participants.exists(_.onboarding) shouldBe false)
            cycleIds(newNode, external) shouldBe cycleIds(oldNode, external)
            cycleIds(newNode, external) should not be empty
            // the signing keys of the external party are untouched
            currentPtp(external).item.partySigningKeysWithThreshold.value.keys
              .map(_.fingerprint) shouldBe Set(external.signingFingerprints.head1)
          }
        }
    }

    "refuse a party that the new node already hosts" in { implicit env =>
      complete(externalParties).swap.getOrElse("") should include("is already replicated")
    }

    "refuse a transaction that is not signed with the key of its party, and change nothing" in {
      implicit env =>
        val kind = externalKinds.head
        val allocated = Seq("RefuseA", "RefuseB").map(allocateExternalParty(_, kind))
        val (a, keyA) = allocated(0)
        val b = allocated(1)._1
        allocated.foreach { case (party, _) =>
          eventually()(
            newNode.topology.party_to_participant_mappings
              .list(env.daId, filterParty = party.filterString) should have size 1
          )
        }
        propose(allocated.map(_._1)) shouldBe Right(())
        signAndAssemble(workDir, s"${fileNameOf(a)}.replication", keyA)
        // B is assembled with the signature of A, which the signing tools would not make
        assembleSignedTransaction(
          workDir,
          s"${fileNameOf(b)}.replication",
          Seq((workDir / s"${fileNameOf(a)}.replication.party.sig").pathAsString),
          proposal = true,
        )
        complete(Seq(a, b)).swap.getOrElse("") should include(
          "is not signed with the namespace key of RefuseB::"
        )
        // Refused before anything changed
        hosting(a) shouldBe Set(oldNode.id -> Confirmation)
        hosting(b) shouldBe Set(oldNode.id -> Confirmation)
        assertNewNodeConnectedWithAutoReconnect()
    }

    "refuse a bad CLEARANCE_TIMEOUT_SECONDS before anything changes" in { implicit env =>
      complete(externalParties, "CLEARANCE_TIMEOUT_SECONDS" -> "0").swap
        .getOrElse("") should include(
        "must be a number of seconds"
      )
      assertNewNodeConnectedWithAutoReconnect()
    }

    "tell what to do when the ACS of a party is not imported, after another one was" in {
      implicit env =>
        val kind = externalKinds.head
        val allocated = Seq("CopyA", "CopyB", "CopyC").map(allocateExternalParty(_, kind))
        allocated.foreach { case (party, _) =>
          eventually()(
            newNode.topology.party_to_participant_mappings
              .list(env.daId, filterParty = party.filterString) should have size 1
          )
        }
        val parties = allocated.map(_._1)
        propose(parties) shouldBe Right(())
        allocated.foreach { case (party, key) =>
          signAndAssemble(workDir, s"${fileNameOf(party)}.replication", key)
        }
        // The export of B fails, after the old node authorized the hosting of all three
        (workDir / s"${fileNameOf(parties(1))}.acs.gz").createDirectories().discard
        try {
          loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.WARN))(
            complete(parties).isLeft shouldBe true,
            (entries: Seq[LogEntry]) => {
              val errors = entries.map(_.errorMessage)
              val interrupted = errors.find(_.contains("was interrupted")).value
              interrupted should include(s"The ACS of ${parties(0).toProtoPrimitive} is imported")
              interrupted should include("authorized the hosting of")
              interrupted should include(parties(1).toProtoPrimitive)
              interrupted should include(parties(2).toProtoPrimitive)
              errors.exists(_.contains("manualConnect = false")) shouldBe true
            },
          )
          // The run stops where it failed: the new node is disconnected, and its auto-reconnect is off
          newNode.synchronizers.list_connected() shouldBe empty
          newNode.synchronizers.config(env.daName).value.manualConnect shouldBe true
          // The old node authorized all three, and the new node does not show it while it is disconnected
          parties.foreach(p =>
            oldNode.topology.party_to_participant_mappings
              .list(env.daId, filterParty = p.filterString)
              .loneElement
              .item
              .participants
              .exists(h => h.participantId == newNode.id && h.onboarding) shouldBe true
          )
        } finally {
          newNode.synchronizers.reconnect(env.daName)
          newNode.synchronizers.modify(env.daName, _.copy(manualConnect = false))
        }
    }

    "keep the parties usable through the old node" in { implicit env =>
      externalParties.foreach { external =>
        oldNode.ledger_api.commands.external
          .submit(external, Seq(createCycleCommand(external, s"after-${fileNameOf(external)}")))
        eventually()(cycleIds(newNode, external) should have size 2)
      }
    }
  }
}
