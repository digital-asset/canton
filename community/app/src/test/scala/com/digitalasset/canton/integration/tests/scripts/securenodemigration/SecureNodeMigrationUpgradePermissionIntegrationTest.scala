// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import com.digitalasset.canton.config
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.plugins.UseH2
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{Confirmation, Submission}
import com.digitalasset.canton.topology.transaction.PartyToParticipant
import com.digitalasset.canton.topology.{Party, PartyId, PartyKind}
import monocle.macros.syntax.lens.*

/** Raises the permission of the new node (`participant2`) from Confirmation to Submission for local
  * parties that it replicated from the old node (`participant1`), with
  * `upgrade-party-to-submission.canton`. The root key of the old node, which is offline, signs the
  * change. The old node still hosts the parties, so the new node can be tried before they are
  * offboarded.
  */
final class SecureNodeMigrationUpgradePermissionIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {

  registerPlugin(new UseH2(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      // The root key is exported from the old node
      .addConfigTransform(_.focus(_.parameters.enableKeyDownload).replace(true))
      .withSetup { implicit env =>
        import env.*
        participants.local.synchronizers.connect_local(sequencer1, daName)
        participants.local.dars.upload(CantonExamplesPath)
        // Let the onboarding flag clear quickly, which depends on these timeouts
        sequencer1.topology.synchronizer_parameters.propose_update(
          daId,
          _.update(
            confirmationResponseTimeout = config.NonNegativeFiniteDuration.ofSeconds(3),
            mediatorReactionTimeout = config.NonNegativeFiniteDuration.ofSeconds(3),
          ),
        )

        // Local parties of the old node: alice and bob are replicated on the new node, dave is not
        // The kind is pinned: the implicit PartyKind is External in the external_parties_test
        alice = oldNode.parties.testing.enable("Alice", synchronizeParticipants = Seq(newNode))(
          PartyKind.Local
        )
        bob = oldNode.parties.testing.enable("Bob", synchronizeParticipants = Seq(newNode))(
          PartyKind.Local
        )
        dave = oldNode.parties.testing.enable("Dave", synchronizeParticipants = Seq(newNode))(
          PartyKind.Local
        )
        createCycleContract(oldNode, alice, "asset-alice").discard
        replicateLocalParties(Seq(alice, bob)) shouldBe Right(())
        hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
        aliceBefore = currentPtp(alice).item
        // The root key of the old node, which the offline machine holds
        exportRootKey() shouldBe Right(())
      }

  private var alice: Party = _
  private var bob: Party = _
  // A local party that is never replicated
  private var dave: Party = _
  // The hosting of alice before the upgrade, which changes only in the permission of the new node
  private var aliceBefore: PartyToParticipant = _

  "Upgrading the permission of the new node for local parties with the script" should {

    "refuse what can't be upgraded, before changing anything" in { implicit env =>
      def refused(parties: Seq[Party], expected: String) =
        upgradePartyPermission(parties, submit = false).swap.getOrElse("") should include(expected)

      // dave isn't hosted by the new node, and one bad party refuses the whole list
      refused(Seq(dave), s"is not hosted on ${newNode.name}")
      refused(Seq(alice, dave), s"is not hosted on ${newNode.name}")
      refused(Seq(PartyId.tryCreate("ghost", oldNode.namespace)), "No PartyToParticipant mapping")
      // the replication of eve is not finished: the new node hosts it with the onboarding flag, which nothing clears
      val eve = oldNode.parties.testing.enable("Eve", synchronizeParticipants = Seq(newNode))(
        PartyKind.Local
      )
      Seq(oldNode, newNode).foreach(
        _.topology.party_to_participant_mappings.propose_delta(
          eve,
          adds = Seq(newNode.id -> Confirmation),
          store = env.daId,
          requiresPartyToBeOnboarded = true,
        )
      )
      eventually()(currentPtp(eve).item.participants.exists(_.onboarding) shouldBe true)
      refused(Seq(eve), "is Onboarding, not Active")

      // nothing was written
      hostingChangeDir.exists shouldBe false
      hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
    }

    "write the upgrade transactions to sign without changing the hosting" in { implicit env =>
      upgradePartyPermission(Seq(alice, bob), submit = false) shouldBe Right(())

      Seq(alice, bob).foreach { party =>
        val name = fileNameOf(party)
        (hostingChangeDir / s"$name.upgrade.tx").exists shouldBe true
        (hostingChangeDir / s"$name.upgrade.hash").contentAsString.trim should not be empty
        // no proposal either
        newNode.topology.party_to_participant_mappings
          .list(env.daId, filterParty = party.filterString, proposals = true) shouldBe empty
        hosting(party) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
      }

      // preparing again keeps the files
      val txFile = hostingChangeDir / s"${fileNameOf(alice)}.upgrade.tx"
      val before = txFile.byteArray
      upgradePartyPermission(Seq(alice), submit = false) shouldBe Right(())
      txFile.byteArray shouldBe before
    }

    "refuse to submit an upgrade that isn't signed, before changing anything" in { implicit env =>
      upgradePartyPermission(Seq(alice), submit = true).swap.getOrElse("") should include(
        "sign the transaction first"
      )
      hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
    }

    "refuse the signed transaction of another party, and change nothing" in { implicit env =>
      Seq(alice, bob).foreach(party =>
        signWithRootKey(hostingChangeDir, s"${fileNameOf(party)}.upgrade")
      )
      def file(party: Party, suffix: String) =
        hostingChangeDir / s"${fileNameOf(party)}.upgrade.$suffix"
      val saved = Seq("signed", "hash").map(suffix => suffix -> file(alice, suffix).byteArray)

      try {
        // the signed file of bob, which is not the one of the hash of alice
        file(bob, "signed").copyTo(file(alice, "signed"), overwrite = true)
        val signedOfAnother =
          upgradePartyPermission(Seq(bob, alice), submit = true).swap.getOrElse("")
        signedOfAnother should include("does not sign the transaction")
        signedOfAnother should include(s"${fileNameOf(alice)}.upgrade.signed")
        // and then the hash of bob as well: the files agree, but are not the transaction of alice
        file(bob, "hash").copyTo(file(alice, "hash"), overwrite = true)
        upgradePartyPermission(Seq(bob, alice), submit = true).swap
          .getOrElse("") should include("does not match the transaction")
        // bob, who comes first in the list and is signed correctly, is not upgraded either
        hosting(bob) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
        hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)

        // something that is not a signed transaction
        file(alice, "signed").writeByteArray(Array[Byte](1, 2, 3))
        upgradePartyPermission(Seq(alice), submit = true).swap
          .getOrElse("") should include("is not a signed transaction")

        // the signed file of alice, with a hash that is not the one of the transaction to be submitted
        saved.foreach { case (suffix, bytes) => file(alice, suffix).writeByteArray(bytes) }
        file(alice, "hash").write("0" * 64 + "\n")
        upgradePartyPermission(Seq(alice), submit = false).swap
          .getOrElse("") should include("does not match the transaction")
        upgradePartyPermission(Seq(alice), submit = true).swap
          .getOrElse("") should include("does not sign the transaction")
        hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
      } finally saved.foreach { case (suffix, bytes) => file(alice, suffix).writeByteArray(bytes) }
    }

    "upgrade the parties with the offline signatures, through the new node" in { implicit env =>
      upgradePartyPermission(Seq(alice, bob), submit = true) shouldBe Right(())

      Seq(alice, bob).foreach { party =>
        hosting(party) shouldBe Set(oldNode.id -> Submission, newNode.id -> Submission)
        currentPtp(party).item.participants.exists(_.onboarding) shouldBe false
      }
      // only the permission of the new node changed
      val after = currentPtp(alice).item
      after.threshold shouldBe aliceBefore.threshold
      after.partySigningKeysWithThreshold shouldBe aliceBefore.partySigningKeysWithThreshold
      // submitting the same upgrade again, or preparing it, does nothing, which needs none of the files
      upgradePartyPermission(Seq(alice, bob), submit = true) shouldBe Right(())
      Seq("tx", "hash", "signed").foreach(suffix =>
        (hostingChangeDir / s"${fileNameOf(alice)}.upgrade.$suffix").delete()
      )
      upgradePartyPermission(Seq(alice), submit = true) shouldBe Right(())
      upgradePartyPermission(Seq(alice), submit = false) shouldBe Right(())
      (hostingChangeDir / s"${fileNameOf(alice)}.upgrade.tx").exists shouldBe false
      hosting(alice) shouldBe Set(oldNode.id -> Submission, newNode.id -> Submission)
    }

    "let the new node submit for the party while the old node still hosts it" in { implicit env =>
      createCycleContract(newNode, alice, "via-the-new-node").discard
      eventually()(cycleIds(oldNode, alice) should have size 2)
      cycleIds(newNode, alice) shouldBe cycleIds(oldNode, alice)
    }

    "let the old node still submit for the party, and both nodes see the same contracts" in {
      implicit env =>
        createCycleContract(oldNode, alice, "via-the-old-node").discard
        eventually() {
          cycleIds(newNode, alice) should have size 3
          cycleIds(newNode, alice) shouldBe cycleIds(oldNode, alice)
        }

        // The other upgraded party, too, from both nodes
        createCycleContract(newNode, bob, "bob-via-the-new-node").discard
        createCycleContract(oldNode, bob, "bob-via-the-old-node").discard
        eventually() {
          cycleIds(oldNode, bob) should have size 2
          cycleIds(newNode, bob) shouldBe cycleIds(oldNode, bob)
        }
    }
  }
}
