// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import com.digitalasset.canton.admin.api.client.data.FlagNotSet
import com.digitalasset.canton.config.PositiveDurationSeconds
import com.digitalasset.canton.crypto.SigningKeyUsage
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.HasSimClockUtils.advanceClockInStepsTo
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.time.PositiveFiniteDuration
import com.digitalasset.canton.topology.transaction.DelegationRestriction
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{Confirmation, Submission}
import com.digitalasset.canton.topology.{Party, PartyKind}

import java.time.Duration

/** Proves that the new node of the secure node migration can be created with an offline root
  * namespace key and all its keys in a KMS (see [[SecureNodeMigrationKmsNodeSupport]]), and that it
  * can still do everything the migration needs from it.
  */
class SecureNodeMigrationKmsNodeIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationKmsNodeSupport {

  registerPlugin(kmsNodePlugin)
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    kmsNodeEnvironment
      .addConfigTransform(ConfigTransforms.useStaticTime)
      .addConfigTransform(
        ConfigTransforms.updateAllParticipantConfigs_(ConfigTransforms.useTestingTimeService)
      )
      .withSetup { implicit env =>
        // Avoid ACS commitment mismatch warnings due to the party replication
        env.sequencer1.topology.synchronizer_parameters.propose_update(
          env.daId,
          _.update(reconciliationInterval = PositiveDurationSeconds.ofDays(10 * 365)),
        )
      }

  private var alice: Party = _
  private var bob: Party = _

  "The new node with an offline root namespace key and KMS keys" should {

    "only have KMS keys, and not its root namespace key" in { implicit env =>
      val keys = newNode.keys.secret.list()
      keys should not be empty
      // everything is in the KMS
      keys.foreach(k => withClue(s"key ${k.name}")(k.kmsKeyId should not be empty))
      keys.foreach(k => withClue(s"key ${k.name}")(k.encrypted shouldBe false))
      // the root namespace key is nowhere on the node, only on the "offline machine"
      newNode.namespace.fingerprint shouldBe offlineRootKey.fingerprint
      newNode.keys.secret.list(filterFingerprint = offlineRootKey.fingerprint.unwrap) shouldBe empty
      keys.map(_.id) should contain(intermediateKey.fingerprint)
      // the old node is a normal node: not in a KMS
      oldNode.keys.secret.list().foreach(_.kmsKeyId shouldBe empty)

      // the node is authorized by the offline root, through the delegations
      val delegations = newNode.topology.namespace_delegations
        .list(env.daId, filterNamespace = newNode.namespace.filterString)
      delegations.map(_.item.target.fingerprint).toSet shouldBe
        Set(offlineRootKey.fingerprint, intermediateKey.fingerprint)
      delegations
        .find(_.item.target.fingerprint == intermediateKey.fingerprint)
        .value
        .item
        .restriction shouldBe DelegationRestriction.CanSignAllButNamespaceDelegations
    }

    "ping" in { implicit env =>
      oldNode.health.ping(newNode.id)
      newNode.health.ping(oldNode.id)
    }

    "authorize the hosting of a party of the old node, and import its ACS" in { implicit env =>
      import env.*
      // This suite is about local parties (Submission permission, the node's own namespace). The
      // implicit PartyKind would be External in the external_parties_test job, hence pinned here.
      alice = oldNode.parties.testing
        .enable("Alice", synchronizeParticipants = Seq(newNode))(PartyKind.Local)
      createCycleContract(oldNode, alice, "alice-asset").discard

      val clock = env.environment.simClock.value
      val snapshot = tempDirectory.toTempFile("kms_node_alice_acs.gz").toString

      // The new node authorizes the hosting: the signature of its intermediate key (in the KMS)
      // is enough, the offline root key is not needed
      newNode.topology.party_to_participant_mappings.propose_delta(
        party = alice.partyId,
        adds = Seq(newNode.id -> Confirmation),
        store = daId,
        requiresPartyToBeOnboarded = true,
      )
      newNode.synchronizers.disconnect_all()
      // The ledger end of the old node before the hosting is authorized there. The export looks for
      // the offset at which the party starts to be hosted on the new node after this one, and
      // exports the active contracts as of that offset
      val beforeActivationOffset = oldNode.ledger_api.state.end()

      // The party (i.e. the old node, which shares its namespace) authorizes it too
      alice.topology.party_to_participant_mappings.propose_delta(
        oldNode,
        adds = Seq(newNode.id -> Confirmation),
        store = daId,
        requiresPartyToBeOnboarded = true,
      )
      oldNode.parties.export_party_acs(
        party = alice,
        synchronizerId = daId.logical,
        targetParticipantId = newNode.id,
        beginOffsetExclusive = beforeActivationOffset,
        exportFilePath = snapshot,
      )
      newNode.parties.import_party_acs(daId, Some(alice), snapshot, "")

      val newNodeLedgerEnd = newNode.ledger_api.state.end()
      clock.advance(Duration.ofSeconds(30))
      newNode.synchronizers.reconnect(daName)
      def ping(): Unit = {
        oldNode.health.ping(newNode.id)
        newNode.health.ping(oldNode.id)
      }
      ping()
      advanceClockInStepsTo(
        clock,
        clock.now.plus(Duration.ofMinutes(2).plusSeconds(10)),
        maxStep = PositiveFiniteDuration.tryOfSeconds(30),
      )(ping())
      ping()
      newNode.parties.clear_party_onboarding_flag(alice, daId.logical, newNodeLedgerEnd) shouldBe
        FlagNotSet

      currentPtp(alice).item.participants
        .map(p => p.participantId -> p.permission)
        .toSet shouldBe Set(oldNode.id -> Submission, newNode.id -> Confirmation)
      cycleIds(newNode, alice) shouldBe cycleIds(oldNode, alice)
      cycleIds(newNode, alice) should have size 1
    }

    "host a party of its own namespace with Submission, and submit as that party" in {
      implicit env =>
        // the party namespace is the offline root namespace: the intermediate key authorizes it
        bob = newNode.parties.testing.enable("Bob")(PartyKind.Local)
        bob.partyId.uid.namespace shouldBe newNode.namespace
        createCycleContract(newNode, bob, "bob-asset").discard
        cycleIds(newNode, bob) should have size 1
    }

    "NOT be able to add a namespace delegation by itself: that needs the offline root key" in {
      implicit env =>
        import env.*
        val otherKey = newNode.keys.secret
          .generate_signing_key("another-intermediate", SigningKeyUsage.NamespaceOnly)
        // The intermediate key (the only namespace key of the node) can't sign delegations
        assertThrowsAndLogsCommandFailures(
          newNode.topology.namespace_delegations.propose_delegation(
            newNode.namespace,
            otherKey,
            DelegationRestriction.CanSignAllButNamespaceDelegations,
            store = daId,
          ),
          // no key of the node may sign a namespace delegation
          _.errorMessage should include("TOPOLOGY_NO_APPROPRIATE_SIGNING_KEY_IN_STORE"),
        )
        newNode.topology.namespace_delegations
          .list(
            daId,
            filterNamespace = newNode.namespace.filterString,
            filterTargetKey = Some(otherKey.fingerprint.unwrap),
          ) shouldBe empty
    }

    "vet a package with its intermediate key, and still ping" in { implicit env =>
      import env.*
      def vetted() = newNode.topology.vetted_packages
        .list(daId, filterParticipant = newNode.id.filterString)
        .flatMap(_.item.packages.map(_.packageId))
        .toSet
      val before = vetted()
      // a DAR that the setup didn't upload: the vetting is authorized by the intermediate key
      newNode.dars.upload(CantonTestsPath)
      eventually()((vetted() -- before) should not be empty)
      oldNode.health.ping(newNode.id)
    }
  }
}
