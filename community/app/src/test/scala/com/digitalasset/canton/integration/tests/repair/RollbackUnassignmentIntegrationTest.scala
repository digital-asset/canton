// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.repair

import com.digitalasset.canton.LfPackageId
import com.digitalasset.canton.admin.api.client.commands.LedgerApiCommands.UpdateService.{
  AssignedWrapper,
  UnassignedWrapper,
}
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.console.{CommandFailure, FeatureFlag}
import com.digitalasset.canton.http.json.tests.upgrades.v1.java.foo.Foo as FooV1
import com.digitalasset.canton.http.json.tests.upgrades.v2.java.foo.Foo as FooV2
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.util.EntitySyntax
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.participant.store.ReassignmentStore.ReassignmentCompleted
import com.digitalasset.canton.participant.util.JavaCodegenUtil.ContractIdSyntax
import com.digitalasset.canton.protocol.ReassignmentId
import com.digitalasset.canton.version.ProtocolVersion

import scala.annotation.nowarn

@nowarn("msg=Marked as deprecated in proto file")
sealed trait RollbackUnassignmentIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with EntitySyntax
    with RepairTestUtil {

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransforms(
        ConfigTransforms.enableAdvancedCommands(FeatureFlag.Repair),
        ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag,
      )
      .withSetup { implicit env =>
        import env.*
        Seq(participant1, participant2).foreach { p =>
          p.synchronizers.connect_local(sequencer1, alias = daName)
          p.synchronizers.connect_local(sequencer2, alias = acmeName)
          Seq(CantonExamplesPath, FooV1Path, FooV2Path).foreach { path =>
            p.dars.upload(path, synchronizerId = daId)
            p.dars.upload(path, synchronizerId = acmeId)
          }
        }

        Seq(daName, acmeName).foreach { alias =>
          participant1.parties.enable(
            aliceS,
            synchronizeParticipants = Seq(participant2),
            synchronizer = alias,
          )
          participant2.parties.enable(
            bobS,
            synchronizeParticipants = Seq(participant1),
            synchronizer = alias,
          )
        }
      }

  "Can rollback an unassignment" in { implicit env =>
    import env.*

    val alice = aliceS.toPartyId(participant1)
    val bob = bobS.toPartyId(participant2)

    val cids = Seq(
      createContract(participant1, alice, bob, synchronizerId = Some(acmeId)).toLf,
      createContract(participant1, alice, bob, synchronizerId = Some(acmeId)).toLf,
    )

    val ledgerEnd = participant1.ledger_api.state.end()

    val reassignmentId = participant1.ledger_api.commands
      .submit_unassign(
        alice,
        cids,
        source = acmeId,
        target = daId,
      )
      .reassignmentId

    participant2.ledger_api.updates
      .reassignments(
        partyIds = Set(bob),
        completeAfter = 1,
        resultFilter = _.isUnassignment,
      )
      .loneElement match {
      case unassigned: UnassignedWrapper =>
        unassigned.reassignmentId shouldBe reassignmentId
      case _ => fail("should not happen")
    }

    participant1.synchronizers.disconnect_all()
    participant2.synchronizers.disconnect_all()

    participant1.repair.rollback_unassignment(reassignmentId, acmeId, daId)
    participant2.repair.rollback_unassignment(reassignmentId, acmeId, daId)

    participant1.synchronizers.reconnect_all()
    participant2.synchronizers.reconnect_all()

    val contractEntry = participant1.ledger_api.state.acs
      .active_contracts_of_party(party = alice)

    contractEntry.map(_.reassignmentCounter) shouldBe Seq(2, 2) // increased by two

    val updates = participant1.ledger_api.updates.reassignments(
      partyIds = Set(alice),
      completeAfter = 4,
      beginOffsetExclusive = ledgerEnd,
    )

    val assignedEvents = updates.collect { case assigned: AssignedWrapper =>
      assigned
    }

    val (assigned1, assigned2) = assignedEvents match {
      case Seq(a1, a2) => (a1, a2)
      case other => fail(s"Expected 2 assigned events but got: $other")
    }

    val unassignedEvents = updates.collect { case unassigned: UnassignedWrapper =>
      unassigned
    }

    val (unassigned1, unassigned2) = unassignedEvents match {
      case Seq(u1, u2) => (u1, u2)
      case other => fail(s"Expected 2 unassigned events, but got: $other")
    }

    assigned1.target shouldBe daId.logical.toProtoPrimitive
    assigned1.source shouldBe acmeId.logical.toProtoPrimitive
    assigned1.target shouldBe assigned2.source
    unassigned1.target shouldBe unassigned2.source
    unassigned1.source shouldBe unassigned2.target

    // check that we have the correct reassignmentId when we publish the event.
    assigned1.reassignmentId shouldBe reassignmentId

    val (unassigned, _) = participant1.ledger_api.commands.submit_reassign(
      alice,
      cids,
      source = acmeId,
      target = daId,
    )
    unassigned.events.map(_.reassignmentCounter) shouldBe Seq(3, 3)

    val lookup = participant1.underlying.value.sync.syncPersistentStateManager
      .get(daId)
      .value
      .reassignmentStore
      .lookup(ReassignmentId.tryCreate(reassignmentId))
      .value
      .failOnShutdown
      .futureValue

    lookup.isLeft shouldBe true
    lookup.left.value shouldBe a[ReassignmentCompleted]
  }

  "Can restore representative package" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
    implicit env =>
      import env.*

      val alice = aliceS.toPartyId(participant1)
      val bob = bobS.toPartyId(participant2)

      val cid = createFooV1Contract(participant1, alice, bob, synchronizerId = Some(acmeId)).toLf

      def rollback(sourceValidationPackageId: LfPackageId): (AssignedWrapper, AssignedWrapper) = {

        val ledgerEnd = participant1.ledger_api.state.end()

        val reassignmentId1 = participant1.ledger_api.commands
          .submit_unassign(
            alice,
            Seq(cid),
            source = acmeId,
            target = daId,
            overrideSourceValidationPackageIds = Map(cid -> sourceValidationPackageId),
          )
          .reassignmentId

        participant1.synchronizers.disconnect_all()
        participant2.synchronizers.disconnect_all()

        participant1.repair.rollback_unassignment(reassignmentId1, acmeId, daId)
        participant2.repair.rollback_unassignment(reassignmentId1, acmeId, daId)

        participant1.synchronizers.reconnect_all()
        participant2.synchronizers.reconnect_all()

        val updates = participant1.ledger_api.updates.reassignments(
          partyIds = Set(alice),
          completeAfter = 4,
          beginOffsetExclusive = ledgerEnd,
        )

        val (acmeAssigned, daAssigned) = updates.collect { case assigned: AssignedWrapper =>
          assigned
        } match {
          case Seq(a1, a2) => (a1, a2)
          case other => fail(s"Expected 2 assigned events but got: $other")
        }

        (acmeAssigned, daAssigned)
      }

      def lookupRepresentativePackage(): String =
        participant1.ledger_api.state.acs
          .find_generic(alice, _.contractId == cid.coid)
          .event
          .representativePackageId

      def test(expectedPackageId: String, clue: String): Unit =
        withClue(clue) {

          val (acmeAssigned, daAssigned) = rollback(expectedPackageId)

          // The assigned target package will always be V2 as that is the highest common version
          acmeAssigned.events.loneElement.getCreatedEvent.representativePackageId shouldBe FooV2.PACKAGE_ID

          daAssigned.events.loneElement.getCreatedEvent.representativePackageId shouldBe expectedPackageId

          lookupRepresentativePackage() shouldBe expectedPackageId
        }

      // Initially the representative package is V1
      lookupRepresentativePackage() shouldBe FooV1.PACKAGE_ID

      // The representative package should remain as V1 after the rollback
      test(FooV1.PACKAGE_ID, "Source package V1")

      // The representative package should be V2 after the rollback
      test(FooV2.PACKAGE_ID, "Source package V2")

  }

  "cannot rollback an unknown reassignment" in { implicit env =>
    import env.*

    val reassignmentId = ReassignmentId.tryCreate("0042").toProtoPrimitive
    participant2.synchronizers.disconnect_all()

    loggerFactory.assertThrowsAndLogs[CommandFailure](
      participant2.repair.rollback_unassignment(reassignmentId, acmeId, daId),
      _.commandFailureMessage should include("unknown reassignment id"),
    )
  }

  "cannot rollback a completed reassignment" in { implicit env =>
    import env.*
    val alice = aliceS.toPartyId(participant1)
    val cid = createContract(participant1, alice, alice, synchronizerId = Some(acmeId))

    val reassignmentId = participant1.ledger_api.commands
      .submit_reassign(
        alice,
        Seq(cid.toLf),
        source = acmeId,
        target = daId,
      )
      ._1
      .reassignmentId

    participant1.synchronizers.disconnect_all()

    loggerFactory.assertThrowsAndLogs[CommandFailure](
      participant1.repair.rollback_unassignment(reassignmentId, acmeId, daId),
      _.commandFailureMessage should include("reassignment already completed"),
    )
  }

  "cannot rollback an unassignment twice" in { implicit env =>
    import env.*

    participant1.synchronizers.reconnect_all()

    val alice = aliceS.toPartyId(participant1)
    val cid = createContract(participant1, alice, alice, synchronizerId = Some(acmeId))

    val reassignmentId = participant1.ledger_api.commands
      .submit_unassign(
        alice,
        Seq(cid.toLf),
        source = acmeId,
        target = daId,
      )
      .reassignmentId

    participant1.synchronizers.disconnect_all()
    participant1.repair.rollback_unassignment(reassignmentId, acmeId, daId)
    loggerFactory.assertThrowsAndLogs[CommandFailure](
      participant1.repair.rollback_unassignment(reassignmentId, acmeId, daId),
      _.commandFailureMessage should include(s"reassignment already completed"),
    )
  }
}

final class RollbackUnassignmentIntegrationTestPostgres
    extends RollbackUnassignmentIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(
          Set(InstanceName.tryCreate("sequencer1")),
          Set(InstanceName.tryCreate("sequencer2")),
        )
      ),
    )
  )
}
