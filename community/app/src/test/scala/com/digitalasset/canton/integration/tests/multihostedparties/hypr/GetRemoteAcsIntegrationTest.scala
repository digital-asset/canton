// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.multihostedparties.hypr

import com.digitalasset.canton.BaseTest.CantonLfV21
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.CommandFailure
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UseH2,
  UsePostgres,
  UseProgrammableSequencer,
}
import com.digitalasset.canton.integration.tests.examples.IouSyntax
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.participant.admin.data.AcsSnapshotFormat
import com.digitalasset.canton.participant.admin.party.PartyManagementServiceError
import com.digitalasset.canton.participant.admin.party.PartyManagementServiceError.{
  GetRemoteAcsFailed,
  PartyNotInFreezingHostingState,
}
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.{ExternalParty, PartyId}
import com.digitalasset.canton.version.ProtocolVersion

import scala.collection.mutable.ListBuffer

/** Objective: Test get_remote_acs remote read on behalf of an external party. Verify correctness of
  * the returned ACS snapshot by comparing the result against what export_party-acs returns. Below
  * protocol version 38, verify that the remote read is unavailable.
  *
  * Setup:
  *   - 2 participants: participant1 hosts an external party to remote read by participant2
  *   - 1 mediator/sequencer each
  */
sealed trait GetRemoteAcsIntegrationTest extends CommunityIntegrationTest with SharedEnvironment {

  registerPlugin(new UseBftSequencer(loggerFactory))
  registerPlugin(new UseProgrammableSequencer(this.getClass.toString, loggerFactory))

  private var aliceE: ExternalParty = _
  private var bob: PartyId = _
  private var carol: PartyId = _

  lazy val darPaths: Seq[String] = Seq(CantonLfV21, CantonExamplesPath)

  private val numContractsInCreateBatch = 100

  private val remoteReadFileName = s"canton-remote-acs-${this.getClass.getSimpleName}.gz"
  private val exportAcsFileName = s"canton-acs-export-${this.getClass.getSimpleName}.gz"

  private var nominatedAt: CantonTimestamp = _

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, daName)
        darPaths.foreach(darPath => participants.all.foreach(_.dars.upload(darPath)))

        aliceE = participant1.parties.testing.external
          .enable("aliceE", synchronizeParticipants = Seq(participant2))
        bob = participant2.parties.enable("bob", synchronizeParticipants = Seq(participant1))
        carol = participant1.parties.enable("carol", synchronizeParticipants = Seq(participant2))
      }

  private def awaitHostingState(
      state: HostingState
  )(implicit env: TestConsoleEnvironment): CantonTimestamp = {
    import env.*
    eventually() {
      val ptp1 = participant1.topology.party_to_participant_mappings
        .list(daId, filterParty = aliceE.filterString)
        .loneElement
      val ptp2 = participant2.topology.party_to_participant_mappings
        .list(daId, filterParty = aliceE.filterString)
        .loneElement

      logger.debug(s"PTP on P1: $ptp1")
      logger.debug(s"PTP on P2: $ptp2")

      ptp1.item.participants.map(p => (p.participantId, p.state)).toSet shouldBe Set(
        participant1.id -> HostingState.Active,
        participant2.id -> state,
      )
      ptp2.item.participants.map(p => (p.participantId, p.state)).toSet shouldBe Set(
        participant1.id -> HostingState.Active,
        participant2.id -> state,
      )

      // Return effective timestamp, immediate successor since validFrom is exclusive (>).
      CantonTimestamp.assertFromInstant(ptp1.context.validFrom).immediateSuccessor
    }
  }

  "Create external party with contracts" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val amounts = 1 to numContractsInCreateBatch
      ListBuffer.from(IouSyntax.createIous(participant1, carol, aliceE, amounts))
      // Create some contracts shared with a party (Bob) on the target participant P2.
      ListBuffer.from(IouSyntax.createIous(participant2, bob, aliceE, amounts))

      nominatedAt = clue("Nominating Alice on P2") {
        aliceE.topology.party_to_participant_mappings.propose_delta(
          participant1,
          adds = Seq(
            participant2.id -> ParticipantPermission.Confirmation
          ),
          mustFullyAuthorize = true, // since submitting with external party keys on TP
          store = daId,
          participantStates = Map(participant2.id -> HostingState.Nominated),
        )
        awaitHostingState(HostingState.Nominated)
      }

      // Nominate Carol on P2 and keep her nominated to show that Carol is not considered
      // already hosted on the TP when we remote-read Alice's ACS.
      clue("Nominating Carol on P2") {
        participant1.topology.party_to_participant_mappings.propose_delta(
          carol,
          adds = Seq(
            participant2.id -> ParticipantPermission.Confirmation
          ),
          mustFullyAuthorize = true, // since only party authorization is needed for nominating
          store = daId,
          participantStates = Map(participant2.id -> HostingState.Nominated),
        )
        awaitHostingState(HostingState.Nominated)
      }

      clue("Not ready to read Alice P2 freezing time") {
        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant2.parties.get_party_freezing_time(aliceE, daId),
          entry => {
            entry shouldBeCantonErrorCode PartyNotInFreezingHostingState
            entry.errorMessage should include(
              PartyNotInFreezingHostingState.Error(aliceE, daId, participant2.id).cause
            )
          },
        )
      }

      clue("P2 freezing Alice") {
        participant2.topology.party_to_participant_mappings.propose_delta(
          aliceE,
          mustFullyAuthorize = true, // since submitting with external party keys on TP
          store = daId,
          participantStates = Map(participant2.id -> HostingState.Freezing),
        )
        awaitHostingState(HostingState.Freezing)
      }
  }

  "get_remote_acs on P2" onlyRunWithOrGreaterThan ProtocolVersion.v38 in { implicit env =>
    import env.*

    val asOf = clue("Read Alice P2 freezing time") {
      participant2.parties.get_party_freezing_time(aliceE, daId)
    }

    clue("P2 remote-reads from P1") {
      participant2.parties.get_remote_acs(
        Seq(aliceE),
        daId,
        participant1,
        asOf,
        getRemoteAcsFilePath = remoteReadFileName,
      )
    }
  }

  "Invoke export_party_acs on P1 for comparison" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val exportComparisonLedgerOffset = participant1.ledger_api.state.end()

      clue("Onboarding Alice on P2") {
        participant2.topology.party_to_participant_mappings.propose_delta(
          aliceE,
          mustFullyAuthorize = true, // since submitting with external party keys on TP
          store = daId,
          participantStates = Map(participant2.id -> HostingState.Onboarding),
        )
        awaitHostingState(HostingState.Onboarding)
      }

      // Ensure the LAPI observes the Onboarding transaction on P1.
      eventually() {
        val txWrapperO = participant1.ledger_api.updates
          .topology_transactions(
            completeAfter = PositiveInt.one,
            partyIds = Seq(aliceE),
            beginOffsetExclusive = exportComparisonLedgerOffset,
          )
          .headOption

        val topologyEventO = txWrapperO
          .flatMap(_.topologyTransaction.events.headOption)
          .map(_.event)
        logger.debug(s"Source LAPI topology event: $topologyEventO")
        topologyEventO.map(_.isParticipantAuthorizationOnboarding) shouldBe Some(true)
      }

      clue("Exporting ACS of Alice from P1") {
        participant1.parties.export_party_acs(
          aliceE,
          daId,
          participant2,
          exportComparisonLedgerOffset,
          exportFilePath = exportAcsFileName,
        )
      }
  }

  "Result of P2.get_remote_acs(P1) matches P1.export_party_acs" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      val exported = repair.acs.read_from_file(exportAcsFileName)
      exported should not be empty
      repair.acs.read_from_file(remoteReadFileName) shouldBe
        exported.map(AcsSnapshotFormat.Compact.render)
  }

  "Not allowed to read ACS when party only nominated" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      val msg = "is still nominated on target participant"

      clue("Not authorized to read Alice's ACS while in the nominating state") {
        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant2.parties.get_remote_acs(
            Seq(aliceE),
            daId,
            participant1,
            nominatedAt,
            getRemoteAcsFilePath =
              s"canton-remote-acs-${this.getClass.getSimpleName}-still-nominated.gz",
          ),
          // The nominated target is rejected before the ACS replication starts.
          entry => {
            entry shouldBeCantonErrorCode GetRemoteAcsFailed
            entry.errorMessage should include(
              GetRemoteAcsFailed.Error(aliceE, daId, participant1, nominatedAt, "").cause
            )
            entry.errorMessage should include(msg)
          },
        )
      }
  }

  "get_remote_acs does not accept party lists of size other than one" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant2.parties.get_remote_acs(
          Seq.empty,
          daId,
          participant1,
          CantonTimestamp.Epoch,
          getRemoteAcsFilePath =
            s"canton-remote-acs-${this.getClass.getSimpleName}-missing-party.gz",
        ),
        entry => {
          entry shouldBeCantonErrorCode PartyManagementServiceError.InvalidArgument
          entry.errorMessage should include("party_ids must specify exactly one party")
        },
      )

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant2.parties.get_remote_acs(
          Seq(aliceE, bob),
          daId,
          participant1,
          CantonTimestamp.Epoch,
          getRemoteAcsFilePath =
            s"canton-remote-acs-${this.getClass.getSimpleName}-more-than-one-party.gz",
        ),
        entry => {
          entry shouldBeCantonErrorCode PartyManagementServiceError.InvalidArgument
          entry.errorMessage should include("party_ids must specify exactly one party")
        },
      )
  }

  "Remote read is unavailable below protocol version 38" onlyRunLessThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      Seq(participant1, participant2).foreach(
        _.testing.state_inspection.getSequencerChannelClient(daId) shouldBe None
      )

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant2.parties.get_remote_acs(
          Seq(aliceE),
          daId,
          participant1,
          CantonTimestamp.Epoch,
          getRemoteAcsFilePath = s"canton-remote-acs-${this.getClass.getSimpleName}-below-pv38.gz",
        ),
        entry => {
          entry shouldBeCantonErrorCode PartyManagementServiceError.InvalidState
          entry.errorMessage should include("requires protocol version 38 or higher")
        },
      )
  }
}

class GetRemoteAcsIntegrationTestH2 extends GetRemoteAcsIntegrationTest {
  registerPlugin(new UseH2(loggerFactory))
}

class GetRemoteAcsIntegrationTestPostgres extends GetRemoteAcsIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
}
