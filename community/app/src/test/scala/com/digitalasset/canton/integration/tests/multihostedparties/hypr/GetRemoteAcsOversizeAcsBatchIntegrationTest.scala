// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.multihostedparties.hypr

import better.files.File
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.console.{CommandFailure, LocalParticipantReference}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.examples.IouSyntax
import com.digitalasset.canton.integration.tests.multihostedparties.hypr.PartyHostingStateTestHelpers.freezeParty
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.SuppressingLogger.LogEntryOptionality
import com.digitalasset.canton.participant.admin.data.ActiveContract
import com.digitalasset.canton.participant.admin.party.PartyManagementServiceError.GetRemoteAcsFailed
import com.digitalasset.canton.topology.Party
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{HasTempDirectory, config}

import java.util.Base64
import scala.util.Random

/** get_remote_acs with ACS messages above the sequencer channel's size limit (10 MiB by default):
  *   - A batch of contracts above the limit is split, so that it replicates.
  *   - A single contract above the limit cannot be sent: get_remote_acs fails within seconds with
  *     the cause, also when called again. As a transaction cannot create such a contract under the
  *     same limit, the test lowers the limit to 4 MiB after creating it and before freezing the
  *     party: the replication applies the limit in force at the freezing time.
  *
  * Participant1 and participant3 are the source participants of the two cases, participant2 is the
  * target participant.
  */
final class GetRemoteAcsOversizeAcsBatchIntegrationTestPostgres
    extends CommunityIntegrationTest
    with HasTempDirectory
    with SharedEnvironment {

  registerPlugin(new UseBftSequencer(loggerFactory))
  registerPlugin(new UsePostgres(loggerFactory))

  // 4 contracts of 4 MiB of Base64 text of random bytes: one ACS batch of about 16 MiB.
  private var alice: Party = _
  // A single contract of 6 MiB of text, above the lowered limit.
  private var bob: Party = _

  private val lowMaxRequestSize = NonNegativeInt.tryCreate(4 * 1024 * 1024)

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P3_S1M1
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, daName)
        participants.all.dars.upload(CantonExamplesPath)

        alice =
          participant1.parties.testing.enable("alice", synchronizeParticipants = Seq(participant2))
        bob =
          participant3.parties.testing.enable("bob", synchronizeParticipants = Seq(participant2))
      }

  /** Writes the ACS to a temporary file, which it returns. */
  private def getRemoteAcs(party: Party, source: LocalParticipantReference)(implicit
      env: TestConsoleEnvironment
  ): File = {
    import env.*
    val file = tempDirectory.toTempFile(s"canton-remote-acs-${party.uid.identifier.str}.gz").file
    participant2.parties.get_remote_acs(
      Seq(party.partyId),
      daId,
      source,
      participant2.parties.get_party_freezing_time(party.partyId, daId),
      getRemoteAcsFilePath = file.toString,
      timeout = config.NonNegativeDuration.ofSeconds(60),
    )
    file
  }

  "Create large contracts and freeze the parties on P2" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val alicePayer = participant1.parties.testing.enable("alicePayer")
      (1 to 4).foreach { _ =>
        val text = Base64.getEncoder.encodeToString(Random.nextBytes(3 * 1024 * 1024))
        IouSyntax.createIou(participant1)(alicePayer, alice, currency = text)
      }
      freezeParty(
        alice,
        partyParticipant = participant1,
        targetParticipant = participant2,
        synchronizerId = daId,
        observers = Seq(participant1, participant2),
      ).discard

      val bobPayer = participant3.parties.testing.enable("bobPayer")
      IouSyntax.createIou(participant3)(bobPayer, bob, currency = "x" * 6 * 1024 * 1024)
      synchronizerOwners1.foreach(
        _.topology.synchronizer_parameters
          .propose_update(daId, _.update(maxRequestSize = lowMaxRequestSize))
      )
      eventually() {
        forAll(participants.all)(
          _.topology.synchronizer_parameters.latest(daId).maxRequestSize shouldBe lowMaxRequestSize
        )
      }
      freezeParty(
        bob,
        partyParticipant = participant3,
        targetParticipant = participant2,
        synchronizerId = daId,
        observers = Seq(participant3, participant2),
      ).discard
  }

  "get_remote_acs splits an ACS batch above the limit per message" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val file = getRemoteAcs(alice, participant1)
      ActiveContract.fromFile(file, Long.MaxValue).value.size shouldBe 4
  }

  "get_remote_acs fails at once for a contract above the limit per message" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val limit = lowMaxRequestSize.unwrap
      // Each call fails within seconds with the source participant's cause; a call that retried
      // would time out instead.
      (1 to 2).foreach(attempt =>
        clue(s"Attempt $attempt")(
          loggerFactory.assertThrowsAndLogsUnordered[CommandFailure](
            getRemoteAcs(bob, participant3),
            _.shouldBeCommandFailure(GetRemoteAcsFailed, "cannot send the ACS"),
            _.errorMessage should include(
              s"Source participant ${participant3.id} cannot send the ACS"
            ),
            _.warningMessage should (include("(ordinal 0) cannot be sent") and
              include(s"above the limit of $limit bytes that the receiving member decompresses")),
          )
        )
      )
      // The source participant otherwise keeps waiting for the target participant on a sequencer
      // channel. If it has reconnected, the sequencer logs the end of that channel.
      loggerFactory.assertLogsUnorderedOptional(
        participant3.stop(),
        LogEntryOptionality.OptionalMany -> (_.message should include(
          "CANCELLED: client cancelled"
        )),
      )
  }
}
