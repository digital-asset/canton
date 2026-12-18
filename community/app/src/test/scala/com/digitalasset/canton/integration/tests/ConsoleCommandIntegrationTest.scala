// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests

import com.daml.ledger.api.v2.EventOuterClass
import com.daml.ledger.api.v2.value.Identifier
import com.daml.scalautil.Statement.discard
import com.digitalasset.canton.BigDecimalImplicits.DoubleToBigDecimal
import com.digitalasset.canton.admin.api.client.data.TemplateId
import com.digitalasset.canton.console.{CommandFailure, LocalParticipantReference}
import com.digitalasset.canton.examples.java.iou.{Amount, Iou}
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.util.EntitySyntax
import com.digitalasset.canton.topology.{PartyId, SequencerId, UniqueIdentifier}
import com.digitalasset.canton.{SequencerAlias, SynchronizerAlias}
import org.scalatest.OptionValues

import java.net.URI
import scala.jdk.CollectionConverters.*

trait ConsoleCommandIntegrationTest
    extends CommunityIntegrationTest
    with IsolatedEnvironments
    with HasCycleUtils
    with EntitySyntax
    with OptionValues {

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1_S2M2
      .withSetup(env => initializeParties(env))

  override val defaultParticipant: String = "participant1"

  private val testParty = "consoleCommandTestParty"

  private def initializeParties(implicit env: TestConsoleEnvironment): Unit = {
    import env.*

    // Setup participant1
    participant1.synchronizers.connect_local_bft(Seq(sequencer1, sequencer2), daName)
    utils.retry_until_true(participant1.synchronizers.active(daName))
    participant1.dars.upload(CantonExamplesPath)
    participant1.parties.enable(name = testParty)
  }

  "the command enable" should {

    "fail when a party name with length > 185 is given" in { implicit env =>
      import env.*

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant1.parties.enable("a" * 186),
        _.errorMessage should include("maximum length of 185"),
      )
    }

    "succeed when party name has length 185" in { implicit env =>
      import env.*
      participant1.parties.enable("a" * 185)
    }
  }

  "the command allocate" should {
    "succeed when party name has length at most 185" in { implicit env =>
      // see commands in `UniqueIdentifier` for why this will fail with party names of length >185
      import env.*
      participant1.ledger_api.parties.allocate("a" * 185, synchronizerId = daId.logical)
    }
  }

  "the command modify" should {
    "fail when attempting to configure the SynchronizerAlias" in { implicit env =>
      import env.*
      participant1.synchronizers.connect_local(sequencer1, alias = daName)
      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant1.synchronizers
          .modify(daName, _.copy(synchronizerAlias = SynchronizerAlias.tryCreate("da2"))),
        _.errorMessage should include(
          "We don't support modifying the synchronizer alias of a SynchronizerConnectionConfig"
        ),
      )

    }

    "fail when attempting to modify a sequencer connection with an unknown alias" in {
      implicit env =>
        import env.*
        participant1.synchronizers.connect_local(sequencer1, alias = daName)
        val unknownAlias = SequencerAlias.tryCreate("unknownSequencer")

        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant1.synchronizers.modify(
            daName,
            config =>
              config.copy(sequencerConnections =
                config.sequencerConnections
                  .modify(unknownAlias, identity)
                  .value
              ),
          ),
          _.errorMessage should include(
            s"Sequencer alias $unknownAlias not found in the sequencer connections"
          ),
        )
    }
  }

  "the command modify_sequencer_connection" should {
    "fail when attempting to modify a sequencer connection with an unknown alias" in {
      implicit env =>
        import env.*
        participant1.synchronizers.connect_local(sequencer1, alias = daName)
        val unknownAlias = SequencerAlias.tryCreate("unknownSequencer")

        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant1.synchronizers.modify_sequencer_connection(daName, unknownAlias, identity),
          _.errorMessage should include(
            s"Sequencer alias $unknownAlias not found in the sequencer connections"
          ),
        )
    }

    "fail when attempting to modify the sequencer alias" in { implicit env =>
      import env.*
      participant1.synchronizers.connect_local(sequencer1, alias = daName)
      val sequencerAlias =
        participant1.synchronizers.config(daName).value.sequencerConnections.default.sequencerAlias

      loggerFactory.assertThrowsAndLogs[CommandFailure](
        participant1.synchronizers.modify_sequencer_connection(
          daName,
          sequencerAlias,
          _.withAlias(SequencerAlias.tryCreate("otherSequencer")),
        ),
        _.errorMessage should include(
          "SequencerAlias in the Map must match SequencerConnection.sequencerAlias"
        ),
      )
    }

    "modify only the sequencer connection with the specified alias" in { implicit env =>
      import env.*
      participant1.synchronizers.disconnect(daName)
      val sequencer1Alias = SequencerAlias.tryCreate(sequencer1.name)
      val sequencer2Alias = SequencerAlias.tryCreate(sequencer2.name)

      val configBefore = participant1.synchronizers.config(daName).value
      val connectionsBefore = configBefore.sequencerConnections.aliasToConnection
      connectionsBefore.keySet shouldBe Set(sequencer1Alias, sequencer2Alias)

      val newConnection = connectionsBefore(sequencer2Alias)
        .addEndpoints(new URI("http://localhost:1"))
        .valueOrFail("add endpoint")

      participant1.synchronizers.modify_sequencer_connection(
        daName,
        sequencer2Alias,
        _ => newConnection,
      )

      val configAfter = participant1.synchronizers.config(daName).value
      val connectionsAfter = configAfter.sequencerConnections.aliasToConnection
      connectionsAfter(sequencer2Alias) shouldBe newConnection
      connectionsAfter(sequencer1Alias) shouldBe connectionsBefore(sequencer1Alias)
      configAfter shouldBe configBefore.copy(
        sequencerConnections = configBefore.sequencerConnections
          .modify(sequencer2Alias, _ => newConnection)
          .value
      )
    }

    "fail when attempting to modify a sequencer connection with an unknown sequencer id" in {
      implicit env =>
        import env.*
        val unknownSequencerId =
          SequencerId(UniqueIdentifier.tryCreate("unknownSequencer", sequencer1.id.namespace))

        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant1.synchronizers
            .modify_sequencer_connection(daName, unknownSequencerId, identity),
          _.errorMessage should include(
            s"Sequencer id $unknownSequencerId not found in the sequencer connections"
          ),
        )
    }

    "fail when attempting to modify the sequencer alias of a connection selected by sequencer id" in {
      implicit env =>
        import env.*

        loggerFactory.assertThrowsAndLogs[CommandFailure](
          participant1.synchronizers.modify_sequencer_connection(
            daName,
            sequencer1.id,
            _.withAlias(SequencerAlias.tryCreate("otherSequencer")),
          ),
          _.errorMessage should include(
            "SequencerAlias in the Map must match SequencerConnection.sequencerAlias"
          ),
        )
    }

    "modify only the sequencer connection with the given sequencer id" in { implicit env =>
      import env.*
      participant1.synchronizers.disconnect(daName)
      val sequencer1Alias = SequencerAlias.tryCreate(sequencer1.name)
      val sequencer2Alias = SequencerAlias.tryCreate(sequencer2.name)

      val configBefore = participant1.synchronizers.config(daName).value
      val connectionsBefore = configBefore.sequencerConnections.aliasToConnection
      connectionsBefore.keySet shouldBe Set(sequencer1Alias, sequencer2Alias)
      connectionsBefore(sequencer1Alias).sequencerId shouldBe Some(sequencer1.id)
      connectionsBefore(sequencer2Alias).sequencerId shouldBe Some(sequencer2.id)

      val newConnection = connectionsBefore(sequencer2Alias)
        .addEndpoints(new URI("http://localhost:1"))
        .valueOrFail("add endpoint")

      participant1.synchronizers.modify_sequencer_connection(
        daName,
        sequencer2.id,
        _ => newConnection,
      )

      val configAfter = participant1.synchronizers.config(daName).value
      val connectionsAfter = configAfter.sequencerConnections.aliasToConnection
      connectionsAfter(sequencer2Alias) shouldBe newConnection
      connectionsAfter(sequencer1Alias) shouldBe connectionsBefore(sequencer1Alias)
      configAfter shouldBe configBefore.copy(
        sequencerConnections = configBefore.sequencerConnections
          .modify(sequencer2.id, _ => newConnection)
          .value
      )
    }
  }

  "the command list_connected" should {
    "include the sequencer connections of the connected synchronizer" in { implicit env =>
      import env.*
      val sequencer1Alias = SequencerAlias.tryCreate(sequencer1.name)
      val sequencer2Alias = SequencerAlias.tryCreate(sequencer2.name)

      val result = participant1.synchronizers.list_connected().loneElement
      result.synchronizerAlias shouldBe daName
      result.physicalSynchronizerId shouldBe daId
      result.healthy shouldBe true

      val connections = result.sequencerConnections.value
      connections shouldBe participant1.synchronizers.config(daName).value.sequencerConnections
      connections.aliasToConnection.keySet shouldBe Set(sequencer1Alias, sequencer2Alias)
      connections.aliasToConnection.values.flatMap(_.sequencerId).toSet shouldBe Set(
        sequencer1.id,
        sequencer2.id,
      )
    }
  }

  "the command acs.of_all" should {
    "succeed when never connected to a synchronizer" in { implicit env =>
      import env.*

      val acsSize = participant1.ledger_api.state.acs.count()
      acsSize shouldBe 0
    }

    "succeed when disconnected from a synchronizer" in { implicit env =>
      import env.*

      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      val acsCountBefore = participant1.ledger_api.state.acs.count()
      createCycleContract(participant1, participant1.adminParty, "cycle contract p1 p2")
      participant1.synchronizers.disconnect(daName)

      val acsCountAfter = participant1.ledger_api.state.acs.count()
      (acsCountAfter - acsCountBefore) shouldBe 1
    }

    "succeed when there are only admin parties" in { implicit env =>
      import env.*

      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      val acsCountBefore = participant1.ledger_api.state.acs.count()
      createCycleContract(participant1, participant1.adminParty, "cycle contract p1 p2")
      val acsCountAfter = participant1.ledger_api.state.acs.count()

      (acsCountAfter - acsCountBefore) shouldBe 1
    }

    "succeed when parties are allocated" in { implicit env =>
      import env.*

      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      val alice: String = "Alice"
      participant1.ledger_api.parties.allocate(alice)
      eventually() {
        val plist1 = participant1.parties.list(alice)
        plist1 should have length 1
        plist1.map(_.party.toProtoPrimitive) contains alice
      }

      val acsCountBefore = participant1.ledger_api.state.acs.count()
      createCycleContract(participant1, alice.toPartyId(), "cycle contract p1 alice")
      val acsCountAfter = participant1.ledger_api.state.acs.count()

      (acsCountAfter - acsCountBefore) shouldBe 1
    }
  }

  "the command acs.of_party" should {
    val alice: String = "Alice"

    "succeed when never connected to a synchronizer" in { implicit env =>
      import env.*

      participant1.ledger_api.parties.allocate(alice)

      participant1.ledger_api.state.acs.of_party(alice.toPartyId()) shouldBe empty
      participant1.ledger_api.state.acs.of_party(participant1.adminParty) shouldBe empty
    }

    "succeed when disconnected from a synchronizer" in { implicit env =>
      import env.*

      participant1.ledger_api.parties.allocate(alice)
      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      val acsP1Before = participant1.ledger_api.state.acs.of_party(alice.toPartyId())
      createCycleContract(participant1, alice.toPartyId(), "cycle contract p1 p2")

      participant1.synchronizers.disconnect(daName)

      val acsP1After = participant1.ledger_api.state.acs.of_party(alice.toPartyId())
      (acsP1After.size - acsP1Before.size) shouldBe 1
    }

    "succeed when there are only admin parties" in { implicit env =>
      import env.*

      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      val acsBefore = participant1.ledger_api.state.acs.of_party(participant1.adminParty)
      createCycleContract(participant1, participant1.adminParty, "cycle contract p1 p2")
      val acsAfter = participant1.ledger_api.state.acs.of_party(participant1.adminParty)

      (acsAfter.size - acsBefore.size) shouldBe 1
    }

    "succeed when parties are allocated" in { implicit env =>
      import env.*

      val aliceId = participant1.parties.enable(alice)

      val acsBefore = participant1.ledger_api.state.acs.of_party(aliceId)

      // Deliberately connecting to the synchronizer after enabling the alice party.
      // This tests whether the party can be enabled without a synchronizer connection and
      // and whether it can be used immediately after connecting.
      participant1.synchronizers.connect_local(sequencer1, alias = daName)

      createCycleContract(participant1, aliceId, "cycle contract p1 alice")
      val acsAfter = participant1.ledger_api.state.acs.of_party(aliceId)

      (acsAfter.size - acsBefore.size) shouldBe 1
    }
  }

  "the service ledger_api.event_query" should {

    def createIou(
        actAs: PartyId,
        participant: LocalParticipantReference,
        payer: PartyId,
        owner: PartyId,
        amount: Amount,
    ): EventOuterClass.CreatedEvent =
      participant.ledger_api.javaapi.commands
        .submit(
          actAs = Seq(actAs),
          commands = new Iou(
            payer.toProtoPrimitive,
            owner.toProtoPrimitive,
            amount,
            List.empty.asJava,
          ).create
            .commands()
            .asScala
            .toSeq,
        )
        .getEvents
        .asScala
        .loneElement
        .toProtoEvent
        .getCreated

    "retrieve events by contract id" in { implicit env =>
      import env.*
      val testPartyId = testParty.toPartyId(participant1)
      val expected = createIou(
        actAs = testPartyId,
        participant = participant1,
        payer = testPartyId,
        owner = testPartyId,
        amount = new Amount(100.0.toBigDecimal, "USD"),
      )
      val actual = participant1.ledger_api.javaapi.event_query
        .by_contract_id(expected.getContractId, Seq(testPartyId))
        .getCreated
        .getCreatedEvent
      actual shouldBe expected
    }

    "template id primitive mapping" in { implicit env =>
      discard(env)
      val expected = Iou.TEMPLATE_ID_WITH_PACKAGE_ID
      val actual = TemplateId.fromJavaIdentifier(expected).toJavaIdentifier
      actual shouldBe expected
    }

    "template id identifier mapping" in { implicit env =>
      discard(env)
      val expected = Identifier("p1", "m1", "e1")
      val actual = TemplateId.fromIdentifier(expected).toIdentifier
      actual shouldBe expected
    }
  }
}

class ConsoleCommandIntegrationTestDefault extends ConsoleCommandIntegrationTest {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))
}

//class ConsoleCommandIntegrationTestPostgres extends ConsoleCommandIntegrationTest {
//  registerPlugin(new UsePostgres(loggerFactory))
//  registerPlugin(new UseBftSequencer(loggerFactory))
//}
