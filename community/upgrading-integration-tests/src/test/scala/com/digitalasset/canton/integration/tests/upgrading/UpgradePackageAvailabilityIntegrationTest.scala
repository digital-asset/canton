// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.upgrading

import com.daml.ledger.api.v2.value.Identifier.toJavaProto
import com.daml.ledger.javaapi.data.DisclosedContract
import com.digitalasset.canton.BaseTest.cantonTestExternalParties
import com.digitalasset.canton.admin.api.client.data.TemplateId.fromJavaIdentifier
import com.digitalasset.canton.console.CommandFailure
import com.digitalasset.canton.crypto.CryptoPureApi
import com.digitalasset.canton.damltests.upgrade.v1.java as v1
import com.digitalasset.canton.damltests.upgrade.v1.java.upgrade.Quote
import com.digitalasset.canton.damltests.upgrade.v2.java as v2
import com.digitalasset.canton.damltests.upgradeck.v1.java as v1ck
import com.digitalasset.canton.damltests.upgradeck.v2.java as v2ck
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UsePostgres,
  UseProgrammableSequencer,
}
import com.digitalasset.canton.integration.tests.security.SecurityTestHelpers
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  HasCycleUtils,
  SharedEnvironment,
}
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.participant.ledger.api.client.JavaDecodeUtil
import com.digitalasset.canton.synchronizer.sequencer.{
  HasProgrammableSequencer,
  ProgrammableSequencer,
  SendDecision,
}
import com.digitalasset.canton.topology.{Member, Party}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.daml.lf.data.Ref

import java.util.Optional
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** Primary concern is ensuring that correct packages are vetted and used when upgrading
  */
class UpgradePackageAvailabilityIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with HasProgrammableSequencer
    with HasCycleUtils
    with SecurityTestHelpers {

  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))
  registerPlugin(new UseProgrammableSequencer(getClass.toString, loggerFactory))

  private var alice: Party = _
  private var bob: Party = _
  private var charlie: Party = _
  private var dan: Party = _

  private val pureCryptoRef: AtomicReference[CryptoPureApi] = new AtomicReference[CryptoPureApi]()
  override def pureCrypto: CryptoPureApi = pureCryptoRef.get()

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P4_S1M1.withSetup { implicit env =>
      import env.*

      participants.all.synchronizers.connect_local(sequencer1, alias = daName)

      alice = participant1.parties.testing.enable("alice")

      bob = participant2.parties.testing.enable("bob")

      charlie = participant3.parties.testing.enable("charlie")

      dan = participant4.parties.testing.enable("dan")

      // Participant 1 (alice) has V1 and V2 loaded
      participant1.dars.upload(UpgradingBaseTest.UpgradeV1)
      participant1.dars.upload(UpgradingBaseTest.UpgradeV2)
      participant1.dars.upload(UpgradingBaseTest.UpgradeCKV1)
      participant1.dars.upload(UpgradingBaseTest.UpgradeCKV2)

      // Participant 2 (bob) also has V1 and V2 loaded
      participant2.dars.upload(UpgradingBaseTest.UpgradeV1)
      participant2.dars.upload(UpgradingBaseTest.UpgradeV2)

      // Participant 3 (charlie) has loaded V1 and V2 loaded but has then unvetted V1
      participant3.dars.upload(UpgradingBaseTest.UpgradeV1)
      participant3.dars.upload(UpgradingBaseTest.UpgradeV2)
      participant3.topology.vetted_packages.propose_delta(
        participant3,
        removes = Seq(Ref.PackageId.assertFromString(v1.upgrade.Quote.PACKAGE_ID)),
        store = daId,
      )

      // Participant 4 (dan) has only ever had V2 loaded
      participant4.dars.upload(UpgradingBaseTest.UpgradeV2)
      participant4.dars.upload(UpgradingBaseTest.UpgradeCKV2)

      pureCryptoRef.set(sequencer1.crypto.pureCrypto)
    }

  private def discloseQuote(
      value: Long,
      observer: Option[Party] = None,
  )(implicit env: FixtureParam): (v2.upgrade.Quote.ContractId, DisclosedContract) = {

    import env.*

    val quoteV1Cid = JavaDecodeUtil
      .decodeAllCreated(v1.upgrade.Quote.COMPANION)(
        participant1.ledger_api.javaapi.commands.submit(
          Seq(alice),
          new Quote(
            Seq(alice.toProtoPrimitive).asJava,
            observer.map(_.toProtoPrimitive).toList.asJava,
            "S1",
            value,
          ).create.commands.overridePackageId(v1.upgrade.Quote.PACKAGE_ID).asScala.toSeq,
        )
      )
      .loneElement
      .id

    val disclosedQuote = {
      val createdEvent = eventually() {
        participant1.ledger_api.state.acs
          .active_contracts_of_party(
            alice,
            filterTemplates = Seq(fromJavaIdentifier(v1.upgrade.Quote.COMPANION.TEMPLATE_ID)),
            includeCreatedEventBlob = true,
          )
          .flatMap(_.createdEvent)
          .filter(_.contractId == quoteV1Cid.contractId)
          .loneElement
      }

      val synchronizerId = participant1.ledger_api.javaapi.event_query
        .by_contract_id(quoteV1Cid.contractId, Seq(alice))
        .getCreated
        .getSynchronizerId

      new com.daml.ledger.javaapi.data.DisclosedContract(
        createdEvent.createdEventBlob,
        synchronizerId,
        Optional.of(
          com.daml.ledger.javaapi.data.Identifier
            .fromProto(toJavaProto(createdEvent.templateId.value))
        ),
        Optional.of(createdEvent.contractId),
      )
    }

    val quoteV2Cid: v2.upgrade.Quote.ContractId =
      new v2.upgrade.Quote.ContractId(quoteV1Cid.contractId)

    (quoteV2Cid, disclosedQuote)
  }

  private def discloseCK()(implicit
      env: FixtureParam
  ): (v2ck.upgradeck.UpgradingCK.ContractId, DisclosedContract) = {

    import env.*

    val upgradingCid = JavaDecodeUtil
      .decodeAllCreated(v1ck.upgradeck.UpgradingCK.COMPANION)(
        participant1.ledger_api.javaapi.commands.submit(
          Seq(alice),
          new v1ck.upgradeck.UpgradingCK(
            alice.toProtoPrimitive,
            alice.toProtoPrimitive,
            Random.nextLong(),
          ).create.commands.overridePackageId(v1ck.upgradeck.UpgradingCK.PACKAGE_ID).asScala.toSeq,
        )
      )
      .loneElement
      .id

    val disclosedCK = {
      val activeContract = eventually() {
        participant1.ledger_api.state.acs
          .active_contracts_of_party(
            alice,
            filterTemplates =
              Seq(fromJavaIdentifier(v1ck.upgradeck.UpgradingCK.COMPANION.TEMPLATE_ID)),
            includeCreatedEventBlob = true,
          )
          .filter(_.createdEvent.exists(_.contractId == upgradingCid.contractId))
          .loneElement
      }

      val createdEvent = activeContract.createdEvent.value

      new DisclosedContract(
        createdEvent.createdEventBlob,
        activeContract.synchronizerId,
        Optional.of(
          com.daml.ledger.javaapi.data.Identifier
            .fromProto(toJavaProto(createdEvent.templateId.value))
        ),
        Optional.of(createdEvent.contractId),
      )
    }

    val ckV2Cid: v2ck.upgradeck.UpgradingCK.ContractId =
      new v2ck.upgradeck.UpgradingCK.ContractId(upgradingCid.contractId)

    (ckV2Cid, disclosedCK)
  }

  "Upgrading" when {

    "Use upgraded package for views that have a fetch action description" in { implicit env =>
      import env.*

      val (quoteCid, _) = discloseQuote(99, observer = Some(bob))

      val fetchQuoteCid = JavaDecodeUtil
        .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
          participant2.ledger_api.javaapi.commands.submit(
            Seq(bob),
            new v2.upgrade.FetchQuote(
              bob.toProtoPrimitive,
              bob.toProtoPrimitive,
              bob.toProtoPrimitive,
            ).create.commands.overridePackageId(v2.upgrade.FetchQuote.PACKAGE_ID).asScala.toSeq,
          )
        )
        .loneElement
        .id

      // When Bob selects the quote Alice should find out about the fetch, but not the exercise
      participant2.ledger_api.javaapi.commands.submit(
        Seq(bob),
        fetchQuoteCid
          .exerciseFQ_RawFetch(quoteCid)
          .commands
          .overridePackageId(v2.upgrade.FetchQuote.PACKAGE_ID)
          .asScala
          .toSeq,
      )

      // Fetch events are not observable via the ledger API but if the V1 package id was used
      // a model conformance error would be produced on view reconstruction.

      succeed
    }

    "Not require that the V1 package is vetted in order to be able to confirm V2 package use" in {
      implicit env =>
        import env.*

        val (quoteCid, disclosedQuote) = discloseQuote(100)

        val fetchQuoteCid = JavaDecodeUtil
          .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
            participant3.ledger_api.javaapi.commands.submit(
              Seq(charlie),
              new v2.upgrade.FetchQuote(
                charlie.toProtoPrimitive,
                charlie.toProtoPrimitive,
                charlie.toProtoPrimitive,
              ).create.commands.overridePackageId(v2.upgrade.FetchQuote.PACKAGE_ID).asScala.toSeq,
            )
          )
          .loneElement
          .id

        participant3.ledger_api.javaapi.commands.submit(
          Seq(charlie),
          fetchQuoteCid
            .exerciseFQ_ExFetch(quoteCid)
            .commands
            .overridePackageId(v2.upgrade.FetchQuote.PACKAGE_ID)
            .asScala
            .toSeq,
          disclosedContracts = Seq(disclosedQuote),
        )

        succeed
    }

    "Not require the V1 package to submit a V1 contract used in a V2 context" in { implicit env =>
      import env.*
      val (quoteCid, disclosedQuote) = discloseQuote(101)

      val fetchQuoteCid = JavaDecodeUtil
        .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
          participant4.ledger_api.javaapi.commands.submit(
            Seq(dan),
            new v2.upgrade.FetchQuote(
              dan.toProtoPrimitive,
              dan.toProtoPrimitive,
              dan.toProtoPrimitive,
            ).create.commands.asScala.toSeq,
          )
        )
        .loneElement
        .id

      // Submission will fail if V1 package is needed
      participant4.ledger_api.javaapi.commands.submit(
        Seq(dan),
        fetchQuoteCid.exerciseFQ_ExFetch(quoteCid).commands.asScala.toSeq,
        disclosedContracts = Seq(disclosedQuote),
      )

      succeed
    }

    "Not require the V1 package to submit a V1 keyed contract used in a V2 context" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      implicit env =>
        import env.*
        val (ckCid, disclosedCK) = discloseCK()

        // Submission will fail if V1 package is needed
        participant4.ledger_api.javaapi.commands.submit(
          Seq(dan),
          ckCid.exerciseGetCK(dan.toLf).commands.asScala.toSeq,
          disclosedContracts = Seq(disclosedCK),
        )
    }

    "Not require the V1 package to observe a V1 keyed contract used in a V2 context" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      implicit env =>
        import env.*
        val (ckCid, disclosedCK) = discloseCK()

        // Submission will fail if V1 package is needed
        val ownedCid = JavaDecodeUtil
          .decodeAllCreated(v2ck.upgradeck.UpgradingCK.COMPANION)(
            participant1.ledger_api.javaapi.commands.submit(
              Seq(alice),
              ckCid.exerciseChangeOwnerCK(dan.toLf).commands.asScala.toSeq,
              disclosedContracts = Seq(disclosedCK),
            )
          )
          .loneElement
          .id

        // The owned contract is V2
        eventually() {
          participant4.ledger_api.state.acs
            .active_contracts_of_party(
              dan,
              filterTemplates =
                Seq(fromJavaIdentifier(v1ck.upgradeck.UpgradingCK.COMPANION.TEMPLATE_ID)),
            )
            .filter(_.createdEvent.exists(_.contractId == ownedCid.contractId))
            .loneElement
        }
    }

    "Not require the V1 package to confirm a V1 keyed contract used in a V2 context" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      implicit env =>
        import env.*

        // Create a contract reader with Dan as the confirming party.
        val getCKCid = JavaDecodeUtil
          .decodeAllCreated(v2ck.upgradeck.GetUpgradingCK.COMPANION)(
            participant4.ledger_api.javaapi.commands.submit(
              Seq(dan),
              new v2ck.upgradeck.GetUpgradingCK(
                dan.toProtoPrimitive,
                alice.toProtoPrimitive,
              ).create.commands.asScala.toSeq,
            )
          )
          .loneElement
          .id

        // Create a V1 CK contract
        val (ckCid, _) = discloseCK()

        // Bob as a confirmer will fail the TX if the V1 package is required.
        participant1.ledger_api.javaapi.commands.submit(
          Seq(alice),
          getCKCid.exerciseCallGetCK(ckCid).commands().asScala.toSeq,
        )

    }

    "Not require the V1 package to observe the use of a disclosed V1 contract used in a V2 context" in {
      implicit env =>
        import env.*
        val (quoteCid, disclosedQuote) = discloseQuote(102)

        val fetchQuoteCid = JavaDecodeUtil
          .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
            participant1.ledger_api.javaapi.commands.submit(
              Seq(alice),
              new v2.upgrade.FetchQuote(
                alice.toProtoPrimitive,
                alice.toProtoPrimitive,
                dan.toProtoPrimitive,
              ).create.commands.asScala.toSeq,
            )
          )
          .loneElement
          .id

        // When the observer (dan) attempts to validate the confirmed transaction
        // it will fail if the V1 package is required.
        participant1.ledger_api.javaapi.commands.submit(
          Seq(alice),
          fetchQuoteCid.exerciseFQ_ConFetch(quoteCid).commands.asScala.toSeq,
          disclosedContracts = Seq(disclosedQuote),
        )

        succeed
    }

    "Not require the V1 package to confirm the use of a disclosed V1 contract used in a V2 context" in {
      implicit env =>
        import env.*
        val (quoteCid, disclosedQuote) = discloseQuote(102)

        val aliceFetchQuoteCid = JavaDecodeUtil
          .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
            participant1.ledger_api.javaapi.commands.submit(
              Seq(alice),
              new v2.upgrade.FetchQuote(
                alice.toProtoPrimitive,
                alice.toProtoPrimitive,
                dan.toProtoPrimitive,
              ).create.commands.asScala.toSeq,
            )
          )
          .loneElement
          .id

        val aliceDanFetchQuoteCid = JavaDecodeUtil
          .decodeAllCreated(v2.upgrade.FetchQuote.COMPANION)(
            participant4.ledger_api.javaapi.commands.submit(
              Seq(dan),
              aliceFetchQuoteCid.exerciseFQ_ObserverConfirms().commands.asScala.toSeq,
            )
          )
          .loneElement
          .id

        // it will fail if the V1 package is required.
        participant1.ledger_api.javaapi.commands.submit(
          Seq(alice),
          aliceDanFetchQuoteCid.exerciseFQ_ConFetch(quoteCid).commands.asScala.toSeq,
          disclosedContracts = Seq(disclosedQuote),
        )

        succeed
    }

    "keyed contract upgrading <= PV37" should {

      if (cantonTestExternalParties && testedProtocolVersion <= ProtocolVersion.v37) {

        "Require the V1 package to submit a V1 keyed contract used in a V2 context" in {
          implicit env =>
            import env.*
            val (ckCid, disclosedCK) = discloseCK()

            loggerFactory.assertThrowsAndLogsSeq[CommandFailure](
              // Submission will fail if V1 package is needed
              participant4.ledger_api.javaapi.commands.submit(
                Seq(dan),
                ckCid.exerciseGetCK(dan.toLf).commands.asScala.toSeq,
                disclosedContracts = Seq(disclosedCK),
              ),
              le => {
                LogEntry.assertLogSeq(
                  Seq(
                    (
                      entry => {
                        entry.errorMessage should include regex raw"(?s)INVALID_ARGUMENT/FAILED_TO_PREPARE_TRANSACTION.*The participant failed to prepare the transaction: Could not find key creation package"
                      },
                      "E1",
                    )
                  )
                )(le)
              },
            )
        }

        "Abstain if the key creation package is not available locally" in { implicit env =>
          import env.*

          val sequencer = getProgrammableSequencer(sequencer1.name)

          // Create a contract reader with Dan as the confirming party.
          val getCKCid = JavaDecodeUtil
            .decodeAllCreated(v2ck.upgradeck.GetUpgradingCK.COMPANION)(
              participant4.ledger_api.javaapi.commands.submit(
                Seq(dan),
                new v2ck.upgradeck.GetUpgradingCK(
                  dan.toProtoPrimitive,
                  alice.toProtoPrimitive,
                ).create.commands.asScala.toSeq,
              )
            )
            .loneElement
            .id

          // Create a V1 CK contract
          val (ckCid, _) = discloseCK()

          val responses = new TrieMap[Member, Seq[String]]()

          sequencer.setPolicy_("watch messages")({ request =>
            responses.addAll(
              ProgrammableSequencer.confirmationResponsesKind(Map(request.sender -> Seq(request)))
            )
            SendDecision.Process
          })

          val ledgerEnd = participant1.ledger_api.state.end()

          // Bob as a confirmer will abstain the TX if the V1 package is required.
          participant1.ledger_api.javaapi.commands.submit_async(
            Seq(alice),
            getCKCid.exerciseCallGetCK(ckCid).commands().asScala.toSeq,
          )

          eventually() {
            responses.get(participant4.id.member) shouldBe Some(Seq("LocalAbstain"))
          }

          val completionStatus =
            participant1.ledger_api.completions.list(alice, 1, ledgerEnd).loneElement.status.value

          completionStatus.code shouldBe io.grpc.Status.Code.FAILED_PRECONDITION.value()
          completionStatus.message should include regex raw"(?s)Failed to compute externally signed hash due to missing legacy key package.*${v1ck.upgradeck.UpgradingCK.PACKAGE_ID}"

          sequencer.resetPolicy()
        }

        "Allow the submission of a V1 keyed contract used in a V2 context if the V1 package is available" in {
          implicit env =>
            import env.*

            val (ckCid, disclosedCK) = discloseCK()

            participant1.ledger_api.javaapi.commands.submit(
              Seq(alice),
              ckCid.exerciseGetCK(alice.toLf).commands.asScala.toSeq,
              disclosedContracts = Seq(disclosedCK),
            )

        }

        "Confirm if the key creation package is available locally" in { implicit env =>
          import env.*

          val sequencer = getProgrammableSequencer(sequencer1.name)

          // Create a contract reader with Dan as the confirming party.
          val getCKCid = JavaDecodeUtil
            .decodeAllCreated(v2ck.upgradeck.GetUpgradingCK.COMPANION)(
              participant1.ledger_api.javaapi.commands.submit(
                Seq(alice),
                new v2ck.upgradeck.GetUpgradingCK(
                  alice.toProtoPrimitive,
                  alice.toProtoPrimitive,
                ).create.commands.asScala.toSeq,
              )
            )
            .loneElement
            .id

          // Create a V1 CK contract
          val (ckCid, _) = discloseCK()

          val responses = new TrieMap[Member, Seq[String]]()

          sequencer.setPolicy_("watch messages")({ request =>
            responses.addAll(
              ProgrammableSequencer.confirmationResponsesKind(Map(request.sender -> Seq(request)))
            )
            SendDecision.Process
          })

          val ledgerEnd = participant1.ledger_api.state.end()

          // Bob as a confirmer will abstain the TX if the V1 package is required.
          participant1.ledger_api.javaapi.commands.submit_async(
            Seq(alice),
            getCKCid.exerciseCallGetCK(ckCid).commands().asScala.toSeq,
          )

          eventually() {
            responses.get(participant1.id.member) shouldBe Some(Seq("LocalApprove"))
          }

          val completionStatus =
            participant1.ledger_api.completions.list(alice, 1, ledgerEnd).loneElement.status.value

          completionStatus.code shouldBe io.grpc.Status.Code.OK.value()

          sequencer.resetPolicy()
        }
      }
    }

  }

}
