// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.acs

import cats.syntax.either.*
import com.daml.ledger.api.v2 as proto
import com.daml.ledger.api.v2.completion.Completion
import com.daml.ledger.api.v2.event.CreatedEvent
import com.daml.ledger.api.v2.event.CreatedEvent.toJavaProto
import com.daml.ledger.api.v2.state_service.GetActiveContractsResponse.ContractEntry
import com.daml.ledger.api.v2.value.{Identifier, Record}
import com.daml.ledger.javaapi.data.CreatedEvent.fromProto as createdEventFromProto
import com.daml.ledger.javaapi.data.codegen.UnknownTrailingFieldPolicy
import com.digitalasset.canton.admin.api.client.commands.LedgerApiCommands.UpdateService.{
  AssignedWrapper,
  UnassignedWrapper,
}
import com.digitalasset.canton.admin.api.client.commands.LedgerApiTypeWrappers.WrappedContractEntry
import com.digitalasset.canton.admin.api.client.data.TemplateId
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.CommandErrors.GenericCommandError
import com.digitalasset.canton.console.LocalParticipantReference
import com.digitalasset.canton.crypto.TestSalt
import com.digitalasset.canton.data.ViewPosition
import com.digitalasset.canton.examples.java.iou.{Amount, GetCash, Iou}
import com.digitalasset.canton.http.LfValue
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.examples.IouSyntax
import com.digitalasset.canton.integration.util.GrpcAdminCommandSupport.{
  AdminCommandOps,
  ParticipantReferenceOps,
}
import com.digitalasset.canton.integration.util.GrpcServices.{StateService, UpdateService}
import com.digitalasset.canton.integration.util.{
  AcsInspection,
  AutomaticAssignment,
  HasCommandRunnersHelpers,
  HasReassignmentCommandsHelpers,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.ledger.api.validation.{StricterValueValidator, ValueValidator}
import com.digitalasset.canton.participant.admin.data.RepairContract
import com.digitalasset.canton.participant.util.JavaCodegenUtil.ContractIdSyntax
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.ContractIdAbsolutizer.ContractIdAbsolutizationDataV1
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.{Party, PhysicalSynchronizerId, SynchronizerId}
import com.digitalasset.canton.util.TestEngine
import com.digitalasset.canton.{BaseTest, ReassignmentCounter}
import com.digitalasset.daml.lf
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.daml.lf.transaction.test.TestNodeBuilder
import com.digitalasset.daml.lf.transaction.{CreationTime, SerializationVersion}
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion

import java.util.UUID
import scala.annotation.nowarn
import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters.*

import ActiveContractsIntegrationTestBase.*

@nowarn("msg=Marked as deprecated in proto file")
abstract class ActiveContractsIntegrationTestBase(enableAllLedgerApiReassignments: Boolean = false)
    extends CommunityIntegrationTest
    with SharedEnvironment
    with AcsInspection
    with HasReassignmentCommandsHelpers
    with HasCommandRunnersHelpers {

  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(Set("sequencer1"), Set("sequencer2"), Set("sequencer3"))
          .map(_.map(InstanceName.tryCreate))
      ),
    )
  )

  private var party1a: Party = _
  private var party1b: Party = _
  private var party2: Party = _

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1_S1M1
      .addConfigTransform(ConfigTransforms.disableAutomaticAssignment)
      .addConfigTransforms(
        // Ensure reassignments are not tripped up by some participants being a little behind.
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.parameters.enableAllLedgerApiReassignments)
            .replace(enableAllLedgerApiReassignments)
        ),
        ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag,
      )
      .withSetup { implicit env =>
        import env.*

        val synchronizers =
          Seq(
            daId -> synchronizerOwners1,
            acmeId -> synchronizerOwners2,
            repairSynchronizerId -> synchronizerOwners3,
          )

        // Disable automatic assignment so that we really control it
        synchronizers.foreach { case (synchronizerId, owners) =>
          AutomaticAssignment.disable(owners, synchronizerId)
        }

        for {
          p <- List(participant1, participant2)
          (d, a) <- Seq(
            sequencer1 -> daName,
            sequencer2 -> acmeName,
            sequencer3 -> repairSynchronizerName,
          )
        } yield p.synchronizers.connect_local(d, alias = a)

        party1a = participant1.parties.testing.enable("party1", synchronizer = daName)
        party1b = participant1.parties.testing.enable("party1b", synchronizer = daName)
        party2 = participant2.parties.testing.enable("party2", synchronizer = daName)

        Seq(acmeName, repairSynchronizerName).foreach { alias =>
          participant1.parties.testing.also_enable(party1a, synchronizer = alias)
          participant1.parties.testing.also_enable(party1b, synchronizer = alias)
          participant2.parties.testing.also_enable(party2, synchronizer = alias)
        }

        participants.all.dars.upload(BaseTest.CantonExamplesPath, synchronizerId = daId)
        participants.all.dars.upload(BaseTest.CantonExamplesPath, synchronizerId = acmeId)
        participants.all.dars
          .upload(BaseTest.CantonExamplesPath, synchronizerId = repairSynchronizerId)
      }

  protected def getActiveContracts(
      party: Party,
      validAt: Long,
      participant: LocalParticipantReference,
      filterTemplates: Option[Seq[TemplateId]] = None,
  ): Seq[WrappedContractEntry] =
    participant.ledger_api.state.acs.of_party(
      party = party,
      activeAtOffsetO = Some(validAt),
      filterTemplates = filterTemplates.getOrElse(Nil),
    )

  private def create(
      psid: PhysicalSynchronizerId,
      signatory: Party,
      observer: Party,
  )(implicit
      env: TestConsoleEnvironment
  ): ContractData = {
    import env.*
    val (contract, createUpdate, _) =
      IouSyntax.createIouComplete(participant1, Some(psid))(signatory, observer)

    val createdEvent = createUpdate.events.head.getCreated

    ContractData(contract, createdEvent, createUpdate.recordTime.value)

  }

  private def createViaRepair(
      psid: PhysicalSynchronizerId,
      signatory: Party,
      observer: Party,
  )(implicit
      env: TestConsoleEnvironment
  ): ContractData = {
    import env.*

    val cantonContractIdVersion = CantonContractIdVersion.maxV1

    val pureCrypto = participant1.underlying.map(_.cryptoPureApi).value
    val contractIdSuffixer = new ContractIdSuffixer(pureCrypto, cantonContractIdVersion)
    val ledgerCreateTime = CreationTime.CreatedAt(env.environment.clock.now.toLf)
    val contractIdAbsolutizer =
      new ContractIdAbsolutizer(
        testedProtocolVersionValidation,
        pureCrypto,
        ContractIdAbsolutizationDataV1,
      )

    val createIou = new Iou(
      signatory.toProtoPrimitive,
      observer.toProtoPrimitive,
      // Use the numeric precision that Daml engine normalizes Ledger API values to
      new Amount(new java.math.BigDecimal(new java.math.BigInteger("1000000000000"), 10), "USD"),
      List.empty.asJava,
    )
    val lfArguments = normalize(
      StricterValueValidator
        .validateRecord(Record.fromJavaProto(createIou.toValue.toProtoRecord))
        .getOrElse(throw new IllegalStateException)
    )
    val lfTemplate = ValueValidator
      .validateIdentifier(Identifier.fromJavaProto(Iou.TEMPLATE_ID_WITH_PACKAGE_ID.toProto))
      .getOrElse(throw new IllegalStateException)
    val packageName = Ref.PackageName.assertFromString("CantonExamples")

    val unsuffixedContractId = LfContractId.V1(ExampleTransactionFactory.lfHash(1337))
    val unsuffixedCreateNode = TestNodeBuilder.create(
      id = unsuffixedContractId,
      templateId = lfTemplate,
      argument = lfArguments,
      signatories = Set(signatory.toLf),
      observers = Set(observer.toLf),
      packageName = packageName,
      // Use V1 serialization, since the template definition does not have a key
      version = TestNodeBuilder.CreateSerializationVersion.Version(SerializationVersion.V1),
    )

    val contractSalt = ContractSalt.createV1(pureCrypto)(
      transactionUuid = new UUID(1L, 1L),
      psid = psid,
      mediator = MediatorGroupRecipient(MediatorGroupIndex.one),
      viewParticipantDataSalt = TestSalt.generateSalt(1),
      createIndex = 0,
      viewPosition = ViewPosition(List.empty),
    )

    val contractHasher = TestEngine.syncContractHasher(loggerFactory, BaseTest.CantonExamplesPath)
    val contractHash =
      contractHasher.hash(unsuffixedCreateNode, contractIdSuffixer.contractHashingMethod)

    val ContractIdSuffixer.RelativeSuffixResult(suffixedCreateNode, _, _, authenticationData) =
      contractIdSuffixer
        .relativeSuffixForLocalContract(
          contractSalt,
          ledgerCreateTime,
          unsuffixedCreateNode,
          contractHash,
        )
        .valueOr(err => fail("Failed to create contract suffix: " + err))
    val suffixedFci = LfFatContractInst
      .fromCreateNode(suffixedCreateNode, ledgerCreateTime, authenticationData.toLfBytes)
    val absolutizedFci = contractIdAbsolutizer.absolutizeFci(suffixedFci).value
    val repairContract = RepairContract(
      psid,
      absolutizedFci,
      ReassignmentCounter(0),
      absolutizedFci.templateId.packageId,
    )

    val startOffset = participant1.ledger_api.state.end()
    participant1.synchronizers.disconnect_all()

    participant1.repair.add(
      psid,
      testedProtocolVersion,
      Seq(repairContract),
    )
    participant1.synchronizers.reconnect_all()
    val (createdEvent, recordTime) = eventually() {
      val endOffset = participant1.ledger_api.state.end()

      if (participant1.config.parameters.enableAllLedgerApiReassignments) {
        participant1.ledger_api.updates
          .reassignments(
            partyIds = Set(signatory),
            completeAfter = Int.MaxValue,
            beginOffsetExclusive = startOffset,
            endOffsetInclusive = Some(endOffset),
          )
          .map(reassignment =>
            reassignment.createEvents.toList.loneElement -> reassignment.reassignment.recordTime.value
          )
      } else
        participant1.ledger_api.updates
          .transactions(
            partyIds = Set(signatory),
            completeAfter = Int.MaxValue,
            beginOffsetExclusive = startOffset,
            endOffsetInclusive = Some(endOffset),
          )
          .map(transaction =>
            transaction.createEvents.toList.loneElement -> transaction.transaction.recordTime.value
          )
    }.loneElement
    val contract = Iou.Contract.fromCreatedEvent(
      createdEventFromProto(toJavaProto(createdEvent)),
      UnknownTrailingFieldPolicy.STRICT,
    )
    ContractData(contract, createdEvent, recordTime)
  }

  private def submitAssignments(
      out: UnassignedWrapper,
      submitter: Party,
      participantOverride: Option[LocalParticipantReference],
  )(implicit
      env: TestConsoleEnvironment
  ): (AssignedWrapper, Completion) =
    assign(
      reassignmentId = out.reassignmentId,
      source = SynchronizerId.tryFromString(out.source),
      target = SynchronizerId.tryFromString(out.target),
      submittingParty = submitter.toLf,
      participantOverride = participantOverride,
    )

  private def normalizeEvent(event: CreatedEvent, party: Party): CreatedEvent =
    event.copy(witnessParties = List(party.toLf))

  private def normalizeEvent(
      event: proto.reassignment.UnassignedEvent,
      party: Party,
  ): proto.reassignment.UnassignedEvent =
    event.copy(witnessParties = List(party.toLf))

  private def buildExpectedActiveContractsFromCreate(
      party: Party
  )(
      contracts: Seq[
        (CreatedEvent, SynchronizerId, ReassignmentCounter, com.google.protobuf.timestamp.Timestamp)
      ]
  ): Seq[WrappedContractEntry] =
    contracts
      .map { case (createdEvent, synchronizerId, reassignmentCounter, recordTime) =>
        proto.state_service.ActiveContract(
          createdEvent = Some(normalizeEvent(createdEvent, party)),
          synchronizerId = synchronizerId.toProtoPrimitive,
          reassignmentCounter = reassignmentCounter.v,
          recordTime = Some(recordTime),
        )
      }
      .map(proto.state_service.GetActiveContractsResponse.ContractEntry.ActiveContract.apply)
      .map(WrappedContractEntry.apply)

  private def buildExpectedActiveContractsFromAssigned(
      party: Party
  )(
      activationFromAssigned: Seq[AssignedWrapper]
  ): Seq[WrappedContractEntry] =
    for {
      assignedWrapper <- activationFromAssigned
      assignedEvent <- assignedWrapper.events
    } yield WrappedContractEntry(
      proto.state_service.GetActiveContractsResponse.ContractEntry.ActiveContract(
        proto.state_service.ActiveContract(
          createdEvent = Some(normalizeEvent(assignedEvent.getCreatedEvent, party)),
          synchronizerId = assignedEvent.target,
          reassignmentCounter = assignedEvent.reassignmentCounter,
          recordTime = assignedWrapper.reassignment.recordTime,
        )
      )
    )

  private def buildExpectedIncompletesUnassigned(party: Party)(
      incompleteUnassigned: Seq[
        (ContractData, UnassignedWrapper)
      ]
  ): Seq[WrappedContractEntry] = incompleteUnassigned
    .filter { case (_, event) =>
      event.events.view.flatMap(_.witnessParties).toSet.contains(party.toProtoPrimitive)
    }
    .map { case (contractData, unassigned) =>
      val expectedCreatedEvent = normalizeEvent(contractData.createdEvent, party)
      val expectedUnassigned = normalizeEvent(unassigned.events.loneElement, party)

      val expectedIncompleteUnassignment = proto.state_service.IncompleteUnassigned(
        createdEvent = Some(expectedCreatedEvent),
        unassignedEvent = Some(expectedUnassigned),
        synchronizerId = unassigned.reassignment.synchronizerId,
        recordTime = unassigned.reassignment.recordTime,
      )

      val incompleteUnassigned = proto.state_service.GetActiveContractsResponse.ContractEntry
        .IncompleteUnassigned(expectedIncompleteUnassignment)

      WrappedContractEntry(incompleteUnassigned)
    }

  private def buildExpectedResponse(party: Party)(
      activationFromCreate: Seq[
        (CreatedEvent, SynchronizerId, ReassignmentCounter, com.google.protobuf.timestamp.Timestamp)
      ],
      activationFromAssigned: Seq[AssignedWrapper],
      incompletesUnassigned: Seq[
        (ContractData, UnassignedWrapper)
      ],
  ): Seq[WrappedContractEntry] = {
    val activeContractsFromCreate =
      buildExpectedActiveContractsFromCreate(party)(activationFromCreate)
    val activeContractsFromAssign =
      buildExpectedActiveContractsFromAssigned(party)(activationFromAssigned)
    val incompleteUnassigned =
      buildExpectedIncompletesUnassigned(party)(incompletesUnassigned)

    (activeContractsFromCreate ++ activeContractsFromAssign ++ incompleteUnassigned)
  }

  // v1 and v2 don't set the same values for createArgument
  // We make the test a bit less precise for the sake of convenience
  private def resetCreateArgument(
      response: WrappedContractEntry
  ): WrappedContractEntry =
    if (response.entry.isActiveContract) {
      val updatedCreateEvent = response.event.copy(createArguments = None)
      val updatedActiveContract =
        response.entry.activeContract.value.withCreatedEvent(updatedCreateEvent)

      WrappedContractEntry(ContractEntry.ActiveContract(updatedActiveContract))

    } else response

  "StateService.GetActiveContracts" should {
    "return incomplete reassignments and contracts" in { implicit env =>
      import env.*

      val signatory = party1a
      val observer = party2

      val unassignmentData =
        TrieMap[Int, (ContractData, UnassignedWrapper)]()

      // Utility method to check ACS
      def checkACS(participant: LocalParticipantReference, ledgerEnd: Long)(
          activationFromCreate: Seq[
            (
                CreatedEvent,
                SynchronizerId,
                ReassignmentCounter,
                com.google.protobuf.timestamp.Timestamp,
            )
          ],
          activationFromAssigned: Seq[AssignedWrapper],
          incompletesUnassigned: Seq[Int], // References contracts in the TrieMap
      ): Assertion = {
        val expectedResponse = buildExpectedResponse(
          signatory
        )(
          activationFromCreate = activationFromCreate,
          activationFromAssigned = activationFromAssigned,
          incompletesUnassigned = incompletesUnassigned.map(unassignmentData),
        )

        val contracts =
          getActiveContracts(signatory, validAt = ledgerEnd, participant)

        comparable(contracts) should contain theSameElementsAs comparable(expectedResponse)
      }

      // Emptiness
      checkACS(participant1, participant1.ledger_api.state.end())(
        Nil,
        Nil,
        Nil,
      )

      // Create contracts
      val contract1 = create(daId, signatory, observer)
      val contract2 = create(repairSynchronizerId, signatory, observer)
      val contract3 = create(acmeId, signatory, observer)

      // All contracts should be active
      checkACS(participant1, participant1.ledger_api.state.end())(
        activationFromCreate = Seq(
          (contract1.createdEvent, daId, ReassignmentCounter(0), contract1.recordTime),
          (
            contract2.createdEvent,
            repairSynchronizerId,
            ReassignmentCounter(0),
            contract2.recordTime,
          ),
          (contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime),
        ),
        activationFromAssigned = Nil,
        incompletesUnassigned = Nil,
      )

      /*
          unassignment contracts:
            contract1: da -> acme
            contract2: repair -> da
       */
      val participant2LedgerEndBeforeUnassignment1 = participant2.ledger_api.state.end()
      val (unassignment1, _) = unassign(
        cid = contract1.cid,
        source = daId,
        target = acmeId,
        submittingParty = signatory.toLf,
        participantOverride = Some(participant1),
      )

      unassignmentData.put(1, (contract1, unassignment1))

      checkACS(participant1, unassignment1.reassignment.offset)(
        activationFromCreate = Seq(
          (
            contract2.createdEvent,
            repairSynchronizerId,
            ReassignmentCounter(0),
            contract2.recordTime,
          ),
          (contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime),
        ),
        activationFromAssigned = Nil,
        incompletesUnassigned = Seq(1),
      )
      assertObservationOfUnassignedEvent(
        participant2,
        observer,
        unassignment1,
        participant2LedgerEndBeforeUnassignment1,
      )

      val participant2LedgerEndBeforeUnassignment2 = participant2.ledger_api.state.end()
      val (unassignment2, _) = unassign(
        cid = contract2.cid,
        source = repairSynchronizerId,
        target = daId,
        submittingParty = signatory.toLf,
        participantOverride = Some(participant1),
      )

      unassignmentData.put(2, (contract2, unassignment2))

      checkACS(participant1, unassignment2.reassignment.offset)(
        activationFromCreate =
          Seq((contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime)),
        activationFromAssigned = Nil,
        incompletesUnassigned = Seq(1, 2),
      )
      assertObservationOfUnassignedEvent(
        participant2,
        observer,
        unassignment2,
        participant2LedgerEndBeforeUnassignment2,
      )

      // Submit the assignments
      val (assignment1, _) = submitAssignments(unassignment1, observer, Some(participant2))

      checkACS(participant2, assignment1.reassignment.offset)(
        activationFromCreate =
          Seq((contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime)),
        activationFromAssigned = Seq(assignment1),
        incompletesUnassigned = Seq(2),
      )

      val (assignment2, _) = submitAssignments(unassignment2, observer, Some(participant2))

      // wait until participant2 is synchronized
      eventually() {
        env.participant2.ledger_api.state.end() should be >= assignment2.reassignment.offset
      }

      // Reassignments should not be incomplete anymore
      checkACS(participant2, assignment2.reassignment.offset)(
        activationFromCreate = Seq(
          (contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime)
        ),
        activationFromAssigned = Seq(assignment1, assignment2),
        incompletesUnassigned = Nil,
      )

      // Cleaning
      IouSyntax.archive(participant1)(contract1.contract, signatory)
      IouSyntax.archive(participant1)(contract2.contract, signatory)
      IouSyntax.archive(participant1)(contract3.contract, signatory)

      // Final check
      checkACS(participant1, participant1.ledger_api.state.end())(
        Nil,
        Nil,
        Nil,
      )
    }

    "work with RepairService populated contracts too" in { implicit env =>
      import env.*
      val signatory = party1a
      val observer = party1b

      // Utility method to check ACS
      def checkACS(
          activationFromCreate: Seq[
            (
                CreatedEvent,
                SynchronizerId,
                ReassignmentCounter,
                com.google.protobuf.timestamp.Timestamp,
            )
          ]
      ): Assertion =
        forEvery(Seq(signatory)) { party =>
          val expectedResponse = buildExpectedResponse(
            party
          )(
            activationFromCreate = activationFromCreate,
            activationFromAssigned = Nil,
            incompletesUnassigned = Nil,
          ).map(resetCreateArgument)

          val participantEnd = participant1.ledger_api.state.end()
          val contracts =
            getActiveContracts(party, participantEnd, participant1).map(resetCreateArgument)

          comparable(contracts) should contain theSameElementsAs comparable(expectedResponse)
        }

      // Emptiness
      checkACS(Nil)

      // Create contracts with Repair Service
      val contract1 = createViaRepair(daId, signatory, observer)
      val contract2 = createViaRepair(repairSynchronizerId, signatory, observer)
      val contract3 = createViaRepair(acmeId, signatory, observer)

      // All contracts should be active
      checkACS(
        Seq(
          (contract1.createdEvent, daId, ReassignmentCounter(0), contract1.recordTime),
          (
            contract2.createdEvent,
            repairSynchronizerId,
            ReassignmentCounter(0),
            contract2.recordTime,
          ),
          (contract3.createdEvent, acmeId, ReassignmentCounter(0), contract3.recordTime),
        )
      )

      // Cleaning
      IouSyntax.archive(participant1)(contract1.contract, signatory)
      IouSyntax.archive(participant1)(contract2.contract, signatory)
      IouSyntax.archive(participant1)(contract3.contract, signatory)

      // Final check
      checkACS(Nil)
    }

    "have reassignment counter incremented" in { implicit env =>
      import env.*
      val signatory = party1a
      val observer = party2

      def getReassignmentCountersFromACS(): Seq[Long] = {
        val participantEnd = participant1.ledger_api.state.end()
        getActiveContracts(signatory, participantEnd, participant1).map(_.reassignmentCounter)
      }

      getReassignmentCountersFromACS() shouldBe empty

      val contract = create(daId, signatory, observer)

      val (unassignment1, _) = unassign(
        cid = contract.cid,
        source = daId,
        target = acmeId,
        submittingParty = signatory.toLf,
        participantOverride = Some(participant1),
      )

      unassignment1.events.loneElement.reassignmentCounter shouldBe 1
      getReassignmentCountersFromACS() shouldBe List(1)

      val (assignment1, _) = submitAssignments(unassignment1, signatory, Some(participant1))
      assignment1.events.loneElement.reassignmentCounter shouldBe 1
      getReassignmentCountersFromACS() shouldBe List(1)

      val (unassignment2, _) = unassign(
        cid = contract.cid,
        source = acmeId,
        target = repairSynchronizerId,
        submittingParty = signatory.toLf,
        participantOverride = Some(participant1),
      )
      unassignment2.events.loneElement.reassignmentCounter shouldBe 2
      getReassignmentCountersFromACS() shouldBe List(2)

      val (assignment2, _) = submitAssignments(unassignment2, signatory, Some(participant1))
      assignment2.events.loneElement.reassignmentCounter shouldBe 2
      getReassignmentCountersFromACS() shouldBe List(2)

      IouSyntax.archive(participant1)(contract.contract, signatory)
    }

    "take valid at filter into account" in { implicit env =>
      import env.*
      val party = party1a

      /*
        A test case consists of the offset used to query the snapshot endpoint
        and the expected list of contract to be returned.
       */
      case class TestCase(
          queryOffset: Long,
          expectedContracts: Seq[Iou.Contract],
      )

      // Before contracts were created
      // Note: this case forces this suite to come first in the class
      val initialTestCase = {
        val ledgerEnd = participant1.ledger_api.state.end()
        TestCase(
          queryOffset = ledgerEnd,
          expectedContracts = Nil,
        )
      }

      // Create and archive a contract
      IouSyntax.archive(participant1)(
        IouSyntax.createIou(participant1, Some(daId))(party, party),
        party,
      )

      val noContractTestCase = {
        val ledgerEnd = participant1.ledger_api.state.end()
        TestCase(
          queryOffset = ledgerEnd,
          expectedContracts = Nil,
        )
      }

      /*
          We create three contracts and fetch the ledger end after each create
          Once we query the ACS snapshot for the offsets, we expect to get 1, 2 and then 3 contracts
       */
      val testCases = (0 until 3)
        .foldLeft((Seq[Iou.Contract](), Seq[TestCase]())) { case ((contracts, testCases), _) =>
          val contract = IouSyntax.createIou(participant1, Some(daId))(party, party)
          val offset = participant1.ledger_api.state.end()

          val updatedContracts = contracts :+ contract
          val newTestCase = TestCase(
            queryOffset = offset,
            expectedContracts = updatedContracts,
          )

          (updatedContracts, testCases :+ newTestCase)
        }
        ._2

      // Using the participant's current end offset for the query should return the three contracts
      val participantEnd = participant1.ledger_api.state.end()
      val finalTestCase = testCases.last.copy(queryOffset = participantEnd)

      val allTestCases = testCases ++ Set(initialTestCase, finalTestCase, noContractTestCase)

      // At each call, with increasing offset, we should
      allTestCases.foreach { case TestCase(queryOffset, expectedContracts) =>
        val expectedCids = expectedContracts.map(_.id.toLf.coid)

        val activeContractsResponse = getActiveContracts(party, queryOffset, participant1)

        val activeContractsCids = activeContractsResponse.map(_.contractId)

        activeContractsCids.sorted shouldBe expectedCids.sorted
      }

      // Cleaning
      allTestCases
        .flatMap(_.expectedContracts)
        .distinct
        .foreach(IouSyntax.archive(participant1)(_, party))
    }

    "take template filtering into account" in { implicit env =>
      import env.*
      val party = party1a

      val contract = create(daId, party, party)

      val contractTemplate = TemplateId.fromJavaProtoIdentifier(Iou.TEMPLATE_ID.toProto)
      // LAPI server throws if the template is not found, so we just get an unused but valid template ID here
      val otherTemplate = TemplateId.fromJavaProtoIdentifier(GetCash.TEMPLATE_ID.toProto)
      val (out, _) = unassign(
        cid = contract.cid,
        source = daId,
        target = acmeId,
        submittingParty = party.toLf,
        participantOverride = Some(participant1),
      )

      def checkACS(
          activeOn: Option[AssignedWrapper],
          incompleteReassignment: Boolean,
          templates: Seq[TemplateId],
      ): Assertion = {

        // We check for the two parties
        val expectedResponse = buildExpectedResponse(
          party
        )(
          activationFromCreate = Nil,
          activationFromAssigned = activeOn.toList,
          incompletesUnassigned = if (incompleteReassignment) Seq((contract, out)) else Nil,
        )

        val participantEnd = participant1.ledger_api.state.end()
        val contracts =
          getActiveContracts(party, participantEnd, participant1, Some(templates))

        comparable(contracts) should contain theSameElementsAs comparable(expectedResponse)
      }

      checkACS(activeOn = None, incompleteReassignment = true, Seq(contractTemplate))
      checkACS(activeOn = None, incompleteReassignment = true, Seq(contractTemplate, otherTemplate))
      checkACS(activeOn = None, incompleteReassignment = true, Seq()) // no filtering
      checkACS(activeOn = None, incompleteReassignment = false, Seq(otherTemplate))

      val (in, _) = submitAssignments(out, party, Some(participant1))

      checkACS(activeOn = Some(in), incompleteReassignment = false, Seq(contractTemplate))
      checkACS(
        activeOn = Some(in),
        incompleteReassignment = false,
        Seq(contractTemplate, otherTemplate),
      )
      checkACS(activeOn = Some(in), incompleteReassignment = false, Seq())
      checkACS(activeOn = None, incompleteReassignment = false, Seq(otherTemplate))

      // Cleaning
      IouSyntax.archive(participant1)(contract.contract, party)
    }

    "take party filtering into account" in { implicit env =>
      import env.*
      val party = party1a
      val otherParty = party1b

      val contract = create(daId, party, party)
      val contractTemplate = TemplateId.fromJavaProtoIdentifier(Iou.TEMPLATE_ID.toProto)

      val (out, _) = unassign(
        cid = contract.cid,
        source = daId,
        target = acmeId,
        submittingParty = party.toLf,
        participantOverride = Some(participant1),
      )

      def checkACS(
          activeOn: Option[AssignedWrapper],
          incompleteReassignment: Boolean,
          acsFor: Party,
      ): Assertion = {

        // We check for the two parties
        val expectedResponse = buildExpectedResponse(
          acsFor
        )(
          activationFromCreate = Nil,
          activationFromAssigned = activeOn.toList,
          incompletesUnassigned = if (incompleteReassignment) Seq((contract, out)) else Nil,
        )

        val participantEnd = participant1.ledger_api.state.end()
        val contracts =
          getActiveContracts(
            acsFor,
            participantEnd,
            participant1,
            Some(Seq(contractTemplate)),
          )

        comparable(contracts) should contain theSameElementsAs comparable(expectedResponse)
      }

      checkACS(activeOn = None, incompleteReassignment = true, party)
      checkACS(activeOn = None, incompleteReassignment = true, otherParty)
      checkACS(activeOn = None, incompleteReassignment = false, otherParty)

      val (in, _) = submitAssignments(out, party, Some(participant1))

      checkACS(activeOn = Some(in), incompleteReassignment = false, party)
      checkACS(activeOn = None, incompleteReassignment = false, otherParty)

      // Cleaning
      IouSyntax.archive(participant1)(contract.contract, party)
    }

    "honor the includeIncompleteReassignments flag" in { implicit env =>
      import env.*
      val party = party1a

      val activeContract = create(daId, party, party)
      val reassignedContract = create(daId, party, party)

      val (out, _) = unassign(
        cid = reassignedContract.cid,
        source = daId,
        target = acmeId,
        submittingParty = party.toLf,
        participantOverride = Some(participant1),
      )
      val ledgerEnd = participant1.ledger_api.state.end()
      val ourContractIds =
        Set(activeContract.createdEvent.contractId, reassignedContract.createdEvent.contractId)
      def ours(entries: Seq[proto.state_service.GetActiveContractsResponse]) =
        entries.filter(r =>
          r.contractEntry.activeContract
            .flatMap(_.createdEvent)
            .orElse(r.contractEntry.incompleteUnassigned.flatMap(_.createdEvent))
            .orElse(
              r.contractEntry.incompleteAssigned
                .flatMap(_.assignedEvent)
                .flatMap(_.createdEvent)
            )
            .exists(ce => ourContractIds.contains(ce.contractId))
        )
      def entryKind(r: proto.state_service.GetActiveContractsResponse) =
        r.contractEntry match {
          case ContractEntry.ActiveContract(ac) =>
            "active" -> ac.createdEvent.value.contractId
          case ContractEntry.IncompleteUnassigned(iu) =>
            "incompleteUnassigned" -> iu.createdEvent.value.contractId
          case ContractEntry.IncompleteAssigned(ia) =>
            "incompleteAssigned" -> ia.assignedEvent.value.createdEvent.value.contractId
          case ContractEntry.Empty => fail("unexpected empty contract entry")
        }

      val withIncomplete = Set(
        "active" -> activeContract.createdEvent.contractId,
        "incompleteUnassigned" -> reassignedContract.createdEvent.contractId,
      )
      val withoutIncomplete = Set("active" -> activeContract.createdEvent.contractId)

      // GetActiveContracts stream
      def stream(includeIncompleteReassignments: Boolean) =
        participant1
          .runStreamingLapiAdminCommand(
            StateService.getActiveContracts(
              proto.state_service.GetActiveContractsRequest(
                activeAtOffset = ledgerEnd,
                eventFormat = Some(getEventFormat(List(party.toLf))),
                streamContinuationToken = None,
                includeIncompleteReassignments = includeIncompleteReassignments,
              )
            )
          )
          .tryResult

      ours(stream(includeIncompleteReassignments = true)).map(entryKind).toSet shouldBe
        withIncomplete
      ours(stream(includeIncompleteReassignments = false)).map(entryKind).toSet shouldBe
        withoutIncomplete

      // GetActiveContractsPage, iterating over all pages with page size 1
      def allPages(includeIncompleteReassignments: Boolean) = {
        def request(pageToken: Option[com.google.protobuf.ByteString]) =
          proto.state_service.GetActiveContractsPageRequest(
            activeAtOffset = Some(ledgerEnd),
            eventFormat = Some(getEventFormat(List(party.toLf))),
            maxPageSize = Some(1),
            pageToken = pageToken,
            includeIncompleteReassignments = includeIncompleteReassignments,
          )
        @annotation.tailrec
        def loop(
            pageToken: Option[com.google.protobuf.ByteString],
            acc: Vector[proto.state_service.GetActiveContractsResponse],
        ): Vector[proto.state_service.GetActiveContractsResponse] = {
          val page = participant1
            .runLapiAdminCommand(StateService.getActiveContractsPage(request(pageToken)))
            .tryResult
          page.activeContracts.size should be <= 1
          val newAcc = acc ++ page.activeContracts
          page.nextPageToken match {
            case Some(next) => loop(Some(next), newAcc)
            case None => newAcc
          }
        }
        loop(None, Vector.empty)
      }

      ours(allPages(includeIncompleteReassignments = true)).map(entryKind).toSet shouldBe
        withIncomplete
      ours(allPages(includeIncompleteReassignments = false)).map(entryKind).toSet shouldBe
        withoutIncomplete

      // Cleaning
      val (_, _) = submitAssignments(out, party, Some(participant1))
      IouSyntax.archive(participant1)(activeContract.contract, party)
      IouSyntax.archive(participant1)(reassignedContract.contract, party)
    }

    "honor the UpdateFormat.include_transactions_and_reassignments field in update streams" in {
      implicit env =>
        import env.*
        val party = party1a
        val beginOffset = participant1.ledger_api.state.end()

        val contract = create(daId, party, party)
        val (out, _) = unassign(
          cid = contract.cid,
          source = daId,
          target = acmeId,
          submittingParty = party.toLf,
          participantOverride = Some(participant1),
        )
        val (in, _) = submitAssignments(out, party, Some(participant1))
        val endOffset = participant1.ledger_api.state.end()

        val eventFormat = getEventFormat(List(party.toLf))
        val transactionFormat = proto.transaction_filter.TransactionFormat(
          eventFormat = Some(eventFormat),
          transactionShape = proto.transaction_filter.TransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
        )
        def updateFormat(
            includeTransactions: Boolean,
            includeReassignments: Boolean,
            includeTransactionsAndReassignments: Boolean,
        ) =
          proto.transaction_filter.UpdateFormat(
            includeTransactions = Option.when(includeTransactions)(transactionFormat),
            includeReassignments = Option.when(includeReassignments)(eventFormat),
            includeTopologyEvents = None,
            includeTransactionsAndReassignments =
              Option.when(includeTransactionsAndReassignments)(transactionFormat),
          )
        def updates(updateFormat: proto.transaction_filter.UpdateFormat) =
          participant1.runStreamingLapiAdminCommand(
            UpdateService.getUpdates(
              proto.update_service.GetUpdatesRequest(
                beginExclusive = beginOffset,
                endInclusive = Some(endOffset),
                updateFormat = Some(updateFormat),
                descendingOrder = false,
              )
            )
          )
        def kinds(responses: Seq[proto.update_service.GetUpdatesResponse]) =
          responses.map(_.update).collect {
            case proto.update_service.GetUpdatesResponse.Update.Transaction(tx) =>
              "transaction" -> tx.updateId
            case proto.update_service.GetUpdatesResponse.Update.Reassignment(r) =>
              "reassignment" -> r.updateId
          }

        val withShorthand = updates(
          updateFormat(
            includeTransactions = false,
            includeReassignments = false,
            includeTransactionsAndReassignments = true,
          )
        ).tryResult
        val transactionsOnly = updates(
          updateFormat(
            includeTransactions = true,
            includeReassignments = false,
            includeTransactionsAndReassignments = false,
          )
        ).tryResult
        val explicit = updates(
          updateFormat(
            includeTransactions = true,
            includeReassignments = true,
            includeTransactionsAndReassignments = false,
          )
        ).tryResult

        kinds(withShorthand).map(_._1) shouldBe Seq("transaction", "reassignment", "reassignment")
        kinds(withShorthand).collect { case ("reassignment", id) => id } shouldBe Seq(
          out.updateId,
          in.updateId,
        )
        // the shorthand is equivalent to setting both UpdateFormat.include_transactions and
        // UpdateFormat.include_reassignments
        // (offset checkpoints are timing dependent, hence excluded from the comparison)
        def withoutCheckpoints(responses: Seq[proto.update_service.GetUpdatesResponse]) =
          responses.filterNot(_.update.isOffsetCheckpoint)
        withoutCheckpoints(withShorthand) shouldBe withoutCheckpoints(explicit)
        // with include_transactions only, only the transaction is returned
        kinds(transactionsOnly) shouldBe kinds(withShorthand).filter(_._1 == "transaction")

        // combining the shorthand with include_transactions or include_reassignments is rejected
        inside(
          updates(
            updateFormat(
              includeTransactions = true,
              includeReassignments = false,
              includeTransactionsAndReassignments = true,
            )
          )
        ) { case error: GenericCommandError =>
          error.cause should include(
            "include_transactions_and_reassignments and include_transactions cannot both be set"
          )
        }
        inside(
          updates(
            updateFormat(
              includeTransactions = false,
              includeReassignments = true,
              includeTransactionsAndReassignments = true,
            )
          )
        ) { case error: GenericCommandError =>
          error.cause should include(
            "include_transactions_and_reassignments and include_reassignments cannot both be set"
          )
        }

        IouSyntax.archive(participant1)(contract.contract, party)
    }

    "return an error if validAt is bigger than ledgerEnd" in { implicit env =>
      import env.*
      val bigOffset = Long.MaxValue

      val result = participant1
        .runStreamingLapiAdminCommand(
          StateService.getActiveContracts(
            proto.state_service.GetActiveContractsRequest(
              activeAtOffset = bigOffset,
              eventFormat = Some(getEventFormat(List(party1a.toLf))),
              streamContinuationToken = None,
              includeIncompleteReassignments = false,
            )
          )
        )

      inside(result) { case error: GenericCommandError =>
        error.cause should include("is after ledger end")
      }
    }
  }

  private def assertObservationOfUnassignedEvent(
      participant: LocalParticipantReference,
      observer: Party,
      out: UnassignedWrapper,
      startFromExclusive: Long,
  ) = {
    val unassignedUniqueId = participant.ledger_api.updates
      .reassignments(
        partyIds = Set(observer),
        beginOffsetExclusive = startFromExclusive,
        completeAfter = PositiveInt.one,
        resultFilter = _.isUnassignment,
      )
      .collect { case unassigned: UnassignedWrapper =>
        (unassigned.source, unassigned.reassignmentId)
      }
      .loneElement

    unassignedUniqueId shouldBe (out.source, out.reassignmentId)
  }

  private def normalize(value: LfValue): LfValue =
    lf.transaction.Util
      .normalizeValue(
        value,
        SerializationVersion.V1,
      )
      .value
}

private object ActiveContractsIntegrationTestBase {
  final case class ContractData(
      contract: Iou.Contract,
      createdEvent: CreatedEvent,
      recordTime: com.google.protobuf.timestamp.Timestamp,
  ) {
    val cid: LfContractId = contract.id.toLf
  }
}

final class ActiveContractsIntegrationTest extends ActiveContractsIntegrationTestBase

final class ActiveContractsReassignmentIntegrationTest
    extends ActiveContractsIntegrationTestBase(enableAllLedgerApiReassignments = true)
