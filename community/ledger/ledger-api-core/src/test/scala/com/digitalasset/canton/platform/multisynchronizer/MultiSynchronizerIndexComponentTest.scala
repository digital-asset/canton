// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.multisynchronizer

import cats.syntax.traverse.*
import com.daml.ledger.api.v2.state_service.GetActiveContractsResponse
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.api.messages.state.{AcsContinuationToken, AcsRangeInfo}
import com.digitalasset.canton.ledger.api.util.PageTokenUtils
import com.digitalasset.canton.ledger.api.validation.LedgerApiSizeLimitsConfig
import com.digitalasset.canton.ledger.api.{CumulativeFilter, EventFormat, TemplatePartyFilter}
import com.digitalasset.canton.ledger.participant.state.{
  Reassignment,
  ReassignmentInfo,
  TestAcsChangeFactory,
  Update,
}
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.platform.Party
import com.digitalasset.canton.platform.component.IndexComponentTest
import com.digitalasset.canton.protocol.{
  ContractInstance,
  ExampleContractFactory,
  ReassignmentId,
  TestUpdateId,
}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.daml.lf.data.{ImmArray, Ref, Time}
import com.digitalasset.daml.lf.value.Value
import com.google.protobuf.ByteString
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.Assertion
import org.scalatest.flatspec.AnyFlatSpec

import scala.collection.mutable

class MultiSynchronizerIndexComponentTest extends AnyFlatSpec with IndexComponentTest {
  behavior of "MultiSynchronizer contract lookup"

  private val sequentiallyPostProcessedUpdates = mutable.Buffer[Update]()

  override protected def sequentialPostProcessor: Update => Unit =
    sequentiallyPostProcessedUpdates.append

  val templateId = Ref.Identifier.assertFromString("P:M:T")

  it should "successfully look up contract, even if only the assigned event is visible" in {
    val party = Ref.Party.assertFromString("party1")

    val c1 = createContract(party)
    val c2 = createContract(party)
    val cn1 = c1
    val reassignmentAccepted1 =
      mkReassignmentAccepted(
        party,
        "UpdateId1",
        contracts = Seq(cn1),
        withAcsChange = false,
      )
    val cn2 = c2
    val reassignmentAccepted2 =
      mkReassignmentAccepted(
        party,
        "UpdateId2",
        contracts = Seq(cn2),
        withAcsChange = true,
      )
    ingestUpdates(reassignmentAccepted1 -> Vector(c1), reassignmentAccepted2 -> Vector(c2))

    (for {
      activeContractO1 <- index.lookupActiveContract(Set(party), cn1.contractId)
      activeContractO2 <- index.lookupActiveContract(Set(party), cn2.contractId)
    } yield {
      Seq(cn1 -> activeContractO1, cn2 -> activeContractO2).foreach { case (cn, activeContractO) =>
        activeContractO.map(_.createArg) shouldBe Some(cn.inst.createArg)
        activeContractO.map(_.templateId) shouldBe Some(cn.templateId)
      }
    }).futureValue

    // Verify that the AcsChanges have been propagated to the sequential post-processor.
    sequentiallyPostProcessedUpdates.count {
      case _: Update.SequencedReassignmentAccepted => true
      case _ => false
    } shouldBe 1
    sequentiallyPostProcessedUpdates.count {
      case _: Update.RepairParticipantEventUpdate => true
      case _ => false
    } shouldBe 1
  }

  def setupEvents(party: Party) = {
    val (createC1, contracts1) = mkTransaction(createContract(party))
    val incompleteUnassignC1 =
      mkReassignmentWithUnassign(party, "incompleteUnassignC1", contracts1.map(_.contractId))
    val (_, contracts3) = mkTransaction(createContract(party))
    val (createC2, contracts2) = mkTransaction(createContract(party))
    val incompleteAssignC3 =
      mkReassignmentAccepted(party, "incompleteAssignC3", true, contracts3)
    val (createC4, contracts4) = mkTransaction(createContract(party))
    val incompleteUnassignC4 =
      mkReassignmentWithUnassign(party, "incompleteUnassignC4", contracts4.map(_.contractId))
    val (createC5, contracts5) = mkTransaction(createContract(party))
    val (_, contracts6) = mkTransaction(createContract(party))
    val incompleteAssignC6 =
      mkReassignmentAccepted(party, "incompleteAssignC3", true, contracts6)
    // last round with multiple events for each offset
    val (createC7, contracts7) =
      mkTransaction(createContract(party), createContract(party), createContract(party))
    val incompleteUnassignC7 =
      mkReassignmentWithUnassign(party, "incompleteUnassignC7", contracts7.map(_.contractId))
    val (createC8, contracts8) =
      mkTransaction(createContract(party), createContract(party), createContract(party))
    val (_, contracts9) =
      mkTransaction(createContract(party), createContract(party), createContract(party))
    val incompleteAssignC9 =
      mkReassignmentAccepted(party, "incompleteAssignC9", true, contracts9)

    setupLedgerWithIncompleteOffsets(
      createC1 -> contracts1, // temporary activation for unassign
      incompleteUnassignC1 -> contracts1, // incomplete unassign
      createC2 -> contracts2, // std activation
      incompleteAssignC3 -> contracts3, // incomplete assign
      createC4 -> contracts4, // temporary activation for unassign
      incompleteUnassignC4 -> contracts4, // incomplete unassign
      createC5 -> contracts5, // std activation
      incompleteAssignC6 -> contracts6, // incomplete assign
      createC7 -> contracts7, // temporary activation for unassign
      incompleteUnassignC7 -> contracts7, // incomplete unassign
      createC8 -> contracts8, // std activation
      incompleteAssignC9 -> contracts9, // incomplete assign
    )
  }

  it should "support continuation of ACS stream with incomplete reassignments" in {
    val party = Ref.Party.assertFromString("party2")
    setupEvents(party)

    val eventFormat = EventFormat(
      filter = TemplatePartyFilter(
        filtersByParty = Map(party -> CumulativeFilter.templateWildcardFilter()),
        filtersForAnyParty = None,
      ),
      verbose = false,
    )

    val allContracts = getAcsF(eventFormat, None).futureValue
    allContracts should have length (4 + 4 + 3 * 4)

    val continuationPointers = allContracts.map(_.streamContinuationToken)
    for {
      i <- continuationPointers.indices
    } yield {
      val continuation = getAcsF(eventFormat, Some(continuationPointers(i))).futureValue
      (allContracts.take(i + 1) ++ continuation) should equal(allContracts)
    }
  }

  it should "support ACS pagination with incomplete reassignments" in {
    val party = Ref.Party.assertFromString("party3")
    setupEvents(party)

    val eventFormat = EventFormat(
      filter = TemplatePartyFilter(
        filtersByParty = Map(party -> CumulativeFilter.templateWildcardFilter()),
        filtersForAnyParty = None,
      ),
      verbose = false,
    )

    val allContracts = getAcsF(eventFormat, None).futureValue
    allContracts should have length (4 + 4 + 3 * 4)

    def getAllPages(pageSize: Int) = Vector.unfold(None: Option[ByteString]) { continuationToken =>
      getAcsF(eventFormat, continuationToken, Some(pageSize))
        .map(page =>
          if (page.isEmpty) None
          else Some(page -> page.lastOption.map(_.streamContinuationToken))
        )
        .futureValue
    }

    val pagesWithSize1 = getAllPages(1)
    pagesWithSize1 should contain theSameElementsInOrderAs createSlices(1, allContracts)
    val pagesWithSize3 = getAllPages(3)
    pagesWithSize3 should contain theSameElementsInOrderAs createSlices(3, allContracts)
    val pagesWithSize100 = getAllPages(100)
    pagesWithSize100 should contain theSameElementsInOrderAs createSlices(100, allContracts)
  }

  it should "exclude incomplete reassignments from the ACS stream if not requested" in {
    val party = Ref.Party.assertFromString("party8")
    setupEvents(party)

    val eventFormat = EventFormat(
      filter = TemplatePartyFilter(
        filtersByParty = Map(party -> CumulativeFilter.templateWildcardFilter()),
        filtersForAnyParty = None,
      ),
      verbose = false,
    )

    val allEntries = getAcsF(eventFormat, None).futureValue
    allEntries should have length (4 + 4 + 3 * 4)
    val expectedActiveContracts = allEntries.filter(_.contractEntry.isActiveContract)
    // sanity check: the setup contains both active contracts and incomplete reassignments
    expectedActiveContracts should not be empty
    expectedActiveContracts.size should be < allEntries.size

    val onlyActiveContracts =
      getAcsF(eventFormat, None, includeIncompleteReassignments = false).futureValue
    onlyActiveContracts.foreach(_.contractEntry.isActiveContract shouldBe true)
    onlyActiveContracts should contain theSameElementsInOrderAs expectedActiveContracts

    // continuation from every element yields the rest of the active contracts only
    onlyActiveContracts.indices.foreach { i =>
      val continuation = getAcsF(
        eventFormat,
        Some(onlyActiveContracts(i).streamContinuationToken),
        includeIncompleteReassignments = false,
      ).futureValue
      (onlyActiveContracts.take(i + 1) ++ continuation) should equal(onlyActiveContracts)
    }

    // pagination covers exactly the active contracts
    def getAllPages(pageSize: Int) = Vector.unfold(None: Option[ByteString]) { continuationToken =>
      getAcsF(
        eventFormat,
        continuationToken,
        Some(pageSize),
        includeIncompleteReassignments = false,
      )
        .map(page =>
          if (page.isEmpty) None
          else Some(page -> page.lastOption.map(_.streamContinuationToken))
        )
        .futureValue
    }
    Seq(1, 2, 100).foreach { pageSize =>
      getAllPages(pageSize) should contain theSameElementsInOrderAs createSlices(
        pageSize,
        onlyActiveContracts,
      )
    }

    // continuing from an incomplete reassignment pointer yields nothing if those are excluded
    val firstIncompleteToken =
      allEntries.find(!_.contractEntry.isActiveContract).value.streamContinuationToken
    getAcsF(
      eventFormat,
      Some(firstIncompleteToken),
      includeIncompleteReassignments = false,
    ).futureValue shouldBe empty
  }

  it should "successfully re-insert contracts if not found" in {
    val party = Ref.Party.assertFromString("party9")
    val (tx, _) = mkTransaction(createContract(party))
    ingestUpdateSync(tx)
    getAcsF(
      eventFormat = EventFormat(
        filter = TemplatePartyFilter(
          filtersByParty = Map(party -> CumulativeFilter.templateWildcardFilter()),
          filtersForAnyParty = None,
        ),
        verbose = false,
      ),
      continuationToken = None,
      limit = None,
    ).futureValue.size shouldBe 1
  }

  it should "return full pages if some reassignment events are filtered out" in {
    val party4 = Ref.Party.assertFromString("party4")
    val party5 = Ref.Party.assertFromString("party5")
    val party6 = Ref.Party.assertFromString("party6")

    val updates = (0 until 4).flatMap { _ =>
      val (createC1, contracts1) = mkTransaction(createContract(party4))
      val incompleteUnassignC1 =
        mkReassignmentWithUnassign(party4, "incompleteUnassignC1", contracts1.map(_.contractId))
      val (_, contracts2) = mkTransaction(createContract(party4))
      val incompleteAssignC2 =
        mkReassignmentAccepted(party4, "incompleteAssignC2", true, contracts2)
      val (createC3, contracts3) = mkTransaction(createContract(party5))
      val incompleteUnassignC3 =
        mkReassignmentWithUnassign(party5, "incompleteUnassignC3", contracts3.map(_.contractId))
      val (_, contracts4) = mkTransaction(createContract(party5))
      val incompleteAssignC4 =
        mkReassignmentAccepted(party5, "incompleteAssignC4", true, contracts4)
      val (createC5, contracts5) = mkTransaction(createContract(party6))
      val incompleteUnassignC5 =
        mkReassignmentWithUnassign(party6, "incompleteUnassignC5", contracts5.map(_.contractId))
      val (_, contracts6) = mkTransaction(createContract(party6))
      val incompleteAssignC6 =
        mkReassignmentAccepted(party6, "incompleteAssignC6", true, contracts6)
      Seq(
        createC1 -> contracts1,
        incompleteUnassignC1 -> contracts1,
        incompleteAssignC2 -> contracts2,
        createC3 -> contracts3,
        incompleteUnassignC3 -> contracts3,
        incompleteAssignC4 -> contracts4,
        createC5 -> contracts5,
        incompleteUnassignC5 -> contracts5,
        incompleteAssignC6 -> contracts6,
      )
    }
    setupLedgerWithIncompleteOffsets(updates*)

    val eventFormat = EventFormat(
      filter = TemplatePartyFilter(
        filtersByParty = Map(party4 -> CumulativeFilter.templateWildcardFilter()),
        filtersForAnyParty = None,
      ),
      verbose = false,
    )

    val allContracts = getAcsF(eventFormat, None).futureValue
    val pageSize = 12
    val page1 = getAcsF(eventFormat, None, Some(pageSize)).futureValue
    page1 should have length pageSize.toLong
    page1 should contain theSameElementsInOrderAs allContracts.take(pageSize)
  }

  it should "return full pages even if unassignments without CreateEvent found" in suppressLogWarnings {
    val party = Ref.Party.assertFromString("party7")
    val (_c, missingCreateContracts) = mkTransaction(createContract(party))
    val (createC1, contracts1) = mkTransaction(createContract(party))
    val missingCreateUnassign = mkReassignmentWithUnassign(
      party,
      "missingCreateUnassign",
      missingCreateContracts.map(_.contractId),
    )
    val (createC2, contracts2) = mkTransaction(createContract(party))
    val incompleteUnassignC2 =
      mkReassignmentWithUnassign(party, "incompleteUnassignC2", contracts2.map(_.contractId))
    setupLedgerWithIncompleteOffsets(
      createC1 -> contracts1,
      missingCreateUnassign -> missingCreateContracts,
      createC2 -> contracts2,
      incompleteUnassignC2 -> contracts2,
    )
    val eventFormat = EventFormat(
      filter = TemplatePartyFilter(
        filtersByParty = Map(party -> CumulativeFilter.templateWildcardFilter()),
        filtersForAnyParty = None,
      ),
      verbose = false,
    )

    val allContracts = getAcsF(eventFormat, None).futureValue
    val pageSize = 2
    val page1 = getAcsF(eventFormat, None, Some(pageSize)).futureValue
    page1 should have length pageSize.toLong
    page1 should contain theSameElementsInOrderAs allContracts.take(pageSize)
  }

  private def setupLedgerWithIncompleteOffsets(updates: (Update, Vector[ContractInstance])*) = {
    val ledgerEndOpt = index.currentLedgerEnd().map(_.lastOffset)
    val ledgerEnd = ledgerEndOpt.map(_.increment).getOrElse(Offset.firstOffset)
    val incompleteOffsetAcc = updates.map(_._1).foldLeft(ledgerEnd -> Seq[Offset]()) {
      case ((currentOffset, acc), _u: Update.ReassignmentAccepted) =>
        currentOffset.increment -> (acc :+ currentOffset)
      case ((currentOffset, acc), u: Update.ParticipantEventUpdate)
          if u.category.renderAsReassignment =>
        currentOffset.increment -> (acc :+ currentOffset)
      case ((currentOffset, acc), _) => (currentOffset.increment, acc)
    }
    restartServices(serviceParams.copy(incompleteOffsets = incompleteOffsetAcc._2))
    ingestUpdates(updates*)
  }

  private def createSlices(pageSize: Int, list: Vector[GetActiveContractsResponse]) =
    Vector.tabulate((list.size + pageSize - 1) / pageSize) { i =>
      list.slice(i * pageSize, (i + 1) * pageSize)
    }

  private def createContract(party: Ref.Party) = ExampleContractFactory.build(
    stakeholders = Set(party),
    signatories = Set(party),
    templateId = templateId,
    argument = Value.ValueRecord(
      tycon = None,
      fields = ImmArray(None -> Value.ValueText("42")),
    ),
  )

  private def mkTransaction(contracts: ContractInstance*) = {
    val txBuilder = TxBuilder()
    contracts.foreach(c => txBuilder.add(c.inst.toCreateNode))
    val txn =
      transaction(synchronizer1, recordTime())(txBuilder.buildCommitted(), contracts)
    (txn, contracts.toVector)
  }

  private def getAcsF(
      eventFormat: EventFormat[TemplatePartyFilter],
      continuationToken: Option[ByteString],
      limit: Option[Int] = None,
      includeIncompleteReassignments: Boolean = true,
  ) =
    continuationToken.traverse(token =>
      AcsContinuationToken.decodeAndValidate(
        expectedChecksum = PageTokenUtils.emptyChecksum,
        token = token,
        fieldName = "stream_continuation_token",
        limit =
          LedgerApiSizeLimitsConfig().publicLapiSizeConfig.getActiveContractsRequest.streamContinuationTokenSizeLimit,
      )
    ) match {
      case Left(error) =>
        fail(s"Failed to decode continuation token: ${error.getStatus.getDescription}")
      case Right(continuationPointer) =>
        val ledgerEnd = index.currentLedgerEnd()
        index
          .getActiveContracts(
            eventFormat = eventFormat,
            activeAt = ledgerEnd.map(_.lastOffset),
            rangeInfo = AcsRangeInfo(
              continuationPointer = continuationPointer,
              requestChecksum = PageTokenUtils.emptyChecksum,
              limit = limit.map(_.toLong),
            ),
            configOverrides = None,
            includeIncompleteReassignments = includeIncompleteReassignments,
          )
          .runWith(Sink.collection)
          .map(_.toVector)
    }

  private def recordTime() = CantonTimestamp(Time.Timestamp.now())

  private def mkReassignmentWithUnassign(
      party: Ref.Party,
      updateIdS: String,
      contractIds: Seq[Value.ContractId],
  ) = {
    val updateId = TestUpdateId(updateIdS)
    val rt = recordTime()
    Update.SequencedReassignmentAccepted(
      workflowId = None,
      updateId = updateId,
      reassignmentInfo = ReassignmentInfo(
        sourceSynchronizer = Source(synchronizer1),
        targetSynchronizer = Target(synchronizer2),
        submitter = Option(party),
        reassignmentId = ReassignmentId.tryCreate("00"),
        unassignmentRecordTime = CantonTimestamp.Epoch,
        isReassigningParticipant = true,
      ),
      reassignment = Reassignment.Batch(
        Reassignment.Unassign(
          contractId = contractIds.head,
          templateId = templateId,
          packageName = Ref.PackageName.fromInt(5),
          stakeholders = Set(party),
          assignmentExclusivity = None,
          reassignmentCounter = 15L,
          nodeId = 0,
          keyOpt = None,
        ),
        contractIds.tail.map(contractId =>
          Reassignment.Unassign(
            contractId = contractId,
            templateId = templateId,
            packageName = Ref.PackageName.fromInt(5),
            stakeholders = Set(party),
            assignmentExclusivity = None,
            reassignmentCounter = 15L,
            nodeId = 0,
            keyOpt = None,
          )
        )*
      ),
      recordTime = rt,
      synchronizerId = synchronizer1,
      acsChangeFactory = TestAcsChangeFactory(),
      traceContext = implicitly,
      optCompletionInfo = None,
    )
  }

  private def suppressLogWarnings(testCode: => Assertion): Assertion =
    loggerFactory.assertLoggedWarningsAndErrorsSeq(
      testCode,
      LogEntry.assertLogSeq(
        Seq(
          (
            _.warningMessage should include(
              "Activation is missing for a deactivation for deactivated event with type"
            ),
            "warning that unassigns were found without corresponding active events",
          )
        )
      ),
    )
}
