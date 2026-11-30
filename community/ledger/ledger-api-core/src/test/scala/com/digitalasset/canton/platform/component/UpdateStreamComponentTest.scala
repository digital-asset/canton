// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.component

import com.daml.ledger.api.v2.event.{ArchivedEvent, CreatedEvent}
import com.daml.ledger.api.v2.transaction_filter.{
  EventFormat as ProtoEventFormat,
  Filters as ProtoFilters,
  TransactionFormat as ProtoTransactionFormat,
  TransactionShape as ProtoTransactionShape,
  UpdateFormat as ProtoUpdateFormat,
}
import com.daml.ledger.api.v2.update_service.GetUpdatesResponse
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.api.*
import com.digitalasset.canton.ledger.api.TransactionShape.LedgerEffects
import com.digitalasset.canton.ledger.api.util.LfEngineToApi
import com.digitalasset.canton.ledger.api.validation.{FormatValidator, LedgerApiSizeLimitsConfig}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService.UpdatesResponse
import com.digitalasset.canton.ledger.participant.state.{Reassignment, Update}
import com.digitalasset.canton.logging.NoLogging
import com.digitalasset.canton.participant.store.PersistedContractInstance
import com.digitalasset.canton.platform.store.backend.PersistentParticipantEventUpdateCategory
import com.digitalasset.canton.protocol.ContractInstance
import com.digitalasset.daml.lf.data.Ref
import com.google.protobuf.ByteString
import io.grpc.StatusRuntimeException
import org.apache.pekko.stream.scaladsl.Sink
import org.scalatest.wordspec.AnyWordSpec

import UpdateStreamComponentTest.{BlobAndView, BlobOnly, ContractProjection, NoProjection, ViewOnly}

class UpdateStreamComponentTest extends AnyWordSpec with IndexComponentTest {
  def updateFormat(transactionShape: TransactionShape) = UpdateFormat(
    includeTransactions = Some(
      TransactionFormat(
        eventFormat = EventFormat(
          filtersByParty = Map(dsoParty.value -> CumulativeFilter.templateWildcardFilter(true)),
          filtersForAnyParty = None,
          verbose = false,
          filtersByContractId = None,
        ),
        transactionShape = transactionShape,
      )
    ),
    includeReassignments = None,
    includeTopologyEvents = None,
    includeAcsCommitments = None,
    includeAcsChanges = None,
  )
  private val nextRecordTime = new SingleStepIncreasingRecordTime

  "update stream in reverse order" should {
    "stream create transactions" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val createContracts =
        Vector.tabulate(10)(_ => creates(nextRecordTime, 10)(1))
      val rangeEnd = ingestUpdates(createContracts*)
      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = true,
        skipPruningChecks = false,
      )
      val updates = updatesStream
        .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
        .runWith(Sink.seq)
        .futureValue
      updates.flatMap(
        _.update.transaction.value.events.map(_.getCreated.contractId)
      ) should contain theSameElementsInOrderAs (createContracts.reverse.flatMap(
        _._2.map(_.contractId.coid)
      ))
    }

    "preserve order of events inside a transaction" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val createContracts =
        Vector.tabulate(10)(_ => creates(nextRecordTime, 10)(5))
      val rangeEnd = ingestUpdates(createContracts*)
      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects),
        descendingOrder = true,
        skipPruningChecks = false,
      )
      val updates = updatesStream
        .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
        .runWith(Sink.seq)
        .futureValue
      updates.map(
        _.update.transaction.value.events.map(_.getCreated.contractId)
      ) should contain theSameElementsInOrderAs (createContracts.reverse.map(
        _._2.map(_.contractId.coid)
      ))
    }

    "properly order topology events interleaved with create events" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val createContractsFirst =
        Vector.tabulate(3)(_ => creates(nextRecordTime, 10)(1))
      ingestUpdates(createContractsFirst*)
      ingestTopologyEvents(parties = Set("new-party-1"), recordTime = nextRecordTime())
      ingestTopologyEvents(parties = Set("new-party-2"), recordTime = nextRecordTime())
      val createContractsSecond =
        Vector.tabulate(2)(_ => creates(nextRecordTime, 10)(1))
      val rangeEnd = ingestUpdates(createContractsSecond*)

      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects).copy(includeTopologyEvents =
          Some(
            TopologyFormat(
              Some(ParticipantAuthorizationFormat(None)),
              synchronizerParametersFormat = false,
              synchronizerId = None,
            )
          )
        ),
        descendingOrder = true,
        skipPruningChecks = false,
      )

      val updates = updatesStream
        .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
        .runWith(Sink.seq)
        .futureValue

      updates.map(_.update.isTopologyTransaction) should contain theSameElementsInOrderAs (Seq(
        false, false, true, true, false, false, false))
    }

    "deliver synchronizer parameters as an empty update with a synchronizer parameters response" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      ingestTopologyEvents(
        synchronizerParametersPayloads = Seq("synchronizer-parameters"),
        synchronizerId = synchronizer1,
        recordTime = nextRecordTime(),
      )
      val rangeEnd = index.currentLedgerEnd().value.lastOffset

      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects).copy(includeTopologyEvents =
          Some(
            TopologyFormat(
              Some(ParticipantAuthorizationFormat(None)),
              synchronizerParametersFormat = true,
              synchronizerId = Some(synchronizer1),
            )
          )
        ),
        descendingOrder = false,
        skipPruningChecks = false,
      )

      val responses = updatesStream
        .collect { case response: UpdatesResponse.ProtoUpdates => response }
        .runWith(Sink.seq)
        .futureValue

      val synchronizerParamsResponse = responses.loneElement
      synchronizerParamsResponse.response shouldBe empty
      synchronizerParamsResponse.synchronizerParametersResponse should not be empty
    }

    "property order create events interleaved with reassignments" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val create1 = creates(nextRecordTime, 10)(1)
      val create2 = creates(nextRecordTime, 10)(1)

      ingestUpdates(create1)
      ingestUpdates(create2)

      val reassignment1 = mkReassignmentAccepted(
        dsoParty.value,
        "upd-id-ra-1",
        withAcsChange = true,
        create1._2,
      )
      ingestUpdateSync(reassignment1)

      val reassignment2 = mkReassignmentAccepted(
        dsoParty.value,
        "upd-id-ra-2",
        withAcsChange = true,
        create2._2,
      )
      ingestUpdateSync(reassignment2)

      val create3 = creates(nextRecordTime, 10)(1)
      val rangeEnd = ingestUpdates(create3)

      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects).copy(includeReassignments =
          Some(
            EventFormat(
              filtersByParty = Map(),
              filtersForAnyParty = Some(CumulativeFilter.templateWildcardFilter(false)),
              verbose = false,
              filtersByContractId = None,
            )
          )
        ),
        descendingOrder = true,
        skipPruningChecks = false,
      )

      val updates = updatesStream
        .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
        .runWith(Sink.seq)
        .futureValue

      updates should have size 5

      updates.map(_.update.isReassignment) should contain theSameElementsInOrderAs Seq(
        false, true, true, false, false,
      )

      updates(
        1
      ).update.reassignment.value.events.loneElement.event.assigned.value.createdEvent.value.contractId shouldEqual create2._2.loneElement.contractId.coid

      updates(
        2
      ).update.reassignment.value.events.loneElement.event.assigned.value.createdEvent.value.contractId shouldEqual create1._2.loneElement.contractId.coid

    }

    "preserve order of updates interleaved" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val create1 = creates(nextRecordTime, 10)(1)

      ingestUpdates(create1)
      ingestTopologyEvents(parties = Set("new-party-1"), recordTime = nextRecordTime())
      val reassignment1 = mkReassignmentAccepted(
        dsoParty.value,
        "upd-id-ra-interleave-1",
        withAcsChange = true,
        create1._2,
      )
      ingestUpdateSync(reassignment1)

      val create2 = creates(nextRecordTime, 10)(1)
      ingestUpdates(create2)
      ingestTopologyEvents(
        parties = Set("new-party-2"),
        synchronizerParametersPayloads = Seq("synchronizer-parameters-2"),
        recordTime = nextRecordTime(),
      )
      val reassignment2 = mkReassignmentAccepted(
        dsoParty.value,
        "upd-id-ra-interleave-2",
        withAcsChange = true,
        create2._2,
      )
      ingestUpdateSync(reassignment2)

      ingestTopologyEvents(
        synchronizerParametersPayloads = Seq("synchronizer-parameters-3"),
        recordTime = nextRecordTime(),
      )

      val rangeEnd = index.currentLedgerEnd().value.lastOffset
      val updatesStream = index.updates(
        begin = rangeStart,
        endAt = Some(rangeEnd),
        updateFormat = updateFormat(LedgerEffects)
          .copy(
            includeReassignments = Some(
              EventFormat(
                filtersByParty = Map(),
                filtersForAnyParty = Some(CumulativeFilter.templateWildcardFilter(false)),
                verbose = false,
                filtersByContractId = None,
              )
            ),
            includeTopologyEvents = Some(
              TopologyFormat(
                Some(ParticipantAuthorizationFormat(parties = None)),
                synchronizerParametersFormat = true,
                synchronizerId = Some(synchronizer1),
              )
            ),
          ),
        descendingOrder = true,
        skipPruningChecks = false,
      )

      val updatesWithSynchronizerParameters = updatesStream
        .collect { case u: UpdatesResponse.ProtoUpdates => u }
        .runWith(Sink.seq)
        .futureValue

      updatesWithSynchronizerParameters should have size 7
      updatesWithSynchronizerParameters.map { u =>
        val responseKind = u.response.map { r =>
          val upd = r.update
          (upd.isReassignment, upd.isTopologyTransaction, upd.transaction.isDefined)
        }
        (responseKind, u.synchronizerParametersResponse.isDefined)
      } should contain theSameElementsInOrderAs Seq(
        (None, true), // synchronizer parameters only
        (Some((true, false, false)), false), // reassignment2
        (Some((false, true, false)), true), // topology2 (party events + synchronizer parameters)
        (Some((false, false, true)), false), // create2
        (Some((true, false, false)), false), // reassignment1
        (Some((false, true, false)), false), // topology1 (party events only)
        (Some((false, false, true)), false), // create1
      )

      updatesWithSynchronizerParameters(
        0
      ).synchronizerParametersResponse.value.synchronizerParametersState.payload shouldEqual ByteString
        .copyFromUtf8("synchronizer-parameters-3")
      updatesWithSynchronizerParameters(
        2
      ).synchronizerParametersResponse.value.synchronizerParametersState.payload shouldEqual ByteString
        .copyFromUtf8("synchronizer-parameters-2")

      // Event-level assertions
      updatesWithSynchronizerParameters(
        1
      ).response.value.update.reassignment.value.events.loneElement.event.assigned.value.createdEvent.value.contractId shouldEqual create2._2.loneElement.contractId.coid
      updatesWithSynchronizerParameters(
        2
      ).response.value.update.topologyTransaction.value.events.loneElement.getParticipantAuthorizationOnboarding.partyId shouldEqual "new-party-2"
      updatesWithSynchronizerParameters(
        3
      ).response.value.update.transaction.value.events.loneElement.getCreated.contractId shouldEqual create2._2.loneElement.contractId.coid
      updatesWithSynchronizerParameters(
        4
      ).response.value.update.reassignment.value.events.loneElement.event.assigned.value.createdEvent.value.contractId shouldEqual create1._2.loneElement.contractId.coid
      updatesWithSynchronizerParameters(
        5
      ).response.value.update.topologyTransaction.value.events.loneElement.getParticipantAuthorizationOnboarding.partyId shouldEqual "new-party-1"
      updatesWithSynchronizerParameters(
        6
      ).response.value.update.transaction.value.events.loneElement.getCreated.contractId shouldEqual create1._2.loneElement.contractId.coid
    }
  }

  "update stream with UpdateFormat.include_transactions_and_reassignments" should {
    def protoUpdateFormat(includeReassignments: Boolean) = {
      val transactionFormat = ProtoTransactionFormat(
        eventFormat = Some(
          ProtoEventFormat(
            filtersByParty = Map(dsoParty.value -> ProtoFilters(Nil)),
            filtersForAnyParty = None,
            verbose = false,
            filtersByContractId = None,
          )
        ),
        transactionShape = ProtoTransactionShape.TRANSACTION_SHAPE_ACS_DELTA,
      )
      ProtoUpdateFormat(
        includeTransactions = Option.when(!includeReassignments)(transactionFormat),
        includeReassignments = None,
        includeTopologyEvents = None,
        includeTransactionsAndReassignments = Option.when(includeReassignments)(transactionFormat),
      )
    }

    def validated(protoFormat: ProtoUpdateFormat): UpdateFormat =
      FormatValidator
        .validate(protoFormat, FormatValidator.RejectContractIdFilters)(
          NoLogging,
          LedgerApiSizeLimitsConfig(),
        )
        .value

    "include reassignments with the event format of the transactions if set and omit them otherwise" in {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val create1 = creates(nextRecordTime, 10)(1)
      ingestUpdates(create1)
      ingestUpdateSync(
        mkReassignmentAccepted(
          dsoParty.value,
          "upd-id-ra-include-reassignments-1",
          withAcsChange = true,
          create1._2,
        )
      )
      val create2 = creates(nextRecordTime, 10)(1)
      val rangeEnd = ingestUpdates(create2)

      def updatesFor(updateFormat: UpdateFormat) =
        index
          .updates(
            begin = rangeStart,
            endAt = Some(rangeEnd),
            updateFormat = updateFormat,
            descendingOrder = false,
            skipPruningChecks = false,
          )
          .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
          .runWith(Sink.seq)
          .futureValue

      val withFlag = validated(protoUpdateFormat(includeReassignments = true))
      val withoutFlag = validated(protoUpdateFormat(includeReassignments = false))

      // the shorthand resolves to the same format as setting UpdateFormat.include_reassignments explicitly
      withFlag shouldBe withoutFlag.copy(includeReassignments =
        withoutFlag.includeTransactions.map(_.eventFormat)
      )
      withoutFlag.includeReassignments shouldBe None

      val updatesWithFlag = updatesFor(withFlag)
      updatesWithFlag.map(_.update.isReassignment) should contain theSameElementsInOrderAs Seq(
        false,
        true,
        false,
      )
      updatesWithFlag(
        1
      ).update.reassignment.value.events.loneElement.event.assigned.value.createdEvent.value.contractId shouldEqual create1._2.loneElement.contractId.coid

      val updatesWithoutFlag = updatesFor(withoutFlag)
      updatesWithoutFlag.map(_.update.isReassignment) should contain theSameElementsInOrderAs Seq(
        false,
        false,
      )
      updatesWithoutFlag shouldBe updatesWithFlag.filterNot(_.update.isReassignment)
    }
  }

  "update stream with contract id filters" should {
    def newContract(createdAt: CantonTimestamp, template: Ref.Identifier): ContractInstance =
      genContract(
        argumentPayload = randomString(16),
        template = template,
        signatories = Set(dsoParty),
        ledgerEffectiveTime = createdAt.underlying,
      )

    type Step = () => (Update, Vector[ContractInstance])

    val reassignmentTarget = synchronizer3

    def lifecycle(createdAt: CantonTimestamp, contract: ContractInstance): Seq[Step] =
      Seq(
        () => {
          val txBuilder = TxBuilder()
          txBuilder.add(contract.inst.toCreateNode)
          transaction(synchronizerId = synchronizer1, recordTime = createdAt)(
            txBuilder.buildCommitted(),
            Seq(contract),
          ) -> Vector(contract)
        },
        () =>
          sequencedUnassign(
            recordTime = nextRecordTime(),
            contract = contract,
            reassignmentCounter = 1L,
            sourceSynchronizerId = synchronizer1,
            targetSynchronizerId = reassignmentTarget,
          ) -> Vector.empty,
        () =>
          sequencedReassignmentAccepted(
            batch = Reassignment.Batch(
              Reassignment.Assign(
                reassignmentCounter = 1L,
                nodeId = 0,
                persistedContractInstance = PersistedContractInstance(
                  internalContractId = -1, // filled when stored in the participant contract store
                  inst = contract.inst,
                ),
                representativePackageId = contract.templateId.packageId,
              )
            ),
            recordTime = nextRecordTime(),
            synchronizerId = reassignmentTarget,
            sourceSynchronizerId = synchronizer1,
            targetSynchronizerId = reassignmentTarget,
          ) -> Vector(contract),
        () =>
          participantEventPurge(
            synchronizerId = reassignmentTarget,
            recordTime = nextRecordTime(),
            category = PersistentParticipantEventUpdateCategory.Purge,
          )(Seq(contract -> 1L)) -> Vector.empty,
        () =>
          participantEventImport(
            synchronizerId = reassignmentTarget,
            recordTime = nextRecordTime(),
            category = PersistentParticipantEventUpdateCategory.AcsImport,
          )(Seq(contract -> 1L)) -> Vector(contract),
        () =>
          archives(
            recordTime = nextRecordTime,
            argumentLength = 8,
            resultLength = 8,
            synchronizerId = reassignmentTarget,
          )(Seq(contract.inst.toCreateNode)) -> Vector.empty,
      )

    /** (update kind, event kind, contract id) of every update ingested by [[lifecycle]] */
    def expectedLifecycle(
        contract: ContractInstance,
        transactions: Boolean,
        reassignments: Boolean,
    ): Seq[(String, String, String)] = {
      val coid = contract.contractId.coid
      Seq(
        ("transaction", "created", coid),
        ("reassignment", "unassigned", coid),
        ("reassignment", "assigned", coid),
        ("reassignment", "unassigned", coid),
        ("reassignment", "assigned", coid),
        ("transaction", "archived", coid),
      ).filter {
        case ("transaction", _, _) => transactions
        case _ => reassignments
      }
    }

    /** Ingests the lifecycles of the given number of fresh contracts, interleaving their steps.
      * Returns the contracts and the range of offsets covering their lifecycles.
      */
    def ingestInterleavedLifecycles(
        numberOfContracts: Int,
        template: Ref.Identifier,
    ): (Seq[ContractInstance], Option[Offset], Offset) = {
      val rangeStart = index.currentLedgerEnd().map(_.lastOffset)
      val contractsWithCreationTimes = Seq.fill(numberOfContracts) {
        val createdAt = nextRecordTime()
        createdAt -> newContract(createdAt, template)
      }
      val steps = contractsWithCreationTimes
        .map { case (createdAt, contract) => lifecycle(createdAt, contract) }
        .transpose
        .flatten
        .map(_())
      val rangeEnd = ingestUpdates(steps*)
      (contractsWithCreationTimes.map(_._2), rangeStart, rangeEnd)
    }

    def contractIdFilter(
        contract: ContractInstance,
        includeCreatedEventBlob: Boolean,
        includeInterfaceViews: Seq[Ref.NameTypeConRef],
    ): ContractIdFilter =
      ContractIdFilter(
        contractId = contract.contractId,
        includeCreatedEventBlob = includeCreatedEventBlob,
        includeInterfaceViews = includeInterfaceViews,
      )

    def contractIdEventFormat(filters: Seq[ContractIdFilter]): EventFormat =
      EventFormat(
        filtersByParty = Map.empty,
        filtersForAnyParty = None,
        verbose = false,
        filtersByContractId = Some(ContractIdFilters(readAsParty = None, filters = filters)),
      )

    def contractIdUpdateFormat(
        transactionFilters: Seq[ContractIdFilter],
        reassignmentFilters: Seq[ContractIdFilter],
    ): UpdateFormat =
      UpdateFormat(
        includeTransactions = Option.when(transactionFilters.nonEmpty)(
          TransactionFormat(
            eventFormat = contractIdEventFormat(transactionFilters),
            transactionShape = TransactionShape.AcsDelta,
          )
        ),
        includeReassignments =
          Option.when(reassignmentFilters.nonEmpty)(contractIdEventFormat(reassignmentFilters)),
        includeTopologyEvents = None,
        includeAcsCommitments = None,
        includeAcsChanges = None,
      )

    def fetchUpdates(
        rangeStart: Option[Offset],
        rangeEnd: Offset,
        updateFormat: UpdateFormat,
    ): Seq[GetUpdatesResponse] =
      index
        .updates(
          begin = rangeStart,
          endAt = Some(rangeEnd),
          updateFormat = updateFormat,
          descendingOrder = false,
          skipPruningChecks = false,
        )
        .collect { case UpdatesResponse.ProtoUpdates(Some(response), _) => response }
        .runWith(Sink.seq)
        .futureValue

    def summary(response: GetUpdatesResponse): (String, String, String) =
      response.update.transaction
        .map { tx =>
          val event = tx.events.loneElement.event
          event.created
            .map(created => ("transaction", "created", created.contractId))
            .orElse(
              event.archived.map(archived => ("transaction", "archived", archived.contractId))
            )
            .value
        }
        .orElse(response.update.reassignment.map { reassignment =>
          val event = reassignment.events.loneElement.event
          event.assigned
            .map(assigned => ("reassignment", "assigned", assigned.createdEvent.value.contractId))
            .orElse(
              event.unassigned
                .map(unassigned => ("reassignment", "unassigned", unassigned.contractId))
            )
            .value
        })
        .value

    def createdEvents(
        updates: Seq[GetUpdatesResponse],
        fromTransactions: Boolean,
    ): Seq[CreatedEvent] =
      updates.flatMap(response =>
        if (fromTransactions)
          response.update.transaction.toList.flatMap(_.events.flatMap(_.event.created))
        else
          response.update.reassignment.toList
            .flatMap(_.events.flatMap(_.event.assigned.flatMap(_.createdEvent)))
      )

    val testInterfaceRef: Ref.NameTypeConRef =
      Ref.FullReference(Ref.PackageRef.Name(packageName), testInterface.qualifiedName)
    val testInterfaceApiId = LfEngineToApi.toApiIdentifier(testInterface)

    def projectionFilter(contract: ContractInstance, projection: ContractProjection) =
      contractIdFilter(
        contract,
        includeCreatedEventBlob = projection.createdEventBlob,
        includeInterfaceViews = if (projection.interfaceView) Seq(testInterfaceRef) else Seq.empty,
      )

    def assertCreatedProjection(
        clue: String,
        created: CreatedEvent,
        contract: ContractInstance,
        expected: ContractProjection,
    ): Unit = withClue(s"$clue of ${created.contractId}:") {
      created.contractId shouldBe contract.contractId.coid
      created.createdEventBlob.isEmpty shouldBe !expected.createdEventBlob
      if (expected.interfaceView) {
        val view = created.interfaceViews.loneElement
        view.interfaceId shouldBe Some(testInterfaceApiId)
        withClue(s"view status ${view.viewStatus.map(_.message)}:") {
          view.viewStatus.map(_.code) shouldBe Some(0)
        }
        view.viewValue should not be empty
      } else created.interfaceViews shouldBe empty
    }

    def assertArchivedProjection(
        archived: ArchivedEvent,
        contract: ContractInstance,
        expected: ContractProjection,
    ): Unit = withClue(s"archived event of ${archived.contractId}:") {
      archived.contractId shouldBe contract.contractId.coid
      archived.implementedInterfaces shouldBe
        (if (expected.interfaceView) Seq(testInterfaceApiId) else Seq.empty)
    }

    val transactionReassignmentProjectionTable = Table(
      "transaction projection" -> "reassignment projection",
      None -> Some(NoProjection),
      None -> Some(BlobOnly),
      None -> Some(ViewOnly),
      None -> Some(BlobAndView),
      Some(NoProjection) -> None,
      Some(NoProjection) -> Some(NoProjection),
      Some(NoProjection) -> Some(BlobOnly),
      Some(NoProjection) -> Some(ViewOnly),
      Some(NoProjection) -> Some(BlobAndView),
      Some(BlobOnly) -> None,
      Some(BlobOnly) -> Some(NoProjection),
      Some(BlobOnly) -> Some(BlobOnly),
      Some(BlobOnly) -> Some(ViewOnly),
      Some(BlobOnly) -> Some(BlobAndView),
      Some(ViewOnly) -> None,
      Some(ViewOnly) -> Some(NoProjection),
      Some(ViewOnly) -> Some(BlobOnly),
      Some(ViewOnly) -> Some(ViewOnly),
      Some(ViewOnly) -> Some(BlobAndView),
      Some(BlobAndView) -> None,
      Some(BlobAndView) -> Some(NoProjection),
      Some(BlobAndView) -> Some(BlobOnly),
      Some(BlobAndView) -> Some(ViewOnly),
      Some(BlobAndView) -> Some(BlobAndView),
    )

    "apply only the projection of its own contract id filter to transactions and reassignments" in {
      forEvery(transactionReassignmentProjectionTable) {
        (transactionProjection, reassignmentProjection) =>
          val transactionsDescription = transactionProjection.fold("not requested")(_.toString)
          val reassignmentsDescription = reassignmentProjection.fold("not requested")(_.toString)
          withClue(
            s"transactions: $transactionsDescription, reassignments: $reassignmentsDescription:"
          ) {
            val (contracts, rangeStart, rangeEnd) =
              ingestInterleavedLifecycles(1, template = templateImplementingTestInterface)
            val contract = contracts.loneElement

            val updates = fetchUpdates(
              rangeStart,
              rangeEnd,
              contractIdUpdateFormat(
                transactionFilters =
                  transactionProjection.toList.map(projectionFilter(contract, _)),
                reassignmentFilters =
                  reassignmentProjection.toList.map(projectionFilter(contract, _)),
              ),
            )

            updates.map(summary) should contain theSameElementsInOrderAs expectedLifecycle(
              contract,
              transactions = transactionProjection.isDefined,
              reassignments = reassignmentProjection.isDefined,
            )

            val transactionCreatedEvents = createdEvents(updates, fromTransactions = true)
            val transactionArchivedEvents = updates.flatMap(
              _.update.transaction.toList.flatMap(_.events.flatMap(_.event.archived))
            )
            transactionProjection match {
              case Some(projection) =>
                assertCreatedProjection(
                  "created event",
                  transactionCreatedEvents.loneElement,
                  contract,
                  projection,
                )
                assertArchivedProjection(
                  transactionArchivedEvents.loneElement,
                  contract,
                  projection,
                )
              case None =>
                transactionCreatedEvents shouldBe empty
                transactionArchivedEvents shouldBe empty
            }

            val reassignmentCreatedEvents = createdEvents(updates, fromTransactions = false)
            reassignmentProjection match {
              case Some(projection) =>
                reassignmentCreatedEvents should have size 2 // assign and added
                reassignmentCreatedEvents.foreach(
                  assertCreatedProjection("assigned event", _, contract, projection)
                )
              case None => reassignmentCreatedEvents shouldBe empty
            }
          }
      }
    }

    "return only the reassignments of the selected contracts if filtering by contract ids for reassignments only" in {
      val (contracts, rangeStart, rangeEnd) =
        ingestInterleavedLifecycles(3, template = templateImplementingTestInterface)
      val selected = contracts.take(2)
      val nonExistent = newContract(nextRecordTime(), templateImplementingTestInterface)

      val updates = fetchUpdates(
        rangeStart,
        rangeEnd,
        contractIdUpdateFormat(
          transactionFilters = Seq.empty,
          reassignmentFilters = (selected :+ nonExistent).map(
            contractIdFilter(_, includeCreatedEventBlob = false, includeInterfaceViews = Seq.empty)
          ),
        ),
      )

      // the lifecycles are interleaved, so are the reassignments of the selected contracts
      updates.map(summary) should contain theSameElementsInOrderAs selected
        .map(expectedLifecycle(_, transactions = false, reassignments = true))
        .transpose
        .flatten
    }

    "render the created event blob, the interface views and the implemented interfaces of archivals per contract, as requested by its filter" in {
      val projections = Seq(BlobOnly, ViewOnly, BlobAndView, NoProjection)
      val (contracts, rangeStart, rangeEnd) =
        ingestInterleavedLifecycles(projections.size, template = templateImplementingTestInterface)
      val contractsWithProjections = contracts.zip(projections)

      val updates = fetchUpdates(
        rangeStart,
        rangeEnd,
        contractIdUpdateFormat(
          transactionFilters = contractsWithProjections.map((projectionFilter _).tupled),
          reassignmentFilters = Seq.empty,
        ),
      )

      // the lifecycles are interleaved, so are the transactions of the contracts
      updates.map(summary) should contain theSameElementsInOrderAs contracts
        .map(expectedLifecycle(_, transactions = true, reassignments = false))
        .transpose
        .flatten

      val createdById = createdEvents(updates, fromTransactions = true)
        .map(created => created.contractId -> created)
        .toMap
      val archivedById = updates
        .flatMap(_.update.transaction.toList.flatMap(_.events.flatMap(_.event.archived)))
        .map(archived => archived.contractId -> archived)
        .toMap
      contractsWithProjections.foreach { case (contract, projection) =>
        withClue(s"contract with $projection:") {
          assertCreatedProjection(
            "created event",
            createdById(contract.contractId.coid),
            contract,
            projection,
          )
          assertArchivedProjection(archivedById(contract.contractId.coid), contract, projection)
        }
      }
    }

    "return the event once, with the projections of all filters merged, for multiple filters for the same contract id" in {
      val (contracts, rangeStart, rangeEnd) =
        ingestInterleavedLifecycles(1, template = templateImplementingTestInterface)
      val contract = contracts.loneElement

      val updates = fetchUpdates(
        rangeStart,
        rangeEnd,
        contractIdUpdateFormat(
          transactionFilters =
            Seq(BlobOnly, ViewOnly, NoProjection).map(projectionFilter(contract, _)),
          reassignmentFilters = Seq.empty,
        ),
      )

      updates.map(summary) should contain theSameElementsInOrderAs expectedLifecycle(
        contract,
        transactions = true,
        reassignments = false,
      )

      assertCreatedProjection(
        "merged projection of the created event",
        createdEvents(updates, fromTransactions = true).loneElement,
        contract,
        BlobAndView,
      )
      assertArchivedProjection(
        updates
          .flatMap(_.update.transaction.toList.flatMap(_.events.flatMap(_.event.archived)))
          .loneElement,
        contract,
        BlobAndView,
      )
    }
    "fail if an interface projection is requested for a non-existent interface" in {
      val (contracts, rangeStart, rangeEnd) =
        ingestInterleavedLifecycles(1, template = templateImplementingTestInterface)
      val contract = contracts.loneElement

      val nonExistentInterface = Ref.NameTypeConRef.assertFromString(
        s"${Ref.PackageRef.Name(packageName)}:NonExistentModule:NonExistentInterface"
      )
      val updateFormatWithNonExistentInterface = contractIdUpdateFormat(
        transactionFilters = Seq(
          contractIdFilter(
            contract,
            includeCreatedEventBlob = false,
            includeInterfaceViews = Seq(nonExistentInterface),
          )
        ),
        reassignmentFilters = Seq.empty,
      )

      val failure = index
        .updates(
          begin = rangeStart,
          endAt = Some(rangeEnd),
          updateFormat = updateFormatWithNonExistentInterface,
          descendingOrder = false,
          skipPruningChecks = false,
        )
        .runWith(Sink.seq)
        .failed
        .futureValue

      failure shouldBe a[StatusRuntimeException]
      failure.getMessage should include(
        RequestValidationErrors.NotFound.NoInterfaceForPackageNameAndQualifiedName.id
      )
      failure.getMessage should include("NonExistentModule:NonExistentInterface")
    }

  }
}

object UpdateStreamComponentTest {

  /** The projections of a contract requested by a contract id filter */
  final case class ContractProjection(createdEventBlob: Boolean, interfaceView: Boolean) {
    override def toString: String =
      (Option
        .when(createdEventBlob)("blob")
        .toList ++ Option.when(interfaceView)("view").toList) match {
        case Nil => "no projection"
        case parts => parts.mkString(" and ")
      }
  }

  val NoProjection: ContractProjection =
    ContractProjection(createdEventBlob = false, interfaceView = false)
  val BlobOnly: ContractProjection =
    ContractProjection(createdEventBlob = true, interfaceView = false)
  val ViewOnly: ContractProjection =
    ContractProjection(createdEventBlob = false, interfaceView = true)
  val BlobAndView: ContractProjection =
    ContractProjection(createdEventBlob = true, interfaceView = true)
}
