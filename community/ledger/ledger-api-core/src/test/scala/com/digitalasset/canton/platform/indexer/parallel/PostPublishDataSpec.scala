// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.indexer.parallel

import com.digitalasset.canton.RepairCounter
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.{CantonTimestamp, LedgerTimeBoundaries, Offset}
import com.digitalasset.canton.ledger.participant.state.Update.CommandRejected.FinalReason
import com.digitalasset.canton.ledger.participant.state.Update.{
  RepairParticipantEventUpdate,
  SequencedCommandRejected,
  SequencedReassignmentAccepted,
  SequencedTransactionAccepted,
  TransactionAccepted,
  UnSequencedCommandRejected,
}
import com.digitalasset.canton.ledger.participant.state.{
  CompletionInfo,
  Reassignment,
  ReassignmentInfo,
  TestAcsChangeFactory,
  TransactionMeta,
}
import com.digitalasset.canton.logging.{NamedLogging, SuppressingLogger}
import com.digitalasset.canton.platform.store.backend.PersistentParticipantEventUpdateCategory
import com.digitalasset.canton.protocol.{ReassignmentId, TestUpdateId}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.daml.lf.crypto
import com.digitalasset.daml.lf.data.{Ref, Time}
import com.digitalasset.daml.lf.transaction.CommittedTransaction
import com.digitalasset.daml.lf.transaction.test.TransactionBuilder
import com.digitalasset.daml.lf.value.Value
import io.grpc.Status
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class PostPublishDataSpec extends AnyFlatSpec with Matchers with NamedLogging {
  override val loggerFactory: SuppressingLogger = SuppressingLogger(getClass)

  private val synchronizerId = SynchronizerId.tryFromString("x::synchronizer1")
  private val targetSynchronizerId = SynchronizerId.tryFromString("x::synchronizer2")
  private val party = Ref.Party.assertFromString("party")
  private val userId = Ref.UserId.assertFromString("userid1")
  private val cantonTime1 = CantonTimestamp.now()
  private val cantonTime2 = CantonTimestamp.now()
  private val commandId = Ref.CommandId.assertFromString(UUID.randomUUID().toString)
  private val paidTrafficCost = NonNegativeLong.tryCreate(465)
  private val offset = Offset.tryFromLong(15)
  private val submissionId = Some(Ref.SubmissionId.assertFromString(UUID.randomUUID().toString))
  private val updateId = TestUpdateId("15000")
  private val someHash =
    crypto.Hash.assertFromString("01cf85cfeb36d628ca2e6f583fa2331be029b6b28e877e1008fb3f862306c086")
  private val transactionMeta = TransactionMeta(
    ledgerEffectiveTime = Time.Timestamp.assertFromLong(2),
    workflowId = None,
    preparationTime = Time.Timestamp.assertFromLong(3),
    submissionSeed = someHash,
    timeBoundaries = LedgerTimeBoundaries.unconstrained,
    optUsedPackages = None,
    optNodeSeeds = None,
    optByKeyNodes = None,
  )
  private val status =
    com.google.rpc.status.Status.of(Status.Code.ABORTED.value(), "test reason", Seq.empty)
  private val messageUuid = UUID.randomUUID()

  behavior of "from"

  it should "populate post PostPublishData correctly for sequenced TransactionAccepted" in {
    val update = SequencedTransactionAccepted(
      completionInfoO = Some(
        CompletionInfo(
          actAs = List(party),
          userId = userId,
          commandId = commandId,
          optDeduplicationPeriod = None,
          submissionId = submissionId,
          paidTrafficCost = paidTrafficCost,
        )
      ),
      transactionMeta = transactionMeta,
      transactionInfo =
        TransactionAccepted.TransactionInfo(CommittedTransaction(TransactionBuilder.Empty)),
      updateId = updateId,
      synchronizerId = synchronizerId,
      recordTime = cantonTime2,
      acsChangeFactory = TestAcsChangeFactory(),
      contractInfos = Map.empty,
      traceContext = TraceContext.empty,
    )

    PostPublishData.from(
      update = update,
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe Some(
      PostPublishData(
        submissionSynchronizerId = synchronizerId,
        publishSource = PublishSource.Sequencer(
          sequencerTimestamp = cantonTime2
        ),
        userId = userId,
        commandId = commandId,
        actAs = Set(party),
        offset = offset,
        publicationTime = cantonTime1,
        submissionId = submissionId,
        accepted = true,
        isTransaction = true,
        traceContext = TraceContext.empty,
      )
    )

    PostPublishData.from(
      update = update.copy(completionInfoO = None),
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe None
  }

  it should "populate no post PostPublishData for repair transactions" in {
    PostPublishData.from(
      update = RepairParticipantEventUpdate(
        updateId = updateId,
        workflowId = None,
        synchronizerId = synchronizerId,
        events = Seq.empty,
        category = PersistentParticipantEventUpdateCategory.AcsImportTxStyle,
        repairCounter = RepairCounter(65),
        recordTime = cantonTime2,
        traceContext = TraceContext.empty,
      ),
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe None
  }

  it should "populate post PostPublishData correctly for sequenced ReassignmentAccepted" in {
    val update = SequencedReassignmentAccepted(
      optCompletionInfo = Some(
        CompletionInfo(
          actAs = List(party),
          userId = userId,
          commandId = commandId,
          optDeduplicationPeriod = None,
          submissionId = submissionId,
          paidTrafficCost = paidTrafficCost,
        )
      ),
      workflowId = None,
      updateId = updateId,
      reassignmentInfo = ReassignmentInfo(
        sourceSynchronizer = ReassignmentTag.Source(synchronizerId),
        targetSynchronizer = ReassignmentTag.Target(targetSynchronizerId),
        submitter = Some(party),
        reassignmentId = ReassignmentId.tryCreate("000123"),
        unassignmentRecordTime = CantonTimestamp.Epoch,
        isReassigningParticipant = true,
      ),
      reassignment = Reassignment.Batch(
        Reassignment.Unassign(
          contractId = Value.ContractId.V1(someHash),
          templateId = Ref.Identifier.assertFromString("pkg:Mod:Template"),
          packageName = Ref.PackageName.assertFromString("pkg"),
          stakeholders = Set(party),
          assignmentExclusivity = None,
          reassignmentCounter = 1L,
          nodeId = 0,
          keyOpt = None,
        )
      ),
      recordTime = cantonTime2,
      synchronizerId = synchronizerId,
      acsChangeFactory = TestAcsChangeFactory(),
      traceContext = TraceContext.empty,
    )

    PostPublishData.from(
      update = update,
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe Some(
      PostPublishData(
        submissionSynchronizerId = synchronizerId,
        publishSource = PublishSource.Sequencer(
          sequencerTimestamp = cantonTime2
        ),
        userId = userId,
        commandId = commandId,
        actAs = Set(party),
        offset = offset,
        publicationTime = cantonTime1,
        submissionId = submissionId,
        accepted = true,
        isTransaction = false,
        traceContext = TraceContext.empty,
      )
    )

    PostPublishData.from(
      update = update.copy(optCompletionInfo = None),
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe None
  }

  it should "populate post PostPublishData correctly for SequencedCommandRejected" in {
    val update = SequencedCommandRejected(
      completionInfo = CompletionInfo(
        actAs = List(party),
        userId = userId,
        commandId = commandId,
        optDeduplicationPeriod = None,
        submissionId = submissionId,
        paidTrafficCost = NonNegativeLong.zero,
      ),
      reasonTemplate = FinalReason(status),
      synchronizerId = synchronizerId,
      recordTime = cantonTime2,
      isTransaction = true,
      transactionHash = None,
      traceContext = TraceContext.empty,
    )

    val expected = Some(
      PostPublishData(
        submissionSynchronizerId = synchronizerId,
        publishSource = PublishSource.Sequencer(
          sequencerTimestamp = cantonTime2
        ),
        userId = userId,
        commandId = commandId,
        actAs = Set(party),
        offset = offset,
        publicationTime = cantonTime1,
        submissionId = submissionId,
        accepted = false,
        isTransaction = true,
        traceContext = TraceContext.empty,
      )
    )

    PostPublishData.from(
      update = update,
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe expected

    PostPublishData.from(
      update = update.copy(isTransaction = false),
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe expected.map(_.copy(isTransaction = false))
  }

  it should "populate post PostPublishData correctly for UnSequencedCommandRejected" in {
    val update = UnSequencedCommandRejected(
      completionInfo = CompletionInfo(
        actAs = List(party),
        userId = userId,
        commandId = commandId,
        optDeduplicationPeriod = None,
        submissionId = submissionId,
        paidTrafficCost = paidTrafficCost,
      ),
      reasonTemplate = FinalReason(status),
      synchronizerId = synchronizerId,
      recordTime = cantonTime2,
      messageUuid = messageUuid,
      isTransaction = true,
      transactionHash = None,
      traceContext = TraceContext.empty,
    )

    val expected = Some(
      PostPublishData(
        submissionSynchronizerId = synchronizerId,
        publishSource = PublishSource.Local(messageUuid),
        userId = userId,
        commandId = commandId,
        actAs = Set(party),
        offset = offset,
        publicationTime = cantonTime1,
        submissionId = submissionId,
        accepted = false,
        isTransaction = true,
        traceContext = TraceContext.empty,
      )
    )

    PostPublishData.from(
      update = update,
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe expected

    PostPublishData.from(
      update = update.copy(isTransaction = false),
      offset = offset,
      publicationTime = cantonTime1,
    ) shouldBe expected.map(_.copy(isTransaction = false))
  }
}
