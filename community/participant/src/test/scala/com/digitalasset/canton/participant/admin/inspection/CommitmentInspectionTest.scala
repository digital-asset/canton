// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.inspection

import cats.Eval
import cats.syntax.option.*
import com.daml.ledger.api.v2.state_service.GetActiveContractsResponse
import com.daml.ledger.api.v2.topology_transaction.TopologyTransaction
import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.ledger.participant.state.InternalIndexService.{
  AcsUpdate,
  AcsUpdateContainer,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.commitment.AcsCommitmentSenderImplTest.defaultSync
import com.digitalasset.canton.participant.commitment.{ReceivedAcsCommitments, Timepoint}
import com.digitalasset.canton.participant.protocol.messages.{
  AcsCommitmentState,
  ComputedAcsDigest,
  TimeRange,
}
import com.digitalasset.canton.participant.store.AcsCommitmentPeriodStore.CommitmentMatchPeriod
import com.digitalasset.canton.participant.store.AcsDigestStore.{
  AcsDigest,
  AcsDigestUpdate,
  HashedDigest,
  InternedParticipantId,
}
import com.digitalasset.canton.participant.store.db.{DbAcsCommitmentPeriodStore, DbAcsDigestStore}
import com.digitalasset.canton.participant.store.memory.{
  InMemoryAcsCommitmentPeriodStore,
  InMemoryAcsDigestStore,
}
import com.digitalasset.canton.participant.store.{
  AcsCommitmentPeriodStore,
  AcsDigestStore,
  TestDigestUtils,
}
import com.digitalasset.canton.participant.sync.SyncPersistentStateManager
import com.digitalasset.canton.platform.config.ActiveContractsServiceStreamsConfigOverrides
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SynchronizerOffset
import com.digitalasset.canton.platform.store.interning.MockStringInterning
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.store.db.DbTest
import com.digitalasset.canton.topology.DefaultTestIdentities.*
import com.digitalasset.canton.topology.{ParticipantId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.PekkoUtil.RecoveryStrategy
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasActorSystem,
  HasExecutionContext,
  LfPartyId,
}
import com.digitalasset.daml.lf.data.Ref.Party
import com.digitalasset.nonempty.NonEmptyUtil
import com.google.protobuf.ByteString
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.Future

sealed trait CommitmentInspectionTest
    extends AnyWordSpec
    with BaseTest
    with FailOnShutdown
    with HasExecutionContext
    with HasActorSystem
    with TestDigestUtils {

  import CommitmentInspectionTest.*

  private lazy val mockStringInterning = new MockStringInterning

  private def makeCommitmentInspection(
      synchronizerOffsets: Seq[SynchronizerOffset] = Seq.empty,
      acsUpdates: Seq[AcsUpdateContainer] = Seq.empty,
  ): (CommitmentInspection, SyncPersistentStateManager) = {
    val stateManager = mock[SyncPersistentStateManager]
    val internalIndexService = makeInternalIndexService(acsUpdates)

    val commitmentInspection = new CommitmentInspection(
      syncPersistentStateManager = stateManager,
      synchronizerOffsetStore = SynchronizerOffsetInMemoryStore.create(synchronizerOffsets),
      internalIndexService = Eval.now(internalIndexService),
      stringInterningEval = Eval.now(mockStringInterning),
      loggerFactory = loggerFactory,
      parallelism = PositiveInt.tryCreate(4),
    )
    (commitmentInspection, stateManager)
  }

  protected def makeDigestStore(mockStringInterning: MockStringInterning): AcsDigestStore

  protected def makeCommitmentPeriodStore(
      mockStringInterning: MockStringInterning
  ): AcsCommitmentPeriodStore

  private val synchronizerOffsets = Seq(
    makeSynchronizerOffset(12),
    makeSynchronizerOffset(20),
    makeSynchronizerOffset(30),
    makeSynchronizerOffset(35),
    makeSynchronizerOffset(45),
  )

  "lookupCheckpointsWithinCommitmentPeriod" should {
    "return an empty sequence when no checkpoints exist" in {
      val (commitmentInspection, _) = makeCommitmentInspection(synchronizerOffsets)

      val digestStore = makeDigestStore(mockStringInterning)

      val checkpoints = commitmentInspection
        .lookupCheckpointsWithinCommitmentPeriod(
          acsDigestStore = digestStore,
          synchronizerId = synchronizerId,
          timeRange = TimeRange(ts(10), ts(40)),
          includeNonTickCheckpoints = false,
        )
        .futureValueUS

      checkpoints shouldBe Seq.empty
    }

    "return an empty sequence when checkpoints exist, but not within the requested period" in {
      val (commitmentInspection, _) = makeCommitmentInspection(synchronizerOffsets)

      val digestStore = makeDigestStore(mockStringInterning)

      val checkpointsToInsert = Seq(
        AcsDigestStore
          .Checkpoint(tp(10), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(15), AcsDigestStore.CheckpointType.ReconciliationIntervalBoundary),
      )

      checkpointsToInsert.foreach { checkpointToInsert =>
        digestStore.insertCheckpointTime(checkpointToInsert).futureValueUS
      }

      commitmentInspection
        .lookupCheckpointsWithinCommitmentPeriod(
          acsDigestStore = digestStore,
          synchronizerId = synchronizerId,
          timeRange = TimeRange(ts(20), ts(40)),
          includeNonTickCheckpoints = true,
        )
        .futureValueUS shouldBe Seq.empty

      // Checkpoint at 15 shouldn't be returned since 15 is exclusive
      commitmentInspection
        .lookupCheckpointsWithinCommitmentPeriod(
          acsDigestStore = digestStore,
          synchronizerId = synchronizerId,
          timeRange = TimeRange(ts(15), ts(40)),
          includeNonTickCheckpoints = true,
        )
        .futureValueUS shouldBe Seq.empty
    }

    "return the expected checkpoints when they exist" in {
      val (commitmentInspection, _) = makeCommitmentInspection(synchronizerOffsets)

      val digestStore = makeDigestStore(mockStringInterning)

      val checkpointsToInsert = Seq(
        AcsDigestStore
          .Checkpoint(tp(5), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(10), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(15), AcsDigestStore.CheckpointType.ReconciliationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(20), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore.Checkpoint(tp(30), AcsDigestStore.CheckpointType.PartyHostingChange),
        AcsDigestStore
          .Checkpoint(tp(40), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore.Checkpoint(tp(50), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
      )

      checkpointsToInsert.foreach { checkpointToInsert =>
        digestStore.insertCheckpointTime(checkpointToInsert).futureValueUS
      }

      val tickOnlyCheckpoints = commitmentInspection
        .lookupCheckpointsWithinCommitmentPeriod(
          acsDigestStore = digestStore,
          synchronizerId = synchronizerId,
          timeRange = TimeRange(ts(10), ts(40)),
          includeNonTickCheckpoints = false,
        )
        .futureValueUS

      val checkpointsOfAllTypes = commitmentInspection
        .lookupCheckpointsWithinCommitmentPeriod(
          acsDigestStore = digestStore,
          synchronizerId = synchronizerId,
          timeRange = TimeRange(ts(10), ts(40)),
          includeNonTickCheckpoints = true,
        )
        .futureValueUS

      tickOnlyCheckpoints shouldBe Seq(
        AcsDigestStore
          .Checkpoint(tp(15), AcsDigestStore.CheckpointType.ReconciliationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(20), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore.Checkpoint(tp(40), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
      )

      checkpointsOfAllTypes shouldBe Seq(
        AcsDigestStore
          .Checkpoint(tp(15), AcsDigestStore.CheckpointType.ReconciliationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(20), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore.Checkpoint(tp(30), AcsDigestStore.CheckpointType.PartyHostingChange),
        AcsDigestStore.Checkpoint(tp(40), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
      )
    }
  }

  "lookupAcsComputedDigests" should {
    "return an empty sequence when no checkpoints exist" in {
      val (commitmentInspection, stateManager) = makeCommitmentInspection(synchronizerOffsets)

      val digestStore = makeDigestStore(mockStringInterning)

      when(stateManager.acsDigestStore(synchronizerId)).thenReturn(digestStore.some)

      val computedDigests = commitmentInspection
        .lookupAcsComputedDigests(
          synchronizerId,
          TimeRange(ts(10), ts(40)),
          participant2,
          includeNonTickCheckpoints = false,
        )
        .futureValueUS

      computedDigests shouldBe Seq.empty
    }

    "return the expected computed digests when checkpoints exist" in {
      val (commitmentInspection, stateManager) = makeCommitmentInspection(synchronizerOffsets)

      val digestStore = makeDigestStore(mockStringInterning)

      when(stateManager.acsDigestStore(synchronizerId)).thenReturn(digestStore.some)

      val checkpointsToInsert = Seq(
        AcsDigestStore
          .Checkpoint(tp(10), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(15), AcsDigestStore.CheckpointType.ReconciliationIntervalBoundary),
        AcsDigestStore
          .Checkpoint(tp(20), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
        AcsDigestStore.Checkpoint(tp(30), AcsDigestStore.CheckpointType.PartyHostingChange),
        AcsDigestStore.Checkpoint(tp(40), AcsDigestStore.CheckpointType.AffirmationIntervalBoundary),
      )

      checkpointsToInsert.foreach { checkpointToInsert =>
        digestStore.insertCheckpointTime(checkpointToInsert).futureValueUS
      }

      val digestUpdatesToInsert = Seq(
        makeAcsDigestUpdate(mockStringInterning, participant2, tp(13), genRawDigest(0x2a)),
        // An update for a different participant to be filtered out
        makeAcsDigestUpdate(mockStringInterning, participant3, tp(13), genRawDigest(0x3a)),
        makeAcsDigestUpdate(mockStringInterning, participant2, tp(18), genRawDigest(0x4a)),
        makeAcsDigestUpdate(mockStringInterning, participant2, tp(27), genRawDigest(0x4b)),
        makeAcsDigestUpdate(mockStringInterning, participant2, tp(28), genRawDigest(0x5a)),
      )

      digestStore.participant.upsertDigestUpdates(digestUpdatesToInsert).futureValueUS

      val computedDigestsForTickOnly = commitmentInspection
        .lookupAcsComputedDigests(
          synchronizerId,
          TimeRange(ts(10).immediatePredecessor, ts(39)),
          participant2,
          includeNonTickCheckpoints = false,
        )
        .futureValueUS

      computedDigestsForTickOnly shouldBe Seq(
        ComputedAcsDigest(
          counterparticipantId = participant2,
          validity = TimeRange(ts(13).immediatePredecessor, ts(15)),
          isIntermediateCheckpoint = false,
          digestHash = genHashedDigest(genRawDigest(0x2a)),
        ),
        ComputedAcsDigest(
          counterparticipantId = participant2,
          validity = TimeRange(ts(18).immediatePredecessor, ts(20)),
          isIntermediateCheckpoint = false,
          digestHash = genHashedDigest(genRawDigest(0x4a)),
        ),
      )

      val computedDigestsForAllCheckpointTypes = commitmentInspection
        .lookupAcsComputedDigests(
          synchronizerId,
          TimeRange(ts(10), ts(39)),
          participant2,
          includeNonTickCheckpoints = true,
        )
        .futureValueUS

      computedDigestsForAllCheckpointTypes shouldBe Seq(
        ComputedAcsDigest(
          counterparticipantId = participant2,
          validity = TimeRange(ts(13).immediatePredecessor, ts(15)),
          isIntermediateCheckpoint = false,
          digestHash = genHashedDigest(genRawDigest(0x2a)),
        ),
        ComputedAcsDigest(
          counterparticipantId = participant2,
          validity = TimeRange(ts(18).immediatePredecessor, ts(20)),
          isIntermediateCheckpoint = false,
          digestHash = genHashedDigest(genRawDigest(0x4a)),
        ),
        ComputedAcsDigest(
          counterparticipantId = participant2,
          validity = TimeRange(ts(28).immediatePredecessor, ts(30)),
          isIntermediateCheckpoint = true,
          digestHash = genHashedDigest(genRawDigest(0x5a)),
        ),
      )
    }
  }

  "lookupAcsCommitmentStates" should {
    "return an empty sequence when there are no matched commitment periods" in {
      val (commitmentInspection, stateManager) = makeCommitmentInspection()

      val t10 = ts(10)
      val t40 = ts(40)

      val commitmentPeriodStore = makeCommitmentPeriodStore(mockStringInterning)

      when(stateManager.acsCommitmentPeriodStore(synchronizerId))
        .thenReturn(commitmentPeriodStore.some)

      val commitmentStates = commitmentInspection
        .lookupAcsCommitmentStates(
          synchronizerId,
          TimeRange(t10, t40),
          participant2,
          limit = PositiveInt.tryCreate(5),
        )
        .futureValueUS

      commitmentStates shouldBe Seq.empty
    }

    "return the expected states when there are match commitment periods" in {

      def makeAcsCommitmentProtocolMessage(
          fromExclusive: CantonTimestamp,
          toInclusive: CantonTimestamp,
          hashedDigest: HashedDigest,
      ) = {
        val acsCommitment = AcsCommitment
          .create(
            synchronizerId = physicalSynchronizerId,
            sender = participant2.toLf,
            counterparticipant = participant1.toLf,
            period = CommitmentPeriod.tryCreate(fromExclusive, toInclusive),
            digest = hashedDigest,
            protocolVersion = ProtocolVersion.latest,
          )

        AcsCommitmentProtocolMessage
          .create(
            acsCommitment = acsCommitment.getOrElse(throw new IllegalArgumentException()),
            signature = TestSignatures.noSignature,
            sizeLimit = PositiveInt.tryCreate(1000),
            protocolVersion = testedProtocolVersion,
          )
          .getOrElse(throw new IllegalArgumentException())
      }

      def makeAcsUpdatePayload(messages: AcsCommitmentProtocolMessage*): ByteString =
        ReceivedAcsCommitments(NonEmptyUtil.fromUnsafe(messages))
          .toByteString(ProtocolVersion.latest)

      val acsUpdates = Seq(
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(20), ts(25), genHashedDigest(genRawDigest(0x3c))),
              // This one should be picked
              makeAcsCommitmentProtocolMessage(ts(30), ts(35), genHashedDigest(genRawDigest(0x3b))),
              makeAcsCommitmentProtocolMessage(ts(40), ts(50), genHashedDigest(genRawDigest(0x3e))),
            )
          ),
          synchronizerTime = ts(30),
          offset = off(30),
          traceContext = TraceContext.empty,
        ),
        // This one should not be used for matching
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(35), ts(40), genHashedDigest(genRawDigest(0x3f)))
            )
          ),
          synchronizerTime = ts(35),
          offset = off(35),
          traceContext = TraceContext.empty,
        ),
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              // This one should be picked
              makeAcsCommitmentProtocolMessage(ts(41), ts(44), genHashedDigest(genRawDigest(0x4b))),
              makeAcsCommitmentProtocolMessage(ts(44), ts(60), genHashedDigest(genRawDigest(0x4c))),
            )
          ),
          synchronizerTime = ts(40),
          offset = off(40),
          traceContext = TraceContext.empty,
        ),
        // This one should not be used for matching
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(44), ts(47), genHashedDigest(genRawDigest(0x4e)))
            )
          ),
          synchronizerTime = ts(44),
          offset = off(44),
          traceContext = TraceContext.empty,
        ),
        // This one should not be used for matching
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(47), ts(50), genHashedDigest(genRawDigest(0x4f)))
            )
          ),
          synchronizerTime = ts(47),
          offset = off(47),
          traceContext = TraceContext.empty,
        ),
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(50), ts(60), genHashedDigest(genRawDigest(0x5b)))
            )
          ),
          synchronizerTime = ts(50),
          offset = off(50),
          traceContext = TraceContext.empty,
        ),
        AcsUpdateContainer(
          acsUpdate = AcsUpdate.AcsCommitment(
            makeAcsUpdatePayload(
              makeAcsCommitmentProtocolMessage(ts(60), ts(70), genHashedDigest(genRawDigest(0x6b)))
            )
          ),
          synchronizerTime = ts(60),
          offset = off(60),
          traceContext = TraceContext.empty,
        ),
      )

      val (commitmentInspection, stateManager) =
        makeCommitmentInspection(
          acsUpdates = acsUpdates
        )

      val commitmentPeriodStore = makeCommitmentPeriodStore(mockStringInterning)

      commitmentPeriodStore
        .persistMatchingOutcome(
          deleteOutstanding = Seq.empty,
          deleteMismatched = Seq.empty,
          insertOutstanding = Seq(
            CommitmentMatchPeriod[HashedDigest, Unit](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(10),
              toInclusive = ts(20),
              hashedDigest = genHashedDigest(genRawDigest(0x1a)),
              offset = (),
            ),
            CommitmentMatchPeriod[HashedDigest, Unit](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(20),
              toInclusive = ts(30),
              hashedDigest = genHashedDigest(genRawDigest(0x2a)),
              offset = (),
            ),
          ),
          insertMismatchedOrUnexpected = Seq(
            CommitmentMatchPeriod[Option[HashedDigest], Offset](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(30),
              toInclusive = ts(40),
              hashedDigest = genHashedDigest(genRawDigest(0x3a)).some,
              offset = off(30),
            ),
            CommitmentMatchPeriod[Option[HashedDigest], Offset](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(40),
              toInclusive = ts(50),
              hashedDigest = None,
              offset = off(40),
            ),
          ),
          insertMatched = Seq(
            CommitmentMatchPeriod[Unit, Offset](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(50),
              toInclusive = ts(60),
              hashedDigest = (),
              offset = off(50),
            ),
            // This one should be filtered out, because ts = 60 is exclusive
            CommitmentMatchPeriod[Unit, Offset](
              participant = mockStringInterning.participantId.internalize(participant2.toLf),
              fromExclusive = ts(60),
              toInclusive = ts(70),
              hashedDigest = (),
              offset = off(60),
            ),
          ),
        )
        .futureValueUS

      when(stateManager.acsCommitmentPeriodStore(synchronizerId))
        .thenReturn(commitmentPeriodStore.some)

      val commitmentStates = commitmentInspection
        .lookupAcsCommitmentStates(
          synchronizerId,
          TimeRange(ts(5), ts(60)),
          participant2,
          limit = PositiveInt.tryCreate(5),
        )
        .futureValueUS

      val expectedCommitmentStates = Seq(
        AcsCommitmentState(
          counterparticipantId = participant2,
          validity = TimeRange(ts(10), ts(20)),
          state = AcsCommitmentState.State.Outstanding(genHashedDigest(genRawDigest(0x1a))),
        ),
        AcsCommitmentState(
          counterparticipantId = participant2,
          validity = TimeRange(ts(20), ts(30)),
          state = AcsCommitmentState.State.Outstanding(genHashedDigest(genRawDigest(0x2a))),
        ),
        AcsCommitmentState(
          counterparticipantId = participant2,
          validity = TimeRange(ts(30), ts(40)),
          state = AcsCommitmentState.State.Mismatch(
            expectedDigestHash = genHashedDigest(genRawDigest(0x3a)),
            receivedDigestHash = genHashedDigest(genRawDigest(0x3b)),
          ),
        ),
        AcsCommitmentState(
          counterparticipantId = participant2,
          validity = TimeRange(ts(40), ts(50)),
          state = AcsCommitmentState.State.Unexpected(
            receivedDigestHash = genHashedDigest(genRawDigest(0x4b))
          ),
        ),
        AcsCommitmentState(
          counterparticipantId = participant2,
          validity = TimeRange(ts(50), ts(60)),
          state = AcsCommitmentState.State.Match(
            genHashedDigest(genRawDigest(0x5b))
          ),
        ),
      )

      commitmentStates shouldBe expectedCommitmentStates

      val commitmentStatesWithLimit = commitmentInspection
        .lookupAcsCommitmentStates(
          synchronizerId,
          TimeRange(ts(5), ts(60)),
          participant2,
          limit = PositiveInt.tryCreate(3),
        )
        .futureValueUS

      commitmentStatesWithLimit shouldBe expectedCommitmentStates.take(3)
    }
  }

  // We only need the acsUpdates method
  private def makeInternalIndexService(
      acsUpdates: Seq[AcsUpdateContainer]
  ): InternalIndexService = {
    val acsUpdatesOrdered = acsUpdates.sortBy(_.offset)

    new InternalIndexService {
      override def activeContracts(
          partyIds: Set[LfPartyId],
          validAt: Option[Offset],
          recoveryStrategy: RecoveryStrategy,
      )(implicit traceContext: TraceContext): Source[GetActiveContractsResponse, NotUsed] = ???

      override def topologyTransactions(
          partyId: LfPartyId,
          fromExclusive: Offset,
          recoveryStrategy: RecoveryStrategy,
      )(implicit traceContext: TraceContext): Source[TopologyTransaction, NotUsed] = ???

      override def acsUpdates(
          synchronizerId: SynchronizerId,
          fromExclusive: Option[Offset],
          recoveryStrategy: RecoveryStrategy,
      )(implicit traceContext: TraceContext): Source[AcsUpdateContainer, NotUsed] =
        fromExclusive match {
          case Some(from) => Source(acsUpdatesOrdered.filter(_.offset >= from))
          case None => Source(acsUpdatesOrdered)
        }

      override def acs(
          synchronizerId: SynchronizerId,
          activeAt: Offset,
          stakeholders1: Set[Party],
          stakeholders2: Set[Party],
          configOverrides: ActiveContractsServiceStreamsConfigOverrides,
          recoveryStrategy: RecoveryStrategy,
      )(implicit traceContext: TraceContext): Source[InternalIndexService.ActiveContract, NotUsed] =
        ???

      override def counterParties(
          synchronizerId: SynchronizerId,
          activeAt: Offset,
          party: Option[Party],
          configOverrides: ActiveContractsServiceStreamsConfigOverrides,
          recoveryStrategy: RecoveryStrategy,
      )(implicit traceContext: TraceContext): Source[LfPartyId, NotUsed] = ???

      override def indexerPrunedUpTo(implicit traceContext: TraceContext): Future[Option[Offset]] =
        ???
    }
  }
}

object CommitmentInspectionTest extends TestDigestUtils {

  def makeAcsDigestUpdate(
      mockStringInterning: MockStringInterning,
      participantId: ParticipantId,
      timepoint: Timepoint,
      digest: ByteString,
  ): AcsDigestUpdate[InternedParticipantId] =
    AcsDigestUpdate(
      digestUpdate = AcsDigest(
        key = mockStringInterning.participantId.internalize(participantId.toLf),
        offset = timepoint.offset,
        timestamp = timepoint.recordTime,
        digestO = digest.some,
        trace = None,
      ),
      replacesOffset = None,
    )

  def makeSynchronizerOffset(epochSeconds: Int) =
    SynchronizerOffset(
      off(epochSeconds),
      synchronizerId,
      ts(epochSeconds).underlying,
      ts(epochSeconds).underlying,
    )

}

abstract class CommitmentInspectionTestDb extends CommitmentInspectionTest {
  self: DbTest =>

  override protected def makeDigestStore(mockStringInterning: MockStringInterning): AcsDigestStore =
    new DbAcsDigestStore(
      indexedSynchronizer = defaultSync,
      Eval.now(mockStringInterning),
      storage,
      loggerFactory,
      timeouts,
    )

  override protected def makeCommitmentPeriodStore(mockStringInterning: MockStringInterning) =
    new DbAcsCommitmentPeriodStore(
      storage,
      indexedSynchronizer = defaultSync,
      Eval.now(mockStringInterning),
      timeouts,
      loggerFactory,
      futureSupervisor,
      enableConsistencyChecks = false,
    )

  override def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    import storage.api.*
    storage.update(
      DBIO.seq(
        sqlu"truncate table par_acs_commitment_period_outstanding",
        sqlu"truncate table par_acs_commitment_period_mismatch",
        sqlu"truncate table par_acs_commitment_period_match",
        sqlu"truncate table par_acs_running_digests_checkpoint",
        sqlu"truncate table par_acs_participant_running_digest",
      ),
      functionFullName,
    )
  }
}

class CommitmentInspectionTestInMemory extends CommitmentInspectionTest {
  override def makeDigestStore(mockStringInterning: MockStringInterning): AcsDigestStore =
    InMemoryAcsDigestStore.create(Eval.now(mockStringInterning), loggerFactory)

  override def makeCommitmentPeriodStore(
      mockStringInterning: MockStringInterning
  ): AcsCommitmentPeriodStore = new InMemoryAcsCommitmentPeriodStore(
    Eval.now(mockStringInterning),
    loggerFactory,
    futureSupervisor,
    enableConsistencyChecks = false,
  )
}

//class CommitmentInspectionTestPostgres extends CommitmentInspectionTestDb with PostgresTest
//class CommitmentInspectionTestH2 extends CommitmentInspectionTestDb with H2Test
