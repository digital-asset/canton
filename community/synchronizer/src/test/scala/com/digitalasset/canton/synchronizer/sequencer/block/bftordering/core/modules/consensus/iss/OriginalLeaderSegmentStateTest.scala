// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.EpochState.{
  Epoch,
  Segment,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.Block
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.{
  BlockMetadata,
  EpochInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  OrderedBlock,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.MembershipForTesting
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.BudgetProvider
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec

class OriginalLeaderSegmentStateTest extends AsyncWordSpec with BftSequencerBaseTest {

  private val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering
  private implicit val mc: MetricsContext = MetricsContext.Empty
  private implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()
  private val clock = new SimClock(loggerFactory = loggerFactory)

  import OriginalLeaderSegmentStateTest.*

  "LeaderSegmentState" should {

    "assign blocks until all slots in segment are filled" in {
      val slots = NonEmpty.apply(Seq, 0L, 1L, 2L, 3L, 4L, 5L, 6L).map(BlockNumber(_))
      val segmentState = createSegmentState(slots)
      val leaderSegmentState =
        new OriginalLeaderSegmentState(
          segmentState,
          epoch,
          Seq.empty,
          Seq.empty,
          loggerFactory,
          traceContext,
        )
      // Emulate the first epoch behavior
      val initialCommits = Seq.empty

      slots.zipWithIndex.foreach { case (blockNumber, slotIndex) =>
        leaderSegmentState.canReceiveProposals shouldBe true
        leaderSegmentState.pendingSlotsToPropose shouldBe (7 - slotIndex)
        val orderedBlock = leaderSegmentState.assignToSlot(
          OrderingBlock.empty,
          latestCompletedEpochLastCommits = initialCommits,
        )
        completeBlock(segmentState, blockNumber)
        if (blockNumber == BlockNumber.First) {
          orderedBlock.canonicalCommitSet shouldBe CanonicalCommitSet(initialCommits.toSet)
        } else {
          val canonicalCommits = orderedBlock.canonicalCommitSet.sortedCommits
          canonicalCommits.size shouldBe 3
          canonicalCommits.foreach(_.message.blockMetadata.blockNumber shouldBe blockNumber - 1)
        }
      }

      leaderSegmentState.canReceiveProposals shouldBe false
      segmentState.isSegmentComplete shouldBe true
      leaderSegmentState.pendingSlotsToPropose shouldBe 0
    }

    "restore state correctly after a restart" when {

      "some blocks are already completed and no blocks are in progress" in {
        val completedBlocks =
          Seq(BlockNumber.First, BlockNumber(2L)).map(blockNumber =>
            Block(
              EpochNumber.First,
              BlockNumber(blockNumber),
              CommitCertificate(
                PrePrepare
                  .create(
                    BlockMetadata(EpochNumber.First, blockNumber),
                    ViewNumber.First,
                    OrderingBlock.empty,
                    CanonicalCommitSet(Set.empty),
                    myId,
                  )
                  .fakeSign,
                commits(blockNumber),
              ),
            )
          )
        val segmentState =
          new SegmentState(
            segment = Segment(
              myId,
              NonEmpty.apply(Seq, 0L, 2L, 4L).map(BlockNumber(_)),
            ),
            segmentIndex = 0,
            epoch,
            clock,
            completedBlocks = completedBlocks,
            abort = fail(_),
            metrics,
            loggerFactory,
            BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
          )
        val leaderSegmentState =
          new OriginalLeaderSegmentState(
            segmentState,
            epoch,
            completedBlocks,
            initialCurrentViewPrePrepareBlockNumbers = Seq.empty,
            loggerFactory,
            traceContext,
          )

        segmentState.isSegmentComplete shouldBe false
        leaderSegmentState.canReceiveProposals shouldBe true
        leaderSegmentState.nextBlockToPropose shouldBe 4L

        // Self has one slot left to assign (block=4L); assign and verify
        val orderedBlock =
          leaderSegmentState.assignToSlot(OrderingBlock.empty, commits(BlockNumber(2L)).take(1))
        orderedBlock.metadata.blockNumber shouldBe 4L
        orderedBlock.canonicalCommitSet.sortedCommits shouldBe commits(BlockNumber(2L))
        leaderSegmentState.canReceiveProposals shouldBe false
      }

      "some blocks are already completed and a block is in progress" in {
        val completedBlocks =
          Seq(BlockNumber.First, BlockNumber(2L)).map(blockNumber =>
            Block(
              EpochNumber.First,
              BlockNumber(blockNumber),
              CommitCertificate(
                PrePrepare
                  .create(
                    BlockMetadata(EpochNumber.First, blockNumber),
                    ViewNumber.First,
                    OrderingBlock.empty,
                    CanonicalCommitSet(Set.empty),
                    myId,
                  )
                  .fakeSign,
                commits(blockNumber),
              ),
            )
          )
        val currentViewPrePrepareBlockNumbers = Seq(BlockNumber(4L))
        val segmentState =
          new SegmentState(
            segment = Segment(
              myId,
              NonEmpty.apply(Seq, 0L, 2L, 4L, 6L).map(BlockNumber(_)),
            ),
            segmentIndex = 0,
            epoch,
            clock,
            completedBlocks = completedBlocks,
            abort = fail(_),
            metrics,
            loggerFactory,
            BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
          )
        val leaderSegmentState =
          new OriginalLeaderSegmentState(
            segmentState,
            epoch,
            completedBlocks,
            currentViewPrePrepareBlockNumbers,
            loggerFactory,
            traceContext,
          )

        segmentState.isSegmentComplete shouldBe false
        leaderSegmentState.canReceiveProposals shouldBe false // Because the current block is not complete
        leaderSegmentState.nextBlockToPropose shouldBe 6L
      }

      "some blocks are already completed via CommitCertificate with view > 0" in {
        val completedBlocks =
          Seq(BlockNumber.First, BlockNumber(2L)).map { blockNumber =>
            val viewNumber =
              if (blockNumber == BlockNumber.First) ViewNumber.First
              else ViewNumber(ViewNumber.First + 1)

            Block(
              EpochNumber.First,
              BlockNumber(blockNumber),
              CommitCertificate(
                PrePrepare
                  .create(
                    BlockMetadata(EpochNumber.First, blockNumber),
                    // PrePrepare.view = 0 for all blocks, and Commits.view will vary below
                    ViewNumber.First,
                    OrderingBlock.empty,
                    CanonicalCommitSet(Set.empty),
                    otherIds.head,
                  )
                  .fakeSign,
                commits(blockNumber, viewNumber),
              ),
            )
          }
        val segmentState =
          new SegmentState(
            segment = Segment(
              myId,
              NonEmpty.apply(Seq, 0L, 2L, 4L).map(BlockNumber(_)),
            ),
            segmentIndex = 0,
            epoch,
            clock,
            completedBlocks = completedBlocks,
            abort = fail(_),
            metrics,
            loggerFactory,
            BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
          )
        val leaderSegmentState =
          new OriginalLeaderSegmentState(
            segmentState,
            epoch,
            completedBlocks,
            initialCurrentViewPrePrepareBlockNumbers = Seq.empty,
            loggerFactory,
            traceContext,
          )

        segmentState.isSegmentComplete shouldBe false
        leaderSegmentState.nextBlockToPropose shouldBe 4L
        // at least one completed block in view > 0 indicates that there was a view change,
        // and thus no more proposals should be created for the local segment in this epoch.
        leaderSegmentState.observedOrderedBlockWithNonZeroView shouldBe true
        leaderSegmentState.canReceiveProposals shouldBe false
      }
    }

    "assign block with empty canonical commit set just after genesis" in {
      val segmentState =
        new SegmentState(
          segment = Segment(myId, NonEmpty.apply(Seq, 0L, 2L, 4L, 6L).map(BlockNumber(_))),
          segmentIndex = 0,
          epoch,
          clock,
          completedBlocks = Seq.empty,
          abort = fail(_),
          metrics,
          loggerFactory,
          BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
        )
      val leaderSegmentState =
        new OriginalLeaderSegmentState(
          segmentState,
          epoch,
          Seq.empty,
          Seq.empty,
          loggerFactory,
          traceContext,
        )

      val orderedBlock = leaderSegmentState.assignToSlot(
        OrderingBlock.empty,
        latestCompletedEpochLastCommits = Seq.empty,
      )

      orderedBlock.canonicalCommitSet shouldBe CanonicalCommitSet.empty
    }

    "tell when this node is blocking progress" in {
      val membership = MembershipForTesting(myId, otherIds)
      val epoch = Epoch(
        EpochInfo.forTesting(
          number = EpochNumber.First,
          startBlockNumber = BlockNumber.First,
          length = 12,
        ),
        currentMembership = membership,
        previousMembership = membership, // Not relevant for the test
      )
      val mySegment =
        epoch.segments.find(_.originalLeader == myId).getOrElse(fail("myId should have a segment"))

      val segmentState =
        new SegmentState(
          segment = mySegment,
          segmentIndex = 0,
          epoch,
          clock,
          completedBlocks = Seq.empty,
          abort = fail(_),
          metrics,
          loggerFactory,
          BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
        )
      val leaderSegmentState =
        new OriginalLeaderSegmentState(
          segmentState,
          epoch,
          Seq.empty,
          Seq.empty,
          loggerFactory,
          traceContext,
        )

      val anotherNodeSegment =
        epoch.segments
          .find(_.originalLeader != myId)
          .getOrElse(fail("there should be more than one segment"))

      (0 until mySegment.slotNumbers.size).foreach { relativeIndex =>
        leaderSegmentState.isProgressBlocked shouldBe false

        leaderSegmentState.confirmCompleteBlockStored(
          anotherNodeSegment.slotNumbers(relativeIndex),
          isEmpty = false,
        )

        leaderSegmentState.isProgressBlocked shouldBe true
        val orderedBlock = leaderSegmentState.assignToSlot(OrderingBlock.empty, Seq.empty)
        completeBlock(segmentState, orderedBlock.metadata.blockNumber)
      }
      succeed
    }

    "assign all empty blocks to rest of segment" in {
      val slots = NonEmpty.apply(Seq, 0L, 2L, 4L, 6L, 8L, 10L).map(BlockNumber(_))
      val segmentState = createSegmentState(slots)
      val leaderSegmentState =
        new OriginalLeaderSegmentState(
          segmentState,
          epoch,
          Seq.empty,
          Seq.empty,
          loggerFactory,
          traceContext,
        )
      val initialCommits = Seq.empty

      // Assign first couple of blocks normally
      leaderSegmentState.canReceiveProposals shouldBe true
      val orderedBlock1 = leaderSegmentState.assignToSlot(OrderingBlock.empty, initialCommits)
      orderedBlock1.metadata.blockNumber shouldBe 0L
      orderedBlock1.batchRefs shouldBe Seq.empty
      completeBlock(segmentState, BlockNumber.First)

      leaderSegmentState.canReceiveProposals shouldBe true
      val orderedBlock2 =
        leaderSegmentState.assignToSlot(OrderingBlock.empty, initialCommits)
      orderedBlock2.metadata.blockNumber shouldBe 2L
      orderedBlock2.batchRefs shouldBe Seq.empty
      orderedBlock2.canonicalCommitSet.sortedCommits should not be empty
      completeBlock(segmentState, BlockNumber(2L))

      // Now flush rest of segment by assigning all remaining empty blocks
      val remainingBlocks = leaderSegmentState.assignAllEmptyBlocksToRestOfSegment()

      // Verify we have blocks for slots 4L, 6L, 8L, 10L
      remainingBlocks should have size 4
      remainingBlocks.map(_.metadata.blockNumber) should contain inOrderOnly (
        BlockNumber(4L),
        BlockNumber(6L),
        BlockNumber(8L),
        BlockNumber(10L),
      )

      // Verify all remaining blocks are empty
      remainingBlocks.foreach { block =>
        block.batchRefs shouldBe Seq.empty
        block.canonicalCommitSet shouldBe CanonicalCommitSet(Set.empty)
      }

      // Verify we cannot receive more proposals
      leaderSegmentState.canReceiveProposals shouldBe false

      // verify we can complete the segment using those empty blocks, even out of order
      remainingBlocks.reverse.foreach(block => completeBlock(segmentState, block))
      segmentState.isSegmentComplete shouldBe true
    }
  }

  private def createSegmentState(
      slots: NonEmpty[Seq[BlockNumber]],
      completedBlocks: Seq[Block] = Seq.empty,
  ) =
    new SegmentState(
      segment = Segment(myId, slots),
      segmentIndex = 0,
      epoch,
      clock,
      completedBlocks = completedBlocks,
      abort = fail(_),
      metrics,
      loggerFactory,
      BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
    )

  private def completeBlock(segmentState: SegmentState, blockNumber: BlockNumber): Unit = {
    val metadata = BlockMetadata.mk(0, blockNumber)
    val orderedBlock = OrderedBlock(metadata, Seq.empty, CanonicalCommitSet.empty)
    completeBlock(segmentState, orderedBlock)
  }

  private def completeBlock(segmentState: SegmentState, orderedBlock: OrderedBlock): Unit = {
    val metadata = orderedBlock.metadata
    val blockNumber = metadata.blockNumber
    val prePrepare =
      PrePrepare
        .create(
          metadata,
          ViewNumber.First,
          OrderingBlock(orderedBlock.batchRefs),
          orderedBlock.canonicalCommitSet,
          from = segmentState.segment.originalLeader,
        )
        .fakeSign
    val ppHash = prePrepare.message.hash
    val _ = assertNoLogs(segmentState.processEvent(PbftSignedNetworkMessage(prePrepare)))
    segmentState.processEvent(prePrepare.message.stored)

    otherIds.foreach { node =>
      val prepare =
        Prepare
          .create(metadata, ViewNumber.First, ppHash, from = node)
          .fakeSign
      val _ = assertNoLogs(segmentState.processEvent(PbftSignedNetworkMessage(prepare)))
    }
    segmentState.processEvent(PreparesStored(metadata, ViewNumber.First))

    otherIds.foreach { node =>
      val commit =
        Commit
          .create(metadata, ViewNumber.First, ppHash, CantonTimestamp.Epoch, from = node)
          .fakeSign
      val _ = assertNoLogs(segmentState.processEvent(PbftSignedNetworkMessage(commit)))
    }
    segmentState.processEvent(prePrepare.message.stored)
    segmentState.processEvent(PreparesStored(metadata, ViewNumber.First))
    segmentState.isBlockComplete(blockNumber) shouldBe false
    segmentState.confirmCompleteBlockStored(blockNumber)
    segmentState.isBlockComplete(blockNumber) shouldBe true
  }
}

object OriginalLeaderSegmentStateTest {

  private val myId = BftNodeId("self")
  private val otherIds = (1 to 3).map { index =>
    BftNodeId(s"node$index")
  }.toSet
  private def currentMembership(implicit pv: ProtocolVersion) =
    MembershipForTesting(myId, otherIds)
  private def epoch(implicit pv: ProtocolVersion) =
    Epoch(
      EpochInfo.forTesting(EpochNumber.First, startBlockNumber = BlockNumber.First, 7),
      currentMembership,
      previousMembership = currentMembership, // not relevant
    )

  private def commits(
      blockNumber: BlockNumber,
      viewNumber: ViewNumber = ViewNumber.First,
  )(implicit synchronizerProtocolVersion: ProtocolVersion) = (otherIds + myId)
    .map { node =>
      Commit
        .create(
          BlockMetadata.mk(EpochNumber.First, blockNumber),
          viewNumber,
          Hash.digest(HashPurpose.BftOrderingPbftBlock, ByteString.EMPTY, HashAlgorithm.Sha256),
          CantonTimestamp.Epoch,
          from = node,
        )
        .fakeSign
    }
    .toSeq
    .sorted
}
