// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.SelfEnv
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.EpochState.Epoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.{
  BlockMetadata,
  EpochInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.MembershipForTesting
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  PrePrepare,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.{
  BudgetProvider,
  EnqueueResult,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec

import scala.annotation.unused

class EpochStateTest extends AsyncWordSpec with BftSequencerBaseTest {

  import EpochStateTest.*

  private val clock = new SimClock(loggerFactory = loggerFactory)
  implicit private val config: BftBlockOrdererConfig = BftBlockOrdererConfig()

  "EpochState" should {

    "return the last block's completed commit messages" when {
      "created with the last block already completed" in {
        val epochInfo =
          EpochInfo.forTesting(
            number = EpochNumber.First,
            startBlockNumber = BlockNumber.First,
            length = 7,
          )
        val membership = MembershipForTesting(myId, otherIds)
        val epoch =
          Epoch(
            epochInfo,
            currentMembership = membership,
            previousMembership = membership, // Not relevant for the test
          )
        val epochState =
          new EpochState[SelfEnv](
            epoch,
            clock,
            fail(_),
            metrics,
            segmentModuleRefFactory,
            loggerFactory = loggerFactory,
            timeouts = timeouts,
            completedBlocks = Seq(
              EpochStore.Block(
                EpochNumber.First,
                BlockNumber(6L),
                CommitCertificate(pp, Seq(commit)),
              )
            ),
          )

        epochState.lastBlockCommitMessages should contain only commit
      }
    }

    "complete epoch once all blocks are stored" in {
      val epochInfo =
        EpochInfo.forTesting(
          number = EpochNumber.First,
          startBlockNumber = BlockNumber.First,
          length = 7,
        )
      val membership = MembershipForTesting(myId, otherIds)
      val epoch =
        Epoch(
          epochInfo,
          currentMembership = membership,
          previousMembership = membership, // Not relevant for the test
        )

      val epochState =
        new EpochState[SelfEnv](
          epoch,
          clock,
          fail(_),
          metrics,
          segmentModuleRefFactory,
          loggerFactory = loggerFactory,
          timeouts = timeouts,
        )

      epochState.epochCompletionStatus.isComplete shouldBe false

      List(1L, 6L, 3L, 4L, BlockNumber.First, 5L).foreach { blockNumber =>
        epochState.confirmBlockCompleted(
          BlockMetadata.mk(EpochNumber.First, blockNumber),
          CommitCertificate(pp, Seq.empty),
        )
        epochState.epochCompletionStatus.isComplete shouldBe false
      }
      epochState.confirmBlockCompleted(
        BlockMetadata.mk(EpochNumber.First, 2L),
        CommitCertificate(pp, Seq.empty),
      )

      epochState.epochCompletionStatus.isComplete shouldBe true
    }

    "create segment modules with shared budget provider" in {
      val epochInfo =
        EpochInfo.forTesting(
          number = EpochNumber.First,
          startBlockNumber = BlockNumber.First,
          length = 7,
        )
      val membership = MembershipForTesting(myId, otherIds)
      val epoch =
        Epoch(
          epochInfo,
          currentMembership = membership,
          previousMembership = membership, // Not relevant for the test
        )
      // Capture the first segment's budget for myId, then verify every later segment gets that
      //  exact budget instance from the provider shared by the epoch.
      var globalBudgetForMyId: Option[QueueMemoryBudget] = None
      var checkedAtLeastOnce = false

      // EpochState invokes this factory as it creates its segment modules. Checks the budget while
      //  each SegmentState is available, without needing to start the module.
      def segmentModuleRefFactoryThatChecksWeUseSameBudget(
          segmentState: SegmentState,
          @unused _epochMetricsAccumulator: EpochMetricsAccumulator,
      ): ModuleRef[ConsensusSegment.Message] = {

        val thisSegmentBudgetForMyId =
          segmentState.budgetProviderForFutureViewMessages.budgetForNode(myId)

        globalBudgetForMyId match {
          case Some(alreadyExistingBudget) =>
            checkedAtLeastOnce = true
            alreadyExistingBudget should be theSameInstanceAs thisSegmentBudgetForMyId
          case None =>
            // This is the first segment module we create, so we store the budget for myId
            globalBudgetForMyId = Some(thisSegmentBudgetForMyId)
        }

        new ModuleRef[ConsensusSegment.Message] {
          override def asyncSend(msg: ConsensusSegment.Message)(implicit
              traceContext: TraceContext,
              metricsContext: MetricsContext,
          ): Unit = ()
        }
      }

      val epochState =
        new EpochState[SelfEnv](
          epoch,
          clock,
          fail(_),
          metrics,
          segmentModuleRefFactoryThatChecksWeUseSameBudget,
          loggerFactory = loggerFactory,
          timeouts = timeouts,
        )

      // Segment modules are lazy, so requesting their statuses triggers their creation and the
      //  budget-instance checks above.
      epochState.requestSegmentStatuses()
      globalBudgetForMyId should not be empty
      checkedAtLeastOnce shouldBe true
    }

    "share per-sender budget across queues and release it after draining" in {
      val sharedBudgetProvider =
        BudgetProvider.FixedSizeBudgetProvider(PositiveInt.tryCreate(2))
      val queue1 = new FairBoundedQueue[Int](
        maxQueueSize = 10,
        perNodeQuota = 10,
        budgetProvider = sharedBudgetProvider,
        itemSizeOf = _ => 1,
      )
      val queue2 = new FairBoundedQueue[Int](
        maxQueueSize = 10,
        perNodeQuota = 10,
        budgetProvider = sharedBudgetProvider,
        itemSizeOf = _ => 1,
      )

      // Both queues share a two-unit budget for each sender. Fill myId's budget in queue1, then
      //  verify that queue2 cannot exceed the same sender's limit.
      queue1.enqueue(myId, 1) shouldBe EnqueueResult.Success
      queue1.enqueue(myId, 2) shouldBe EnqueueResult.Success
      queue2.enqueue(myId, 3) shouldBe EnqueueResult.PerNodeQuotaExceeded(myId)

      // Budgets are per sender, so a different sender can still use queue2.
      val independentSender = BftNodeId("independent-node")
      queue2.enqueue(independentSender, 4) shouldBe EnqueueResult.Success

      // Draining queue1 releases myId's shared budget, allowing queue2 to enqueue for that sender.
      queue1.dequeueAll(_ => true) shouldBe Seq(1, 2)
      queue2.enqueue(myId, 5) shouldBe EnqueueResult.Success
      queue2.dumpWithNodeInfo shouldBe Seq(independentSender -> 4, myId -> 5)
    }
  }
}

object EpochStateTest {

  private implicit val mc: MetricsContext = MetricsContext.Empty
  private val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

  private val myId = BftNodeId("self")
  private val otherIds: Set[BftNodeId] = (1 to 3).map { index =>
    BftNodeId(s"node$index")
  }.toSet

  private def pp(implicit synchronizerProtocolVersion: ProtocolVersion) =
    PrePrepare
      .create(
        BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
        ViewNumber.First,
        OrderingBlock.empty,
        CanonicalCommitSet.empty,
        from = myId,
      )
      .fakeSign

  private def commit(implicit synchronizerProtocolVersion: ProtocolVersion) =
    Commit
      .create(
        BlockMetadata(EpochNumber.First, BlockNumber(6L)),
        ViewNumber.First,
        Hash.digest(
          HashPurpose.BftOrderingPbftBlock,
          ByteString.EMPTY,
          HashAlgorithm.Sha256,
        ),
        CantonTimestamp.Epoch,
        from = myId,
      )
      .fakeSign

  private def segmentModuleRefFactory(
      segmentState: SegmentState,
      @unused _epochMetricsAccumulator: EpochMetricsAccumulator,
  ): ModuleRef[ConsensusSegment.Message] =
    new ModuleRef[ConsensusSegment.Message] {
      override def asyncSend(
          msg: ConsensusSegment.Message
      )(implicit traceContext: TraceContext, metricsContext: MetricsContext): Unit =
        msg match {
          case pbftEvent: ConsensusSegment.ConsensusMessage.PbftEvent =>
            segmentState.processEvent(pbftEvent)
          case _ => ()
        }
    }
}
