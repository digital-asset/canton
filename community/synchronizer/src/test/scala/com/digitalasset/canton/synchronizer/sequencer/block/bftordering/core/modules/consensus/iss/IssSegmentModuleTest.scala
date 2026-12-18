// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.HasExecutionContext
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose, TestSignatures}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultConsensusFlushingMinBlocks
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.UnitTestContext.DelayCount
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.EpochState.Epoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.IssSegmentModule.ViewChangeTimeoutCalculator
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.SegmentState.RetransmissionResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap.bootstrapEpoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.EpochInProgress
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  BaseIgnoringUnitTestEnv,
  FailingCryptoProvider,
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  AvailabilityAck,
  BatchId,
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.{
  BlockMetadata,
  EpochInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  ConsensusCertificate,
  OrderedBlock,
  PrepareCertificate,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  MembershipForTesting,
  OrderingTopologyForTesting,
  SequencingParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.ConsensusMessage.SegmentCompletedEpoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.SegmentCancelledEpoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.Start
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.SegmentStatus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.BudgetProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.TestBootstrapTopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  fakeCellModule,
  fakeIgnoringModule,
  fakeRecordingModule,
}
import com.digitalasset.canton.time.{PositiveFiniteDuration, SimClock}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec
import org.slf4j.event.Level
import org.slf4j.event.Level.INFO

import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.{DurationInt, FiniteDuration}

class IssSegmentModuleTest
    extends AsyncWordSpec
    with BftSequencerBaseTest
    with HasExecutionContext {

  import IssSegmentModuleTest.*

  private val clock = new SimClock(loggerFactory = loggerFactory)

  // Common val for 1-node networks in tests below
  private val block0Metadata1Node = BlockMetadata.mk(EpochNumber.First, BlockNumber.First)
  private val block0PrePrepare1Node = PrePrepare
    .create(
      block0Metadata1Node,
      ViewNumber.First,
      OrderingBlock.empty,
      CanonicalCommitSet.empty,
      myId,
    )
    .fakeSign
  private val expectedBlock0Prepare1Node =
    prepareFromPrePrepare(block0PrePrepare1Node.message)(from = myId)
  private val expectedBlock0Commit1Node =
    commitFromPrePrepare(block0PrePrepare1Node.message)(from = myId)
  private val expectedOrderedBlock0For1Node = orderedBlockFromPrePrepare(
    block0PrePrepare1Node.message
  )

  // In many (but not all) tests below, we start the Consensus segment module with the
  // second epoch, rather than the first epoch. This is because the first epoch is special:
  // all genesis nodes with an assigned segment in the first epoch will use
  // their first slot in their segment to immediately order an empty block in order
  // to ensure that all real transactions (that get ordered soon thereafter) will be assigned
  // an up-to-date timestamp based on recent wall clock measurements.
  // Using the second epoch makes some testing simpler, as no special checks or
  // handling is necessary for the first block in each segment.
  private val SecondEpochNumber = EpochNumber(EpochNumber.First + 1)
  private val SecondEpochInfo = EpochInfo(
    SecondEpochNumber,
    BlockNumber(10L),
    testEpochLength,
    TestBootstrapTopologyActivationTime,
  )
  private val block9Commits1Node = Seq(
    Commit
      .create(
        // Note that different tests use different epoch lengths, so the below epoch might not be aligned.
        BlockMetadata.mk(EpochNumber.First, BlockNumber(9L)),
        ViewNumber.First,
        Hash.digest(HashPurpose.BftOrderingPbftBlock, ByteString.EMPTY, HashAlgorithm.Sha256),
        CantonTimestamp.MaxValue,
        myId,
      )
      .fakeSign
  )
  private val block10Metadata1Node = BlockMetadata.mk(SecondEpochNumber, BlockNumber(10L))
  private val block10PrePrepare1Node = PrePrepare
    .create(
      block10Metadata1Node,
      ViewNumber.First,
      OrderingBlock(oneRequestOrderingBlock1Ack.proofs),
      CanonicalCommitSet(block9Commits1Node.toSet),
      myId,
    )
    .fakeSign
  private val expectedBlock10Prepare1Node =
    prepareFromPrePrepare(block10PrePrepare1Node.message)(from = myId)
  private val expectedBlock10Commit1Node =
    commitFromPrePrepare(block10PrePrepare1Node.message)(from = myId)
  private val expectedOrderedBlock10For1Node = orderedBlockFromPrePrepare(
    block10PrePrepare1Node.message
  )

  private val SecondViewNumber = ViewNumber(ViewNumber.First + 1)
  private val bottomBlock0 =
    bottomBlock(
      BlockMetadata.mk(SecondEpochNumber, BlockNumber(10L)),
      SecondViewNumber,
      from = myId,
    )
  private val bottomBlock1 =
    bottomBlock(
      BlockMetadata.mk(SecondEpochNumber, 11L),
      SecondViewNumber,
      from = myId,
    )
  private val bottomBlock2 =
    bottomBlock(
      BlockMetadata.mk(SecondEpochNumber, 12L),
      SecondViewNumber,
      from = myId,
    )
  private val prepareBottomBlock0 = prepareFromPrePrepare(bottomBlock0.message)(from = myId)
  private val commitBottomBlock0 = commitFromPrePrepare(bottomBlock0.message)(from = myId)
  private val viewChange1Node1BlockNoProgress = ViewChange
    .create(
      block10Metadata1Node,
      SecondViewNumber,
      consensusCerts = Seq.empty,
      from = myId,
    )
    .fakeSign
  private val newView1Node1BlockNoProgress = NewView.create(
    block10Metadata1Node,
    SecondViewNumber,
    viewChanges = Seq(viewChange1Node1BlockNoProgress),
    prePrepares = Seq(bottomBlock0),
    from = myId,
  )

  // Common val for 4-node networks in tests below
  private val blockOrder4Nodes: Seq[BftNodeId] =
    Iterator.continually(allIds).flatten.take(testEpochLength.toInt).toSeq
  private val genesisEpochBlockMetadata4Nodes = blockOrder4Nodes.zipWithIndex.map {
    case (_, blockNum) =>
      BlockMetadata.mk(EpochNumber.First, blockNum.toLong)
  }
  private val secondEpochBlockMetadata4Nodes = blockOrder4Nodes.zipWithIndex.map {
    case (_, blockNum) =>
      BlockMetadata.mk(SecondEpochNumber, testEpochLength + blockNum.toLong)
  }

  "IssSegmentModule" when {

    "receiving an epoch completion message" should {
      "close and notify the parent" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val parentCell =
          new AtomicReference[Option[Consensus.Message[ProgrammableUnitTestEnv]]](None)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](parentModuleRef =
          fakeCellModule(parentCell)
        )()

        // Upon receiving an EpochCompletion message, the module should simply close
        consensus.receive(CompletedEpoch(EpochNumber.First))

        val becomeModules = context.extractBecomes()
        becomeModules should have size 1
        becomeModules.head.receive(ConsensusSegment.StartModuleClosingBehaviour)

        context.runCloseAction()

        parentCell.get() shouldBe Some(SegmentCompletedEpoch(BlockNumber.First, EpochNumber.First))
        consensus.allFuturesHaveFinished shouldBe true
      }
    }

    "receiving an epoch cancellation message" should {
      "close and notify the parent" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val parentCell =
          new AtomicReference[Option[Consensus.Message[ProgrammableUnitTestEnv]]](None)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](parentModuleRef =
          fakeCellModule(parentCell)
        )()

        // Upon receiving an EpochCompletion message, the module should simply close
        consensus.receive(CancelEpoch(EpochNumber.First))

        val becomeModules = context.extractBecomes()
        becomeModules should have size 1
        becomeModules.head.receive(ConsensusSegment.StartModuleClosingBehaviour)

        context.runCloseAction()

        parentCell.get() shouldBe Some(SegmentCancelledEpoch)
        consensus.allFuturesHaveFinished shouldBe true
      }
    }

    "should not close until all futures are completed" in {
      implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
        new ProgrammableUnitTestContext
      val parentCell =
        new AtomicReference[Option[Consensus.Message[ProgrammableUnitTestEnv]]](None)
      val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](parentModuleRef =
        fakeCellModule(parentCell)
      )()

      val futureId1 = consensus.generateFutureId()
      val futureId2 = consensus.generateFutureId()

      // Upon receiving an EpochCompletion message, the module want to close, but we have two (fake) futures running
      consensus.receive(CancelEpoch(EpochNumber.First))

      val becomeModules = context.extractBecomes()
      becomeModules should have size 1
      val closingModule = becomeModules.head

      context.isStopped shouldBe false
      consensus.allFuturesHaveFinished shouldBe false

      closingModule.receive(ConsensusSegment.StartModuleClosingBehaviour)

      context.isStopped shouldBe false
      consensus.allFuturesHaveFinished shouldBe false

      val fakeEvent = mock[Option[PbftEvent]]

      closingModule.receive(MessageFromPipeToSelf(fakeEvent, futureId1))
      context.isStopped shouldBe false
      consensus.allFuturesHaveFinished shouldBe false

      closingModule.receive(MessageFromPipeToSelf(fakeEvent, futureId2))
      context.isStopped shouldBe true
      consensus.allFuturesHaveFinished shouldBe true

      context.runCloseAction()

      parentCell.get() shouldBe Some(SegmentCancelledEpoch)
    }

    "started via explicit signal" should {

      "sequence the first local segment's block in a 1-node network" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityCell =
          new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val parentCell =
          new AtomicReference[Option[Consensus.Message[ProgrammableUnitTestEnv]]](None)
        val cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeCellModule(availabilityCell),
          parentModuleRef = fakeCellModule(parentCell),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          cryptoProvider = cryptoProvider,
        )()

        // Upon receiving a Start signal, Consensus should start ordering an empty block in the local segment.
        //  For a 1-node network, the block immediately reaches the `committed` state, and Consensus produces
        //  a PrePrepare and Commit for the P2PNetworkOut module
        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesUntilNoMorePiped(consensus)
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(block0Metadata1Node, ViewNumber.First)
        )

        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(block0Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesUntilNoMorePiped(consensus)
        p2pBuffer shouldBe ArrayBuffer[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              block0PrePrepare1Node
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              expectedBlock0Prepare1Node
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              expectedBlock0Commit1Node
            ),
            Set.empty,
          ),
        )

        // Upon receiving storage confirmation from the consensus store, Consensus should forward
        //  the orderedBlock to the Output module, and request a new proposal from Availability, since
        //  there are still more slots to assign in the local Segment for this epoch
        val orderedBlockStored = ConsensusSegment.Internal.OrderedBlockStored(
          CommitCertificate(block0PrePrepare1Node, Seq(expectedBlock0Commit1Node))
        )
        consensus.receive(orderedBlockStored)
        parentCell.get() shouldBe defined
        parentCell.get().foreach { msg =>
          msg shouldBe Consensus.ConsensusMessage.BlockOrdered(
            expectedOrderedBlock0For1Node,
            CommitCertificate(block0PrePrepare1Node, Seq(expectedBlock0Commit1Node)),
            hasCompletedLedSegment = false,
          )
        }
        inside(availabilityCell.get()) {
          case Some(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(1L)
            e shouldBe EpochNumber.First
            m.orderingTopology.nodes shouldBe Set(myId)
            ackO shouldBe empty
        }
        consensus.allFuturesHaveFinished shouldBe true
      }

      "sequence a local segment's block from the second epoch in a 1-node network" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityCell =
          new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val parentCell =
          new AtomicReference[Option[Consensus.Message[ProgrammableUnitTestEnv]]](None)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeCellModule(availabilityCell),
          parentModuleRef = fakeCellModule(parentCell),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          latestCompletedEpochLastCommits = block9Commits1Node,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        // Upon receiving a Start signal (in a non-first epoch), Consensus should ask for a Proposal from Availability
        consensus.receive(ConsensusSegment.Start)
        inside(availabilityCell.get()) {
          case Some(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(10L)
            e shouldBe SecondEpochNumber
            m.orderingTopology.nodes shouldBe Set(myId)
            ackO shouldBe empty
        }
        availabilityCell.set(None)
        context.delayedMessages should contain theSameElementsInOrderAs Seq(
          PbftNormalTimeout(
            block10Metadata1Node,
            ViewNumber.First,
          ),
          ConsensusSegment.Internal.BlockInactivityTimeout,
        )

        // Upon receiving a proposal, Consensus should start ordering a block in the local segment.
        //   Consensus produces a PrePrepare and Commit for the P2PNetworkOut module
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(10L), oneRequestOrderingBlock1Ack)
          )
        )

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) {
          case MessageFromPipeToSelf(
                Some(PbftSignedNetworkMessage(SignedMessage(_: PrePrepare, _))),
                _,
              ) =>
          case msg =>
            fail(s"Was expecting signed PrePrepare but got $msg")
        }

        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(block10Metadata1Node, ViewNumber.First)
        )

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) {
          case MessageFromPipeToSelf(
                Some(PbftSignedNetworkMessage(SignedMessage(_: Prepare, _))),
                _,
              ) =>
          case msg =>
            fail(s"Was expecting signed Prepare but got $msg")
        }

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) {
          case MessageFromPipeToSelf(
                Some(PbftSignedNetworkMessage(SignedMessage(_: Commit, _))),
                _,
              ) =>
          case msg =>
            fail(s"Was expecting signed Commit but got $msg")
        }

        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(block10Metadata1Node, ViewNumber.First)
        )
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              block10PrePrepare1Node
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              expectedBlock10Prepare1Node
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              expectedBlock10Commit1Node
            ),
            Set.empty,
          ),
        )

        // Upon receiving storage confirmation from the consensus store, Consensus should forward
        // the orderedBlock to the Output module, and request a new proposal from Availability, since
        // there are still more slots to assign in the local Segment for this epoch
        val orderedBlockStored = MessageFromPipeToSelf(
          Some(
            ConsensusSegment.Internal.OrderedBlockStored(
              CommitCertificate(block10PrePrepare1Node, Seq(expectedBlock10Commit1Node))
            )
          ),
          FutureId(3),
        )
        consensus.receive(orderedBlockStored)
        parentCell.get() shouldBe defined
        parentCell.get().foreach { msg =>
          msg shouldBe Consensus.ConsensusMessage.BlockOrdered(
            expectedOrderedBlock10For1Node,
            CommitCertificate(block10PrePrepare1Node, Seq(expectedBlock10Commit1Node)),
            hasCompletedLedSegment = false,
          )
        }
        inside(availabilityCell.get()) {
          case Some(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(11L)
            e shouldBe SecondEpochNumber
            m.orderingTopology.nodes shouldBe Set(myId)
            ackO shouldBe Seq(aBatchId)
        }
        context.delayedMessages should matchPattern {
          case Seq(
                _: PbftNormalTimeout,
                _: ConsensusSegment.Internal.BlockInactivityTimeout.type,
                _: PbftNormalTimeout,
                _: ConsensusSegment.Internal.BlockInactivityTimeout.type,
              ) =>
        }
        consensus.allFuturesHaveFinished shouldBe true
      }

      // Same test scenario as 1-node network above, but with a 4-node network and mocked node votes
      "sequence a local segment's block in a 4-node network" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          otherNodes = otherIds.toSet,
        )(epochInfo = SecondEpochInfo)

        // Consensus.Start message from Network module(s) should trigger request for proposal
        consensus.receive(ConsensusSegment.Start)
        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(13L)
            e shouldBe SecondEpochNumber
            m.orderingTopology shouldBe fullTopology
            ackO shouldBe empty
        }
        availabilityBuffer.clear()
        context.delayedMessages should matchPattern {
          case Seq(
                _: PbftNormalTimeout,
                _: ConsensusSegment.Internal.BlockInactivityTimeout.type,
              ) =>
        }

        // Proposal from Availability should trigger PrePrepare and Prepare sent for first block in local segment
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(13L), oneRequestOrderingBlock3Ack)
          )
        )

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: PrePrepare, _))),
                  _,
                ) =>
          }
        }
        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId))
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(blockMetadata, ViewNumber.First)
        )
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Prepare, _))),
                  _,
                ) =>
          }
        }
        val expectedPrePrepare = PrePrepare.create(
          blockMetadata,
          ViewNumber.First,
          OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
          CanonicalCommitSet.empty,
          myId,
        )
        def basePrepare(from: BftNodeId) = prepareFromPrePrepare(expectedPrePrepare)(from = from)
        def baseCommit(from: BftNodeId) = commitFromPrePrepare(expectedPrePrepare)(from = from)
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(expectedPrePrepare.fakeSign),
            otherIds.toSet,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              basePrepare(from = myId)
            ),
            otherIds.toSet,
          ),
        )
        p2pBuffer.clear()

        // Prepares from follower nodes should trigger sending Commit for the first block
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(1))))
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Commit, _))),
                  _,
                ) =>
          }
        }
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              baseCommit(from = myId)
            ),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()

        // Commits from follower nodes and confirmation of block stored should complete the block,
        //   forward the block to Output, and request a new proposal from Availability
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(blockMetadata, ViewNumber.First)
        )
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(1))))
        val commitCertificate = CommitCertificate(
          expectedPrePrepare.fakeSign,
          Seq(baseCommit(BftNodeId("toBeReplaced"))),
        )
        val orderedBlockStored = MessageFromPipeToSelf(
          Some(
            ConsensusSegment.Internal.OrderedBlockStored(
              commitCertificate
            )
          ),
          FutureId(3),
        )
        consensus.receive(orderedBlockStored)
        val expectedOrderedBlock = orderedBlockFromPrePrepare(expectedPrePrepare)
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          expectedOrderedBlock,
          commitCertificate,
          hasCompletedLedSegment = false,
        )

        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(17L)
            e shouldBe SecondEpochNumber
            m.orderingTopology shouldBe fullTopology
            ackO shouldBe Seq(aBatchId)
        }
        context.delayedMessages should matchPattern {
          case Seq(
                _: PbftNormalTimeout,
                _: ConsensusSegment.Internal.BlockInactivityTimeout.type,
                _: PbftNormalTimeout,
                _: ConsensusSegment.Internal.BlockInactivityTimeout.type,
              ) =>
        }
        consensus.allFuturesHaveFinished shouldBe true
      }

      "sequence another node's segment block in a 4-node network" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)
        val remoteNode = otherIds(0)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          otherNodes = otherIds.toSet,
          leader = remoteNode,
        )(epochInfo = SecondEpochInfo)

        // Consensus.Start message from Network module(s) triggers request for proposal, but this
        // test focuses on another node's segment, so we simply clear the buffer and ignore
        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()
        context.delayedMessages should matchPattern { case Seq(_: PbftNormalTimeout) => }

        // Mock a PrePrepare coming from another node; upon receipt, should trigger Prepare multicast
        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(remoteNode))
        val remotePrePrepare = PrePrepare
          .create(
            blockMetadata,
            ViewNumber.First,
            OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
            CanonicalCommitSet.empty,
            remoteNode,
          )
          .fakeSign
        def basePrepare(from: BftNodeId) =
          prepareFromPrePrepare(remotePrePrepare.message)(from = from)
        def baseCommit(from: BftNodeId = remoteNode) =
          commitFromPrePrepare(remotePrePrepare.message)(from = from)
        consensus.receive(PbftSignedNetworkMessage(remotePrePrepare))
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Prepare, _))),
                  _,
                ) =>
          }
        }
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              basePrepare(from = myId)
            ),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()

        parentBuffer should contain only Consensus.ConsensusMessage.EarlyFetchPrePrepare(
          remotePrePrepare.message
        )
        parentBuffer.clear()

        // Upon receiving enough other Prepares, module should multicast a Commit
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(blockMetadata, ViewNumber.First)
        )
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = remoteNode)))
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(1))))
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Commit, _))),
                  _,
                ) =>
          }
        }
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              baseCommit(from = myId)
            ),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()

        // Upon receiving enough other Commits, and upon confirming block storage, block should be
        // complete and forward to Output
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(blockMetadata, ViewNumber.First)
        )
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(1))))
        val commits = Seq(
          baseCommit(),
          baseCommit(from = otherIds(0)),
          baseCommit(from = otherIds(1)),
        )
        val commitCertificate = CommitCertificate(remotePrePrepare, commits)
        consensus.receive(
          MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal.OrderedBlockStored(
                commitCertificate
              )
            ),
            FutureId(2),
          )
        )
        val expectedOrderedBlock = orderedBlockFromPrePrepare(remotePrePrepare.message)
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          expectedOrderedBlock,
          commitCertificate,
          hasCompletedLedSegment = false,
        )

        // And in this test, NO additional proposal should be requested, as only a remote segment made progress
        availabilityBuffer shouldBe empty
        context.delayedMessages should matchPattern {
          case Seq(_: PbftNormalTimeout, _: PbftNormalTimeout) =>
        }
        consensus.allFuturesHaveFinished shouldBe true
      }

      "request a missing pre-prepare after a weak quorum of prepares arrives first" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)
        val remoteNode = otherIds(0)
        val nodeCount = 1 + otherIds.size

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          otherNodes = otherIds.toSet,
          leader = remoteNode,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()
        context.delayedMessages should matchPattern { case Seq(_: PbftNormalTimeout) => }

        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(remoteNode))
        val remotePrePrepare = PrePrepare
          .create(
            blockMetadata,
            ViewNumber.First,
            OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
            CanonicalCommitSet.empty,
            remoteNode,
          )
          .fakeSign
        def basePrepare(from: BftNodeId) =
          prepareFromPrePrepare(remotePrePrepare.message)(from = from)

        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = remoteNode)))
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(1))))
        context.runPipedMessagesUntilNoMorePiped(consensus)

        val epoch = Epoch(
          SecondEpochInfo,
          MembershipForTesting(myId, otherIds.toSet),
          MembershipForTesting(myId, otherIds.toSet),
        )
        val epochStatuses = NonEmpty.mk(
          Seq,
          ConsensusStatus.SegmentStatus.InProgress(
            ViewNumber.First,
            Seq[ConsensusStatus.BlockStatus](
              ConsensusStatus.BlockStatus.InProgress(
                prePrepared = false,
                preparesPresent = Seq.fill(nodeCount)(true),
                commitsPresent = Seq.fill(nodeCount)(true),
              ),
              ConsensusStatus.BlockStatus.Complete,
              ConsensusStatus.BlockStatus.Complete,
            ),
          ),
          ConsensusStatus.SegmentStatus.Complete,
          ConsensusStatus.SegmentStatus.Complete,
          ConsensusStatus.SegmentStatus.Complete,
        )
        val expectedEpochStatus = ConsensusStatus.EpochStatus
          .create(myId, epoch.info.number, epochStatuses)(synchronizerProtocolVersion)
          .fakeSign

        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
              Consensus.RetransmissionsMessage.RetransmissionRequest(expectedEpochStatus)
            ),
            Set(remoteNode, otherIds(1)),
          )
        )
        availabilityBuffer shouldBe empty
        parentBuffer shouldBe empty
        consensus.allFuturesHaveFinished shouldBe true
      }

      "start and complete a view change in a 1-node network" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)
        val epochLength = EpochLength(3L)
        val consensus =
          createIssSegmentModule[ProgrammableUnitTestEnv](
            availabilityModuleRef = availabilityRef,
            parentModuleRef = parentRef,
            p2pNetworkOutModuleRef = p2pNetworkRef,
            latestCompletedEpochLastCommits = block9Commits1Node,
            epochLength = epochLength,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )(epochInfo = SecondEpochInfo.copy(length = epochLength))

        // Initially, there are no delayedEvents
        context.delayedMessages shouldBe empty

        // Upon receiving a Start signal, Consensus should ask for a Proposal from Availability
        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()
        // delayCount should be 1, we're waiting for the first block to be ordered
        context.delayedMessages.collect { case t: PbftNormalTimeout => t }.size shouldBe 1

        // Complete the first block, but leave the 2nd and 3rd block incomplete (not started)
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(10L), oneRequestOrderingBlock1Ack)
          )
        )
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: PrePrepare, _))),
                  _,
                ) =>
          }
        }
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(block10Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Prepare, _))),
                  _,
                ) =>
          }
        }
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Commit, _))),
                  _,
                ) =>
          }
        }
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(block10Metadata1Node, ViewNumber.First)
        )

        val commitCertificate =
          CommitCertificate(block10PrePrepare1Node, Seq(expectedBlock10Commit1Node))
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { msg =>
          msg shouldBe MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal.OrderedBlockStored(
                commitCertificate
              )
            ),
            FutureId(3),
          )
        }
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          expectedOrderedBlock10For1Node,
          commitCertificate,
          hasCompletedLedSegment = false,
        )

        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(11L)
            e shouldBe SecondEpochNumber
            m.orderingTopology.nodes shouldBe Set(myId)
            ackO shouldBe Seq(aBatchId)
        }
        p2pBuffer.clear()
        availabilityBuffer.clear()
        parentBuffer.clear()
        // delayCount should be 2; we're waiting for the second block to be ordered
        context.delayedMessages.collect { case t: PbftNormalTimeout => t }.size shouldBe 2

        // With Consensus waiting for a proposal for block 2, simulate a view change timeout
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PbftNormalTimeout(block10Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        val nextView = SecondViewNumber
        val expectedViewChange = ViewChange
          .create(
            block10Metadata1Node,
            viewNumber = nextView,
            consensusCerts = Seq(
              CommitCertificate(
                block10PrePrepare1Node,
                Seq(commitFromPrePrepare(block10PrePrepare1Node.message)(from = myId)),
              )
            ),
            from = myId,
          )
          .fakeSign
        val expectedNewView = NewView
          .create(
            block10Metadata1Node,
            viewNumber = nextView,
            viewChanges = Seq(expectedViewChange),
            prePrepares = Seq(block10PrePrepare1Node, bottomBlock1, bottomBlock2),
            from = myId,
          )
          .fakeSign
        // View Change should complete immediately in a 1-node network, resulting in:
        //    ViewChange, NewView, and Commit for each of the incomplete 2 blocks in the segment
        //      - block1 and block2: bottom blocks
        p2pBuffer shouldBe ArrayBuffer(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(expectedViewChange),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(expectedNewView),
            Set.empty,
          ),
        )
        p2pBuffer.clear()

        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .NewViewStored(BlockMetadata.mk(EpochNumber.First, BlockNumber.First), nextView)
        )
        p2pBuffer shouldBe ArrayBuffer(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              prepareFromPrePrepare(bottomBlock1.message)(from = myId)
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              prepareFromPrePrepare(bottomBlock2.message)(from = myId)
            ),
            Set.empty,
          ),
        )
        p2pBuffer.clear()
        // delayCount should be 4:
        //   - delayCount=3 for nested view change timer
        //   - delayCount=4 when view change completed; expecting consensus to resume on incomplete blocks
        context.delayedMessages.collect { case t: PbftTimeout => t }.size shouldBe 4

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          x should matchPattern {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(_: Commit, _))),
                  _,
                ) =>
          }
        }

        p2pBuffer shouldBe ArrayBuffer(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              commitFromPrePrepare(bottomBlock1.message)(from = myId)
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              commitFromPrePrepare(bottomBlock2.message)(from = myId)
            ),
            Set.empty,
          ),
        )
        p2pBuffer.clear()

        // Following the view change, need to confirm storage of last 2 blocks, which will then forward to Output
        // To keep things interesting, we confirm them out of order, as this can happen with DB in practice
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PrePrepareStored(bottomBlock2.message.blockMetadata, nextView)
        )
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PreparesStored(bottomBlock2.message.blockMetadata, nextView)
        )
        val commitCertificateBottom2 = CommitCertificate(
          bottomBlock2,
          Seq(commitFromPrePrepare(bottomBlock2.message)(from = myId)),
        )
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { msg =>
          msg shouldBe MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal.OrderedBlockStored(
                commitCertificateBottom2
              )
            ),
            FutureId(11),
          )
        }
        // after each non-final segment block confirmation, expect delayCount to advance; here, it should be 5
        context.delayedMessages.collect { case t: PbftTimeout => t }.size shouldBe 5

        val commitCertificateBottom1 = CommitCertificate(
          bottomBlock1,
          Seq(commitFromPrePrepare(bottomBlock1.message)(from = myId)),
        )
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PreparesStored(bottomBlock1.message.blockMetadata, nextView)
        )
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { msg =>
          msg shouldBe MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal.OrderedBlockStored(
                commitCertificateBottom1
              )
            ),
            FutureId(12),
          )
        }
        // since this was the last block in the epoch; no additional delayedEvent occurs
        context.delayedMessages.collect { case t: PbftTimeout => t }.size shouldBe 5

        parentBuffer shouldBe ArrayBuffer(
          Consensus.ConsensusMessage.BlockOrdered(
            orderedBlockFromPrePrepare(bottomBlock2.message),
            commitCertificateBottom2,
            hasCompletedLedSegment = false, // segment not complete at this point
          ),
          Consensus.ConsensusMessage.BlockOrdered(
            orderedBlockFromPrePrepare(bottomBlock1.message),
            commitCertificateBottom1,
            hasCompletedLedSegment = true, // segment is now complete
          ),
        )

        // Despite completing blocks, no initiatePull is sent to Availability because the view change
        // occurred before the blocks were completed, and `canReceiveProposals` will return false when
        // completing blocks with segment.view > 0
        availabilityBuffer shouldBe empty
        consensus.allFuturesHaveFinished shouldBe true
      }

      "schedule the nested view change timeout during a view change attempt" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        // Consensus.Start message from Network module(s) triggers an empty block ordering
        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()
        context.lastDelayedMessage shouldBe defined

        // Start first view change (from view0 to view1) for local segment
        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId))
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PbftNormalTimeout(blockMetadata, ViewNumber.First)
        )

        context.runPipedMessagesAndReceiveOnModule(consensus)
        val nextView = SecondViewNumber

        def expectedViewChange(from: BftNodeId = myId) = ViewChange
          .create(
            blockMetadata,
            viewNumber = nextView,
            consensusCerts = Seq.empty,
            from = from,
          )
          .fakeSign

        // Save the number of delayedEvents (delayCount) so far for comparison with nested view change
        val delayCountAtStartOfViewChange = delayCount(context)

        // After the local timeout, we expect a multicasted ViewChange msg from local node
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(expectedViewChange()),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()
        // Before reaching 2f+1 total view change messages, no additional delayedEvents yet
        delayCount(context) shouldBe delayCountAtStartOfViewChange
        context.delayedMessages.collect { case t: PbftNormalTimeout => t }.size shouldBe 1

        // Next, simulate receiving additional view change message to reach 2f+1 total
        // This view change message is still one short of the strong quorum
        consensus.receive(PbftSignedNetworkMessage(expectedViewChange(from = otherIds(0))))
        p2pBuffer shouldBe empty
        delayCount(context) shouldBe delayCountAtStartOfViewChange

        // This view change message reaches strong quorum; now we expect nested timer to be set
        consensus.receive(PbftSignedNetworkMessage(expectedViewChange(from = otherIds(1))))
        p2pBuffer shouldBe empty
        delayCount(context) should be > delayCountAtStartOfViewChange
        context.lastDelayedMessage should matchPattern {
          case Some((_, _: PbftNestedViewChangeTimeout)) =>
        }
        consensus.allFuturesHaveFinished shouldBe true
      }

      "ignore proposals that arrive after view change" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val epochLength = EpochLength(1L)

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
          parentModuleRef = fakeRecordingModule(parentBuffer),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          epochLength = epochLength,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo.copy(length = epochLength))

        // Upon receiving a Start signal, Consensus should ask for a Proposal from Availability.
        // Availability will "respond" to this request with a proposal, but only AFTER the view
        // change starts (below) and BEFORE the next epoch starts
        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(10L)
            e shouldBe SecondEpochNumber
            m.orderingTopology.nodes shouldBe Set(myId)
            ackO shouldBe empty
        }
        availabilityBuffer.clear()

        // Simulate a view change timeout (the sole block0 has not started yet)
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PbftNormalTimeout(block10Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesUntilNoMorePiped(consensus)

        // View Change should complete immediately in a 1-node network, resulting in:
        //    ViewChange, NewView, and Commit for bottom block0:
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              viewChange1Node1BlockNoProgress
            ),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              newView1Node1BlockNoProgress.fakeSign
            ),
            Set.empty,
          ),
        )
        p2pBuffer.clear()

        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .NewViewStored(BlockMetadata.mk(EpochNumber.First, BlockNumber.First), SecondViewNumber)
        )
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(prepareBottomBlock0),
            Set.empty,
          )
        )
        p2pBuffer.clear()

        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer should contain only P2PNetworkOut.Multicast(
          P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(commitBottomBlock0),
          Set.empty,
        )
        p2pBuffer.clear()

        // Bottom block0 is stored and forwarded to the Output module
        val orderedBlock0 = orderedBlockFromPrePrepare(bottomBlock0.message)
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .PreparesStored(commitBottomBlock0.message.blockMetadata, SecondViewNumber)
        )
        consensus.receive(
          MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal
                .OrderedBlockStored(
                  CommitCertificate(bottomBlock0, Seq(commitBottomBlock0))
                )
            ),
            FutureId(5),
          )
        )
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          orderedBlock0,
          CommitCertificate(bottomBlock0, Seq(commitBottomBlock0)),
          hasCompletedLedSegment = true,
        )

        parentBuffer.clear()

        // No initiatePull should be sent to Availability (no more slots to assign AND view > 0)
        availabilityBuffer shouldBe empty

        // Availability sends proposal to Consensus before epoch is complete, which should
        // be completely ignored
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(10L), oneRequestOrderingBlock1Ack)
          )
        )
        p2pBuffer shouldBe empty
        consensus.allFuturesHaveFinished shouldBe true
      }

      "ignore proposals from old epochs and use ones from new epoch" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val epochLength = EpochLength(1L)

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus =
          createIssSegmentModule[ProgrammableUnitTestEnv](
            availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
            parentModuleRef = fakeRecordingModule(parentBuffer),
            p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
            latestCompletedEpochLastCommits = block9Commits1Node,
            epochLength = epochLength,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )(epochInfo = SecondEpochInfo.copy(length = epochLength))

        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()

        // Let's assume that in the previous epoch we initiated a pull, entered a view change and finished the view change
        // and the epoch before receiving the proposal.
        // There are now up to 2 outstanding initiatePulls. One from before the view change (in epoch0), and one
        // from the new epoch1 starting. Here, we mock Availability answering both back-to-back with proposals.
        // The one from the old block should be ignored
        val epoch1PrePrepare = block10PrePrepare1Node
        val epoch1Prepare = prepareFromPrePrepare(epoch1PrePrepare.message)(from = myId)
        val epoch1Commit = commitFromPrePrepare(epoch1PrePrepare.message)(from = myId)
        val epoch1OrderedBlock = orderedBlockFromPrePrepare(epoch1PrePrepare.message)

        // this one is just ignored for being from an old block
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber.First, oneRequestOrderingBlock1Ack)
          )
        )
        p2pBuffer should be(empty)

        // this one with the right block number will be used
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(10L), oneRequestOrderingBlock1Ack)
          )
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(block10Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PreparesStored(block10Metadata1Node, ViewNumber.First)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(epoch1PrePrepare),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(epoch1Prepare),
            Set.empty,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(epoch1Commit),
            Set.empty,
          ),
        )
        p2pBuffer.clear()

        // Finish block1 and epoch1
        consensus.receive(
          MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal
                .OrderedBlockStored(
                  CommitCertificate(epoch1PrePrepare, Seq(epoch1Commit))
                )
            ),
            FutureId(3),
          )
        )
        parentBuffer should contain theSameElementsInOrderAs Seq(
          Consensus.ConsensusMessage.BlockOrdered(
            epoch1OrderedBlock,
            CommitCertificate(epoch1PrePrepare, Seq(epoch1Commit)),
            hasCompletedLedSegment = true,
          )
        )
        parentBuffer.clear()
        availabilityBuffer should contain only Availability.Consensus.Ordered(Seq(aBatchId))
        consensus.allFuturesHaveFinished shouldBe true
      }

      "persist outgoing PbftNetworkMessages before attempting to send them" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val remoteNode = otherIds(0)
        val otherNodes = otherIds.toSet
        val membership = MembershipForTesting(myId, otherNodes)
        val store = new InMemoryUnitTestEpochStore[ProgrammableUnitTestEnv]()

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
          parentModuleRef = fakeRecordingModule(parentBuffer),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          otherNodes = otherNodes,
          leader = remoteNode,
          storeMessages = true,
          epochStore = store,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        // Start segment submodule and verify viewChangeTimeout is set
        consensus.receive(ConsensusSegment.Start)
        availabilityBuffer.clear()

        // Create PrePrepare, Prepare, and Commit messages for later
        val remotePrePrepare = PrePrepare
          .create(
            secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(remoteNode)),
            ViewNumber.First,
            OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
            CanonicalCommitSet.empty,
            remoteNode,
          )
          .fakeSign
        def basePrepare(from: BftNodeId) =
          prepareFromPrePrepare(remotePrePrepare.message)(from = from)
        def baseCommit(from: BftNodeId) =
          commitFromPrePrepare(remotePrePrepare.message)(from = from)
        val epochInfo = EpochInfo.forTesting(
          remotePrePrepare.message.blockMetadata.epochNumber,
          remotePrePrepare.message.blockMetadata.blockNumber,
          testEpochLength,
        )
        val epochStateEpoch = Epoch(epochInfo, membership, membership)

        // Mock a PrePrepare received from another node; should call pipeToSelf to store PrePrepare
        consensus.receive(PbftSignedNetworkMessage(remotePrePrepare))
        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer shouldBe empty
        context.blockingAwait(store.loadEpochProgress(epochStateEpoch)) shouldBe EpochInProgress(
          Seq.empty,
          Seq.empty,
        )
        parentBuffer should contain only Consensus.ConsensusMessage.EarlyFetchPrePrepare(
          remotePrePrepare.message
        )
        parentBuffer.clear()

        // Run the pipeToSelf, should then store the PrePrepare and send the Prepare
        val prePrepareStored =
          MessageFromPipeToSelf(
            Some(PrePrepareStored(remotePrePrepare.message.blockMetadata, ViewNumber.First)),
            FutureId(1),
          )
        context.runPipedMessages() should contain only prePrepareStored
        context.blockingAwait(store.loadEpochProgress(epochStateEpoch)) shouldBe EpochInProgress(
          Seq.empty,
          pbftMessagesForIncompleteBlocks = Seq[SignedMessage[PbftNetworkMessage]](
            remotePrePrepare
          ),
        )
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              basePrepare(from = myId)
            ),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()
        consensus.receive(prePrepareStored)

        // Upon receiving enough other Prepares, should call pipeToSelf to store Seq(Prepare)
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = remoteNode)))
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(1))))
        context.runPipedMessagesAndReceiveOnModule(consensus)

        // The commit is sent only after the actor processes the prepare write completion.
        val storedEvents = context.runPipedMessages()
        storedEvents shouldBe Seq(
          MessageFromPipeToSelf(
            Some(ConsensusSegment.Internal.PreparesStoredSendCommit(baseCommit(from = myId))),
            FutureId(3),
          )
        )
        p2pBuffer shouldBe empty
        storedEvents.foreach(consensus.receive)
        val progress =
          context.blockingAwait(store.loadEpochProgress(epochStateEpoch))
        progress shouldBe EpochInProgress(
          Seq.empty,
          pbftMessagesForIncompleteBlocks = Seq[SignedMessage[PbftNetworkMessage]](
            remotePrePrepare,
            basePrepare(from = remoteNode),
            basePrepare(from = otherIds(1)),
            basePrepare(from = myId),
          ),
        )
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              baseCommit(from = myId)
            ),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()

        // Upon receiving enough other Commits, should call pipeToSelf to addOrderedBlock
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = remoteNode)))
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(1))))

        // Run the pipeToSelf, should then add to completed blocks and prune inProgress
        val events = context.runPipedMessages()
        val commits = Seq(
          baseCommit(from = remoteNode),
          baseCommit(from = otherIds(1)),
          baseCommit(from = myId),
        )
        context.blockingAwait(store.loadEpochProgress(epochStateEpoch)) should matchPattern {
          case EpochInProgress(completedBlocks, _)
              if completedBlocks == Seq[EpochStore.Block](
                EpochStore.Block(
                  epochNumber = epochInfo.number,
                  blockNumber = epochInfo.startBlockNumber,
                  CommitCertificate(prePrepare = remotePrePrepare, commits = commits),
                )
              ) =>
        }
        // Execute the self-addressed internal OrderedBlockStored event
        val expectedOrderedBlock = orderedBlockFromPrePrepare(remotePrePrepare.message)
        events should have size 1
        events shouldBe Seq(
          MessageFromPipeToSelf(
            Some(
              ConsensusSegment.Internal
                .OrderedBlockStored(
                  CommitCertificate(remotePrePrepare, commits)
                )
            ),
            FutureId(4),
          )
        )
        events.foreach(consensus.receive)
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          expectedOrderedBlock,
          CommitCertificate(remotePrePrepare, commits),
          hasCompletedLedSegment = false,
        )
        consensus.allFuturesHaveFinished shouldBe true
      }

      // Baseline scenario
      val processWriteCompletionBeforeViewChange =
        "the actor processes the prepare write completion before view change"
      // Race scenarios
      val startViewChangeBeforeWriteCompletes =
        "view change starts before the prepare write completes"
      val processWriteCompletionDuringViewChange =
        "the actor processes the prepare write completion during view change"
      val processWriteCompletionAfterNewView =
        "the actor processes the prepare write completion after new view installation"
      Seq(
        processWriteCompletionBeforeViewChange,
        startViewChangeBeforeWriteCompletes,
        processWriteCompletionDuringViewChange,
        processWriteCompletionAfterNewView,
      ).foreach { scenario =>
        s"handle an outgoing commit when $scenario" in {
          implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
            new ProgrammableUnitTestContext(resolveAwaits = true)
          implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()
          implicit val metricsContext: MetricsContext = MetricsContext.Empty
          val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
          val parentBuffer =
            new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
          val remoteNode = otherIds(0)
          val membership = MembershipForTesting(myId, otherIds.toSet)
          val epoch = Epoch(SecondEpochInfo, membership, membership)
          val segmentIndex = epoch.segments.indexWhere(_.originalLeader == remoteNode)
          val segment = epoch.segments(segmentIndex)
          val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering
          val store = new InMemoryUnitTestEpochStore[ProgrammableUnitTestEnv]()
          val state = new SegmentState(
            segment,
            segmentIndex,
            epoch,
            clock,
            completedBlocks = Seq.empty,
            fail(_),
            metrics,
            loggerFactory,
            BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
          )
          val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
            p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
            parentModuleRef = fakeRecordingModule(parentBuffer),
            otherNodes = otherIds.toSet,
            leader = remoteNode,
            storeMessages = true,
            epochStore = store,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )(epochInfo = SecondEpochInfo, overrideSegmentState = Some(state))
          val metadata = BlockMetadata(SecondEpochNumber, segment.firstBlockNumber)
          val prePrepare = PrePrepare
            .create(
              metadata,
              ViewNumber.First,
              oneRequestOrderingBlock3Ack,
              CanonicalCommitSet.empty,
              remoteNode,
            )
            .fakeSign
          def prepare(from: BftNodeId) = prepareFromPrePrepare(prePrepare.message)(from = from)
          val commit = commitFromPrePrepare(prePrepare.message)(from = myId)

          // Store the proposal, then reach a prepare quorum and start storing the prepares.
          consensus.receive(Start)
          consensus.receive(PbftSignedNetworkMessage(prePrepare))
          context.runPipedMessagesUntilNoMorePiped(consensus)
          p2pBuffer.clear()
          consensus.receive(PbftSignedNetworkMessage(prepare(remoteNode)))
          consensus.receive(PbftSignedNetworkMessage(prepare(otherIds(1))))
          context.runPipedMessagesAndReceiveOnModule(consensus)

          val stored =
            if (scenario == startViewChangeBeforeWriteCompletes) {
              // Leave the write pending.
              Seq.empty
            } else {
              // Complete the write but hold its notification from the actor.
              val messages = context.runPipedMessages()
              messages should matchPattern {
                case Seq(
                      MessageFromPipeToSelf(
                        Some(ConsensusSegment.Internal.PreparesStoredSendCommit(_)),
                        _,
                      )
                    ) =>
              }
              messages
            }

          if (scenario != startViewChangeBeforeWriteCompletes) {
            // Buffer enough peer commits to complete the block once the local commit is usable.
            Seq(remoteNode, otherIds(1)).foreach { from =>
              consensus.receive(
                PbftSignedNetworkMessage(commitFromPrePrepare(prePrepare.message)(from = from))
              )
            }
          }

          if (scenario == processWriteCompletionBeforeViewChange) {
            // Baseline: process the notification and complete the block before the timeout.
            stored.foreach(consensus.receive)
            p2pBuffer should contain(
              P2PNetworkOut.Multicast(
                P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(commit),
                otherIds.toSet,
              )
            )
            p2pBuffer.clear()
            context.runPipedMessagesUntilNoMorePiped(consensus)
            state.isBlockComplete(metadata.blockNumber) shouldBe true
          }

          consensus.receive(PbftNormalTimeout(metadata, ViewNumber.First))

          if (scenario == processWriteCompletionAfterNewView) {
            // Install a certificate-free new view before delivering the held notification.
            val newLeader = state.leader
            val viewChanges = allIds.take(3).map { from =>
              ViewChange.create(metadata, SecondViewNumber, Seq.empty, from).fakeSign
            }
            val prePrepares = segment.slotNumbers.map { blockNumber =>
              bottomBlock(metadata.copy(blockNumber = blockNumber), SecondViewNumber, newLeader)
            }
            val newView =
              NewView.create(metadata, SecondViewNumber, viewChanges, prePrepares, newLeader)
            consensus.receive(PbftSignedNetworkMessage(newView.fakeSign))
            state.isViewChangeInProgress shouldBe false
          }

          // Deliver the held notification, or complete the pending write and process its
          //  notification. The baseline scenario already processed it, so do not deliver it twice.
          if (scenario != processWriteCompletionBeforeViewChange) stored.foreach(consensus.receive)
          context.runPipedMessagesUntilNoMorePiped(consensus)

          // The baseline scenario's commit was cleared before the timeout.
          //  No additional old-view commit should be sent after view change starts.
          val outgoing = p2pBuffer.collect {
            case P2PNetworkOut.Multicast(
                  P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(message),
                  _,
                ) =>
              message.message
          }
          outgoing.collect {
            case message: Commit if message.viewNumber == ViewNumber.First => message
          } shouldBe empty
          if (scenario != processWriteCompletionAfterNewView) {
            val viewChange = outgoing.collect { case vc: ViewChange => vc }.loneElement
            if (scenario == processWriteCompletionBeforeViewChange) {
              // If the block completed before view change, it advertises a commit certificate.
              viewChange.consensusCerts.collect { case cc: CommitCertificate =>
                cc.prePrepare
              } should contain(
                prePrepare
              )
            } else {
              // The ViewChange has no certificate if the write completion was not yet processed.
              viewChange.consensusCerts shouldBe empty
            }
          }
          if (
            scenario == processWriteCompletionDuringViewChange || scenario == processWriteCompletionAfterNewView
          ) {
            // Buffered commits must not complete an abandoned view, but persisted prepares
            //  must remain available as evidence in a subsequent view change.
            val progress = context.blockingAwait(store.loadEpochProgress(epoch))
            progress.completedBlocks shouldBe empty
            state.isBlockComplete(metadata.blockNumber) shouldBe false
            parentBuffer.collect { case msg: Consensus.ConsensusMessage.BlockOrdered =>
              msg
            } shouldBe empty
            p2pBuffer.clear()
            if (scenario == processWriteCompletionDuringViewChange) {
              // Escalate the ongoing view change to check that the next ViewChange includes
              //  the prepare certificate whose write completion was processed after the first.
              consensus.receive(PbftNestedViewChangeTimeout(metadata, SecondViewNumber))
            } else {
              // Start another view change to check that the prepare certificate remains
              //  available even when the write completion was processed after NewView
              //  installation.
              consensus.receive(PbftNormalTimeout(metadata, SecondViewNumber))
            }
            context.runPipedMessagesUntilNoMorePiped(consensus)
            val nestedChanges = p2pBuffer.collect {
              case P2PNetworkOut.Multicast(
                    P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
                      SignedMessage(vc: ViewChange, _)
                    ),
                    _,
                  ) =>
                vc
            }
            nestedChanges.loneElement.consensusCerts should contain(
              PrepareCertificate(
                prePrepare,
                Seq(prepare(myId), prepare(remoteNode), prepare(otherIds(1))).sortBy(_.from),
              )
            )
            if (scenario == processWriteCompletionDuringViewChange) locally {
              // Recovery from the persisted progress must retain the same prepare certificate.
              implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
                new ProgrammableUnitTestContext(resolveAwaits = true)
              val recoveredState = new SegmentState(
                segment,
                segmentIndex,
                epoch,
                clock,
                progress.completedBlocks,
                fail(_),
                metrics,
                loggerFactory,
                BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
              )
              val recovered = createIssSegmentModule[ProgrammableUnitTestEnv](
                p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
                otherNodes = otherIds.toSet,
                leader = remoteNode,
                storeMessages = true,
                epochStore = store,
                epochInProgress = progress,
                cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
              )(epochInfo = SecondEpochInfo, overrideSegmentState = Some(recoveredState))
              p2pBuffer.clear()
              recovered.receive(Start)
              context.runPipedMessagesUntilNoMorePiped(recovered)
              p2pBuffer.clear()
              recovered.receive(PbftNestedViewChangeTimeout(metadata, SecondViewNumber))
              context.runPipedMessagesUntilNoMorePiped(recovered)
              val nestedChanges = p2pBuffer.collect {
                case P2PNetworkOut.Multicast(
                      P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
                        SignedMessage(vc: ViewChange, _)
                      ),
                      _,
                    ) =>
                  vc
              }
              nestedChanges.loneElement.consensusCerts should contain(
                PrepareCertificate(
                  prePrepare,
                  Seq(prepare(myId), prepare(remoteNode), prepare(otherIds(1))).sortBy(_.from),
                )
              )
            }
          }
          succeed
        }
      }

      "not complete an old-view block when the actor processes pre-prepare write completion during view change" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()
        implicit val metricsContext: MetricsContext = MetricsContext.Empty
        val remoteNode = otherIds(0)
        val membership = MembershipForTesting(myId, otherIds.toSet)
        val epoch = Epoch(SecondEpochInfo, membership, membership)
        val segmentIndex = epoch.segments.indexWhere(_.originalLeader == remoteNode)
        val segment = epoch.segments(segmentIndex)
        val state = new SegmentState(
          segment,
          segmentIndex,
          epoch,
          clock,
          Seq.empty,
          fail(_),
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
          loggerFactory,
          BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
        )
        val store = new InMemoryUnitTestEpochStore[ProgrammableUnitTestEnv]()
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          parentModuleRef = fakeRecordingModule(parentBuffer),
          otherNodes = otherIds.toSet,
          leader = remoteNode,
          storeMessages = true,
          epochStore = store,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo, overrideSegmentState = Some(state))
        val metadata = BlockMetadata(SecondEpochNumber, segment.firstBlockNumber)
        val prePrepare = PrePrepare
          .create(
            metadata,
            ViewNumber.First,
            oneRequestOrderingBlock3Ack,
            CanonicalCommitSet.empty,
            remoteNode,
          )
          .fakeSign

        consensus.receive(Start)
        consensus.receive(PbftSignedNetworkMessage(prePrepare))
        context.runPipedMessagesAndReceiveOnModule(consensus)
        otherIds.foreach { from =>
          consensus.receive(
            PbftSignedNetworkMessage(commitFromPrePrepare(prePrepare.message)(from = from))
          )
        }
        consensus.receive(PbftNormalTimeout(metadata, ViewNumber.First))
        // Verify that view change starts before processing the pending pre-prepare write completion.
        state.isViewChangeInProgress shouldBe true
        context.runPipedMessagesUntilNoMorePiped(consensus)

        state.isBlockComplete(metadata.blockNumber) shouldBe false
        context.blockingAwait(store.loadEpochProgress(epoch)).completedBlocks shouldBe empty
        parentBuffer.collect { case msg: Consensus.ConsensusMessage.BlockOrdered =>
          msg
        } shouldBe empty
      }

      "not request proposals from Availability after receiving CommitCert w/ view > 0" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val epochLength = EpochLength(12L) // with N=4, this is 3 blocks per segment

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
          parentModuleRef = fakeRecordingModule(parentBuffer),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          epochLength = epochLength,
          otherNodes = otherIds.toSet,
        )()

        // Start the genesis epoch and segment as usual. The first block ordered by
        // genesis nodes is an empty block (to advance time), so don't expect any
        // proposal request sent to Availability
        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        availabilityBuffer shouldBe empty

        val baseBlockNumber =
          genesisEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId)).blockNumber
        val blockMetadata1 = BlockMetadata(EpochNumber(0), baseBlockNumber)
        val blockMetadata2 =
          BlockMetadata(EpochNumber(0), BlockNumber(baseBlockNumber + allIds.size))
        val blockMetadata3 =
          BlockMetadata(EpochNumber(0), BlockNumber(baseBlockNumber + 2 * allIds.size))

        val prePrepare1 = PrePrepare.create(
          blockMetadata1,
          ViewNumber.First,
          OrderingBlock.empty,
          CanonicalCommitSet.empty,
          myId,
        )

        // Local node sends PrePrepare as part of ordering the first empty block
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(prePrepare1.fakeSign),
            otherIds.toSet,
          )
        )
        p2pBuffer.clear()

        // We want to test the following scenario:
        // * Local node becomes partitioned, i.e., loses network connectivity for some time
        // * Other remote nodes trigger and complete a View Change for the local node's segment
        // * NewView message contains the ordered empty block for the first slot (w/ view == 0),
        //   and bottom blocks for all other segment slots (w/ view > 0)
        // * Local node reconnects, and gets a RetransmissionResponse containing:
        //   (i) CommitCerts for all block slots from the originally led segment, and (ii) NewView.

        // Simulate the above by sending the segment all CommitCerts, followed by a NewView
        val cc1 = CommitCertificate(
          prePrepare1.fakeSign,
          Seq(
            commitFromPrePrepare(prePrepare1)(from = otherIds(0)),
            commitFromPrePrepare(prePrepare1)(from = otherIds(1)),
            commitFromPrePrepare(prePrepare1)(from = otherIds(2)),
          ),
        )
        consensus.receive(
          ConsensusSegment.ConsensusMessage.RetransmittedCommitCertificate(from = otherIds(0), cc1)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)

        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          orderedBlockFromPrePrepare(prePrepare1),
          cc1,
          hasCompletedLedSegment = false,
        )
        parentBuffer.clear()

        // If the segment module receives a CommitCertificate for the first block with view == 0, before
        // a NewView message is received, the node legitimately cannot tell (yet) that it is behind, and
        // will request a proposal from Availability. This is not ideal, but totally fine. The proposal
        // will be included into a PrePrepare, but this PrePrepare will not be ordered. Correct peers will
        // reject this Proposal, and the local node will eventually receive the other CommitCertificates.
        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe blockMetadata2.blockNumber
            e shouldBe EpochNumber.First
            m.orderingTopology.nodes shouldBe allIds.toSet
            ackO shouldBe Seq.empty
        }
        availabilityBuffer.clear()

        // Next, have the local node receive CommitCertificates for the remaining two blocks in the segment,
        // where each one is a bottom block resulting from the view change. In both cases, there should
        // be no proposal requests to availability, since the node observes CommitCerts w/ view > 0
        val bb2 = bottomBlock(blockMetadata2, SecondViewNumber, otherIds(0))
        val bb3 = bottomBlock(blockMetadata3, SecondViewNumber, otherIds(0))
        val cc2 = CommitCertificate(
          bb2,
          Seq(
            commitFromPrePrepare(bb2.message)(from = otherIds(0)),
            commitFromPrePrepare(bb2.message)(from = otherIds(1)),
            commitFromPrePrepare(bb2.message)(from = otherIds(2)),
          ),
        )
        val cc3 = CommitCertificate(
          bb3,
          Seq(
            commitFromPrePrepare(bb3.message)(from = otherIds(0)),
            commitFromPrePrepare(bb3.message)(from = otherIds(1)),
            commitFromPrePrepare(bb3.message)(from = otherIds(2)),
          ),
        )

        // Receive second CommitCertificate
        consensus.receive(
          ConsensusSegment.ConsensusMessage.RetransmittedCommitCertificate(from = otherIds(0), cc2)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)

        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          orderedBlockFromPrePrepare(bb2.message),
          cc2,
          hasCompletedLedSegment = false,
        )
        parentBuffer.clear()
        availabilityBuffer shouldBe empty

        // Receive final (third) CommitCertificate
        consensus.receive(
          ConsensusSegment.ConsensusMessage.RetransmittedCommitCertificate(from = otherIds(0), cc3)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)

        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          orderedBlockFromPrePrepare(bb3.message),
          cc3,
          hasCompletedLedSegment = true,
        )
        parentBuffer.clear()
        availabilityBuffer shouldBe empty

        // Finally, receive the NewView message: after segment completion, but before submodule cleanup
        val prepares = Seq[SignedMessage[Prepare]](
          prepareFromPrePrepare(prePrepare1)(from = otherIds(0)),
          prepareFromPrePrepare(prePrepare1)(from = otherIds(1)),
          prepareFromPrePrepare(prePrepare1)(from = otherIds(2)),
        )
        val emptyViewChanges = (1 to 2).map(i =>
          ViewChange
            .create(
              blockMetadata1,
              viewNumber = SecondViewNumber,
              consensusCerts = Seq.empty,
              from = otherIds(i),
            )
            .fakeSign
        )
        val newView =
          NewView.create(
            blockMetadata1,
            viewNumber = SecondViewNumber,
            ViewChange
              .create(
                blockMetadata1,
                viewNumber = SecondViewNumber,
                consensusCerts =
                  Seq[ConsensusCertificate](PrepareCertificate(prePrepare1.fakeSign, prepares)),
                from = myId,
              )
              .fakeSign
              +: emptyViewChanges,
            Seq(prePrepare1.fakeSign, bb2, bb3),
            from = otherIds(0),
          )

        consensus.receive(PbftSignedNetworkMessage(newView.fakeSign))
        context.runPipedMessagesAndReceiveOnModule(consensus)
        availabilityBuffer shouldBe empty
        p2pBuffer shouldBe empty
        parentBuffer shouldBe empty
      }

      "not request proposals from Availability upon receiving CommitCert w/ PP.view == 0 and Commits.view > 0" in {
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val epochLength = EpochLength(12L) // with N=4, this is 3 blocks per segment

        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
          parentModuleRef = fakeRecordingModule(parentBuffer),
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          epochLength = epochLength,
          otherNodes = otherIds.toSet,
        )()

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer.clear()
        availabilityBuffer shouldBe empty

        val baseBlockNumber =
          genesisEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId)).blockNumber
        val blockMetadata = BlockMetadata(EpochNumber(0), baseBlockNumber)

        val prePrepare = PrePrepare.create(
          blockMetadata,
          ViewNumber.First,
          OrderingBlock.empty,
          CanonicalCommitSet.empty,
          myId,
        )

        // Simulate several view changes such that there is a CommitCertificate with the original
        // PrePrepare in view 0 and a quorum of commits in view 2
        val view = ViewNumber(2L)
        val cc = CommitCertificate(
          prePrepare.fakeSign,
          Seq(
            commitFromPrePrepare(prePrepare)(viewNumber = view, from = otherIds(0)),
            commitFromPrePrepare(prePrepare)(viewNumber = view, from = otherIds(1)),
            commitFromPrePrepare(prePrepare)(viewNumber = view, from = otherIds(2)),
          ),
        )
        consensus.receive(
          ConsensusSegment.ConsensusMessage.RetransmittedCommitCertificate(from = otherIds(0), cc)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)

        // After receiving the CommitCertificate, the segment should not request a proposal from
        // Availability, since the PrePrepare is in view 0 but the Commits are in view > 0
        availabilityBuffer shouldBe empty
        p2pBuffer shouldBe empty

        // Verify that the original leader segment state is defined and that it has observed an
        // ordered block with a non-zero view
        consensus.getOriginalLeaderSegmentState
          .getOrElse(fail("Expected original leader segment state to be defined"))
          .observedOrderedBlockWithNonZeroView shouldBe true
      }

      // CRASH-RECOVERY TESTS
      val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId))
      val prePrepare = PrePrepare.create(
        blockMetadata,
        ViewNumber.First,
        OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
        CanonicalCommitSet.empty,
        myId,
      )
      def basePrepare(from: BftNodeId) = prepareFromPrePrepare(prePrepare)(from = from)
      def baseCommit(from: BftNodeId) = commitFromPrePrepare(prePrepare)(from = from)

      "function after a crash from a pre-stored pre-prepare" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val initialMessages =
          EpochStore.EpochInProgress(pbftMessagesForIncompleteBlocks = Seq(prePrepare.fakeSign))

        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          epochInProgress = initialMessages,
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(prePrepare.fakeSign),
            otherIds.toSet,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              prepareFromPrePrepare(prePrepare)(from = myId)
            ),
            otherIds.toSet,
          ),
        )
        p2pBuffer.clear()

        // after starting from initial pre-prepare, we should be able to process prepares and create a commit
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(basePrepare(from = otherIds(1))))
        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              baseCommit(from = myId)
            ),
            otherIds.toSet,
          )
        )
        consensus.allFuturesHaveFinished shouldBe true
      }

      "function after a crash from pre-stored pre-prepare and prepares" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val myPrepare = prepareFromPrePrepare(prePrepare)(from = myId)
        val prepares = List[SignedMessage[PbftNetworkMessage]](
          myPrepare,
          basePrepare(from = otherIds(0)),
          basePrepare(from = otherIds(1)),
        )

        val initialMessages =
          EpochStore.EpochInProgress(pbftMessagesForIncompleteBlocks =
            prePrepare.fakeSign :: prepares
          )

        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)

        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          parentModuleRef = fakeRecordingModule(parentBuffer),
          epochInProgress = initialMessages,
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(prePrepare.fakeSign),
            otherIds.toSet,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(myPrepare),
            otherIds.toSet,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              baseCommit(from = myId)
            ),
            otherIds.toSet,
          ),
        )
        p2pBuffer.clear()

        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(baseCommit(from = otherIds(1))))
        val expectedOrderedBlock = orderedBlockFromPrePrepare(prePrepare)
        val commits = Seq(
          baseCommit(from = otherIds(0)),
          baseCommit(from = otherIds(1)),
          baseCommit(from = myId),
        )
        val commitCertificate = CommitCertificate(prePrepare.fakeSign, commits)
        val orderedBlockStored = MessageFromPipeToSelf(
          Some(
            ConsensusSegment.Internal.OrderedBlockStored(
              commitCertificate
            )
          ),
          FutureId(1),
        )

        val pipedMessages = context.runPipedMessages()
        pipedMessages should contain only orderedBlockStored

        pipedMessages.foreach(consensus.receive)
        parentBuffer should contain only Consensus.ConsensusMessage.BlockOrdered(
          expectedOrderedBlock,
          commitCertificate,
          hasCompletedLedSegment = false,
        )
        consensus.allFuturesHaveFinished shouldBe true
      }

      "take initial messages into account for prepare certificate" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val myPrepare = prepareFromPrePrepare(prePrepare)(from = myId)
        val prepares = List(
          basePrepare(from = otherIds(0)),
          basePrepare(from = otherIds(1)),
          myPrepare,
        )

        val initialMessages =
          EpochStore.EpochInProgress(pbftMessagesForIncompleteBlocks =
            prePrepare.fakeSign :: (prepares: List[SignedMessage[PbftNetworkMessage]])
          )

        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          epochInProgress = initialMessages,
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        consensus.receive(
          ConsensusSegment.ConsensusMessage.PbftNormalTimeout(blockMetadata, ViewNumber.First)
        )
        context.runPipedMessagesAndReceiveOnModule(consensus)

        // should take initial messages into account for prepare certificate
        val viewChange = ViewChange
          .create(
            blockMetadata,
            viewNumber = SecondViewNumber,
            consensusCerts =
              Seq[ConsensusCertificate](PrepareCertificate(prePrepare.fakeSign, prepares)),
            from = myId,
          )
          .fakeSign

        p2pBuffer should contain(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(viewChange),
            otherIds.toSet,
          )
        )
        consensus.allFuturesHaveFinished shouldBe true
      }

      "properly handle pre-stored new-view message" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val myPrepare = prepareFromPrePrepare(prePrepare)(from = myId)
        val prepares = List(
          basePrepare(from = otherIds(0)),
          basePrepare(from = otherIds(1)),
          myPrepare,
        )

        val bottomBlock1 =
          bottomBlock(
            secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId) + allIds.size),
            SecondViewNumber,
            from = otherIds(0),
          )

        val emptyViewChanges = (0 until 2).map(i =>
          ViewChange
            .create(
              blockMetadata,
              viewNumber = SecondViewNumber,
              consensusCerts = Seq.empty,
              from = otherIds(i),
            )
            .fakeSign
        )

        val newView =
          NewView.create(
            blockMetadata,
            viewNumber = SecondViewNumber,
            ViewChange
              .create(
                blockMetadata,
                viewNumber = SecondViewNumber,
                consensusCerts =
                  Seq[ConsensusCertificate](PrepareCertificate(prePrepare.fakeSign, prepares)),
                from = myId,
              )
              .fakeSign
              +: emptyViewChanges,
            Seq(prePrepare.fakeSign, bottomBlock1),
            from = otherIds(0),
          )

        val initialMessages =
          EpochStore.EpochInProgress(pbftMessagesForIncompleteBlocks =
            List[SignedMessage[PbftNetworkMessage]](
              prePrepare.fakeSign,
              newView.fakeSign,
            ) ++ (prepares: List[
              SignedMessage[PbftNetworkMessage]
            ])
          )

        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          epochInProgress = initialMessages,
          otherNodes = otherIds.toSet,
          leader = myId,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              prepareFromPrePrepare(prePrepare)(from = myId, viewNumber = SecondViewNumber)
            ),
            otherIds.toSet,
          ),
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              prepareFromPrePrepare(bottomBlock1.message)(from = myId)
            ),
            otherIds.toSet,
          ),
        )
        p2pBuffer.clear()

        // after starting from initial-prepare, we should be able to process prepares and create a commit
        def basePrepareNextView(from: BftNodeId) =
          prepareFromPrePrepare(prePrepare)(from = from, viewNumber = SecondViewNumber)
        consensus.receive(PbftSignedNetworkMessage(basePrepareNextView(from = otherIds(0))))
        consensus.receive(PbftSignedNetworkMessage(basePrepareNextView(from = otherIds(1))))
        context.runPipedMessagesAndReceiveOnModule(consensus)
        p2pBuffer should contain theSameElementsInOrderAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(
              commitFromPrePrepare(prePrepare)(from = myId, viewNumber = SecondViewNumber)
            ),
            otherIds.toSet,
          )
        )
        consensus.allFuturesHaveFinished shouldBe true
      }
    }

    "most segments are complete" should {
      val membership = MembershipForTesting(myId, otherNodes = otherIds.toSet)
      val epochStateEpoch = Epoch(SecondEpochInfo, membership, membership)
      // have other segments completed
      val completedBlocks = epochStateEpoch.segments
        .filterNot(_.originalLeader == myId)
        .flatMap(_.slotNumbers)
        .map(blockNumber =>
          EpochStore.Block(
            SecondEpochNumber,
            blockNumber,
            CommitCertificate(
              PrePrepare
                .create(
                  BlockMetadata(SecondEpochNumber, blockNumber),
                  ViewNumber.First,
                  OrderingBlock(oneRequestOrderingBlock3Ack.proofs),
                  CanonicalCommitSet.empty,
                  myId,
                )
                .fakeSign,
              Seq.empty,
            ),
          )
        )

      "flush segment and all remaining blocks" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          otherNodes = otherIds.toSet,
          epochInProgress = EpochStore.EpochInProgress(completedBlocks = completedBlocks),
          consensusFlushingMinBlocks = 2,
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        // upon getting proposal from availability, this node sees other segments have completed,
        // so it should flush the segment
        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(13L)
            e shouldBe SecondEpochNumber
            m.orderingTopology shouldBe fullTopology
            ackO shouldBe empty
        }
        loggerFactory.assertLogs(SuppressionRule.LevelAndAbove(INFO))(
          consensus.receive(
            ConsensusSegment.ConsensusMessage.LocalAvailability(
              Consensus.LocalAvailability
                .ProposalCreated(BlockNumber(13L), oneRequestOrderingBlock3Ack)
            )
          ),
          log => {
            log.level shouldBe Level.INFO
            log.message should include("received proposal for block 13 from local availability")
            log.message should include("Starting consensus process on blocks")
          },
        )

        val blockMetadata1 = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId))
        val blockMetadata2 =
          secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId) + allIds.size)

        // as part of flushing we see both the block from the proposal and the rest of the blocks in the segment starting to be ordered
        val messages1 = context.runPipedMessages()
        messages1.collect { case MessageFromPipeToSelf(Some(msg), _) => msg } should matchPattern {
          case Seq(
                PbftSignedNetworkMessage(SignedMessage(pp1: PrePrepare, _)),
                PbftSignedNetworkMessage(SignedMessage(pp2: PrePrepare, _)),
              ) if pp1.blockMetadata == blockMetadata1 && pp2.blockMetadata == blockMetadata2 =>
        }
        messages1.foreach(consensus.receive)

        val messages2 = context.runPipedMessages()
        messages2.collect { case MessageFromPipeToSelf(Some(msg), _) => msg } should matchPattern {
          case Seq(
                PbftSignedNetworkMessage(SignedMessage(pp1: Prepare, _)),
                PbftSignedNetworkMessage(SignedMessage(pp2: Prepare, _)),
              ) if pp1.blockMetadata == blockMetadata1 && pp2.blockMetadata == blockMetadata2 =>
        }
        messages2.foreach(consensus.receive)

        // first pre-prepare is broadcast (and stored)
        p2pBuffer.toList.collect {
          case P2PNetworkOut.Multicast(
                P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(msg),
                _,
              ) =>
            msg.message
        } should matchPattern {
          case Seq(pp: PrePrepare) if pp.blockMetadata == blockMetadata1 =>
        }
        p2pBuffer.clear()

        // only after first one is stored will second one be sent and stored as we still require pre-prepares to be stored in order
        consensus.receive(
          ConsensusSegment.ConsensusMessage.PrePrepareStored(blockMetadata1, ViewNumber.First)
        )
        p2pBuffer.toList.collect {
          case P2PNetworkOut.Multicast(
                P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(msg),
                _,
              ) =>
            msg.message
        } should matchPattern {
          case Seq(pp: PrePrepare, p: Prepare)
              if pp.blockMetadata == blockMetadata2 && p.blockMetadata == blockMetadata1 =>
        }
        p2pBuffer.clear()
        succeed
      }

      "not flush segment if there are fewer remaining blocks than consensusFlushingMinBlocks" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val availabilityRef = fakeRecordingModule(availabilityBuffer)
        val parentBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val parentRef = fakeRecordingModule(parentBuffer)
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val p2pNetworkRef = fakeRecordingModule(p2pBuffer)

        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          availabilityModuleRef = availabilityRef,
          parentModuleRef = parentRef,
          p2pNetworkOutModuleRef = p2pNetworkRef,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          otherNodes = otherIds.toSet,
          epochInProgress = EpochStore.EpochInProgress(completedBlocks = completedBlocks),
          consensusFlushingMinBlocks =
            3, // setting this to 3 means we have 2 remaining blocks, which is less than the threshold, so we should not flush
        )(epochInfo = SecondEpochInfo)

        consensus.receive(ConsensusSegment.Start)
        inside(availabilityBuffer.toSeq) {
          case Seq(Availability.Consensus.CreateProposal(b, e, m, _, ackO)) =>
            b shouldBe BlockNumber(13L)
            e shouldBe SecondEpochNumber
            m.orderingTopology shouldBe fullTopology
            ackO shouldBe empty
        }
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability
              .ProposalCreated(BlockNumber(13L), oneRequestOrderingBlock3Ack)
          )
        )

        // node only starts ordering one block instead of flushing the segment, since there are fewer remaining blocks than consensusFlushingMinBlocks
        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(myId))
        val messages1 = context.runPipedMessages()
        messages1.collect { case MessageFromPipeToSelf(Some(msg), _) => msg } should matchPattern {
          case Seq(
                PbftSignedNetworkMessage(SignedMessage(pp1: PrePrepare, _))
              ) if pp1.blockMetadata == blockMetadata =>
        }
        succeed
      }
    }

    "receiving no proposals available from Availability" should {
      "do nothing if not blocking progress " in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability.NoProposalAvailableYet
          )
        )
        context.runPipedMessages() shouldBe empty
      }
      "order an empty block if blocking progress " in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val completeBlock = {
          val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(otherIds(0)))
          val prePrepare = PrePrepare
            .create(
              blockMetadata,
              ViewNumber.First,
              OrderingBlock(oneRequestOrderingBlock1Ack.proofs),
              CanonicalCommitSet.empty,
              myId,
            )
            .fakeSign
          EpochStore.Block(
            blockMetadata.epochNumber,
            blockMetadata.blockNumber,
            CommitCertificate(prePrepare, Seq.empty),
          )
        }
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          epochInProgress = EpochStore.EpochInProgress(completedBlocks = Seq(completeBlock)),
        )(epochInfo = SecondEpochInfo)

        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability.NoProposalAvailableYet
          )
        )

        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { x =>
          inside(x) {
            case MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(pp: PrePrepare, _))),
                  _,
                ) =>
              pp.block.proofs shouldBe empty
          }
        }
        succeed
      }
    }

    "receiving a block ordered event from the parent" should {
      "do nothing if not blocking progress (received block was empty)" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(otherIds(0)))
        consensus.receive(
          ConsensusSegment.ConsensusMessage.BlockOrdered(blockMetadata, isEmpty = true)
        )
        context.runPipedMessages() shouldBe empty
      }

      "order an empty block if now blocking progress (received block was non-empty)" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(otherIds(0)))
        consensus.receive(
          ConsensusSegment.ConsensusMessage.BlockOrdered(blockMetadata, isEmpty = false)
        )
        context.runPipedMessages() should matchPattern {
          case Seq(
                MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(pp: PrePrepare, _))),
                  _,
                )
              ) if pp.block.proofs.isEmpty =>
        }
        succeed
      }

      "only consider if we're blocking progress after availability has been given a chance to reply" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo)

        // start message initiates a pull to availability which we start to wait for a response to
        consensus.receive(ConsensusSegment.Start)

        val blockMetadata = secondEpochBlockMetadata4Nodes(blockOrder4Nodes.indexOf(otherIds(0)))
        consensus.receive(
          ConsensusSegment.ConsensusMessage
            .BlockOrdered(blockMetadata, isEmpty = false)
        )
        // we are blocking progress but we don't start ordering an empty block until we've heard back from availability
        context.runPipedMessages() shouldBe empty

        // after hearing back from availability, we can start ordering an empty block
        consensus.receive(
          ConsensusSegment.ConsensusMessage.LocalAvailability(
            Consensus.LocalAvailability.NoProposalAvailableYet
          )
        )
        context.runPipedMessages() should matchPattern {
          case Seq(
                MessageFromPipeToSelf(
                  Some(PbftSignedNetworkMessage(SignedMessage(pp: PrePrepare, _))),
                  _,
                )
              ) if pp.block.proofs.isEmpty =>
        }
      }
    }

    "receiving an internal block inactivity timeout" when {

      "not waiting for a reply from availability" should {
        "start ordering an empty block to avoid a view change" in {
          implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
            new ProgrammableUnitTestContext
          val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
            otherNodes = otherIds.toSet,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )(epochInfo = SecondEpochInfo)

          consensus.receive(ConsensusSegment.Internal.BlockInactivityTimeout)

          context.runPipedMessages() should matchPattern {
            case Seq(
                  MessageFromPipeToSelf(
                    Some(PbftSignedNetworkMessage(SignedMessage(pp: PrePrepare, _))),
                    _,
                  )
                ) if pp.block.proofs.isEmpty =>
          }
          succeed
        }
      }

      "waiting for a reply from availability" should {
        "re-schedule it to avoid being stuck if there is no traffic" in {
          implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
            new ProgrammableUnitTestContext
          val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
            otherNodes = otherIds.toSet,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )(epochInfo = SecondEpochInfo)

          // start message initiates a pull to availability which we start to wait for a response to
          consensus.receive(ConsensusSegment.Start)

          context.delayedMessages should contain(ConsensusSegment.Internal.BlockInactivityTimeout)

          context.runDelayedMessages(consensus) {
            case ConsensusSegment.Internal.BlockInactivityTimeout => true
            case _ => false
          }

          context.delayedMessages should contain(ConsensusSegment.Internal.BlockInactivityTimeout)
          context.sizeOfPipedMessages shouldBe 0
          context.selfMessages shouldBe empty
        }
      }
    }

    "receiving commit certificate during view-change" should {
      "not create a PbftTimeout" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensusBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val epochMetricsAccumulator = mock[EpochMetricsAccumulator]
        val segmentModule = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          leader = otherIds(0),
          parentModuleRef = fakeRecordingModule(consensusBuffer),
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          epochMetricsAccumulator = epochMetricsAccumulator,
        )()

        val blockMetadata =
          BlockMetadata(EpochNumber.First, segmentModule.getSegmentState.segment.firstBlockNumber)
        segmentModule.receive(Start)
        context.runPipedMessagesUntilNoMorePiped(segmentModule)
        context.lastDelayedMessage shouldBe Some(
          1 -> PbftNormalTimeout(blockMetadata, ViewNumber.First)
        )

        context.runOneDelayedMessage(segmentModule)
        context.runPipedMessagesUntilNoMorePiped(segmentModule)

        segmentModule.getSegmentState.isViewChangeInProgress shouldBe true // we are in view-change
        context.delayedMessages shouldBe empty // and don't have any time-out scheduled

        val prePrepare = PrePrepare.create(
          blockMetadata,
          ViewNumber.First,
          oneRequestOrderingBlock3Ack,
          CanonicalCommitSet(Set.empty),
          myId,
        )
        val commitCertificate = CommitCertificate(
          prePrepare.fakeSign,
          Seq(
            commitFromPrePrepare(prePrepare)(from = myId),
            commitFromPrePrepare(prePrepare)(from = otherIds(0)),
            commitFromPrePrepare(prePrepare)(from = otherIds(1)),
          ),
        )

        segmentModule.receive(RetransmittedCommitCertificate(otherIds(0), commitCertificate))
        context.runPipedMessagesUntilNoMorePiped(segmentModule)

        // the block got ordered
        consensusBuffer should contain(
          Consensus.ConsensusMessage.BlockOrdered(
            orderedBlockFromPrePrepare(prePrepare),
            commitCertificate,
            hasCompletedLedSegment = false,
          )
        )

        // but we still don't have any timeout scheduled
        verifyZeroInteractions(epochMetricsAccumulator)
        context.delayedMessages shouldBe empty
      }

      "not cancel nested timer" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val consensusBuffer =
          new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val epochMetricsAccumulator = mock[EpochMetricsAccumulator]
        val segmentModule = createIssSegmentModule[ProgrammableUnitTestEnv](
          otherNodes = otherIds.toSet,
          leader = otherIds(0),
          parentModuleRef = fakeRecordingModule(consensusBuffer),
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          epochMetricsAccumulator = epochMetricsAccumulator,
        )()

        val blockMetadata =
          BlockMetadata(EpochNumber.First, segmentModule.getSegmentState.segment.firstBlockNumber)
        segmentModule.receive(Start)
        context.runPipedMessagesUntilNoMorePiped(segmentModule)
        val normalTimeout = PbftNormalTimeout(blockMetadata, ViewNumber.First)
        context.lastDelayedMessage shouldBe Some(
          1 -> normalTimeout
        )

        context.runOneDelayedMessage(segmentModule)
        context.runPipedMessagesUntilNoMorePiped(segmentModule)

        segmentModule.getSegmentState.isViewChangeInProgress shouldBe true // we are in view-change
        context.delayedMessages shouldBe empty // and don't have any time-out scheduled

        // simulate strong quorum
        otherIds.foreach { otherNode =>
          segmentModule.receive(
            PbftSignedNetworkMessage(
              ViewChange
                .create(blockMetadata, ViewNumber(1), Seq.empty, otherNode, Some(otherNode))
                .fakeSign
            )
          )
        }

        context.runPipedMessages() shouldBe Seq.empty

        // we should still be in view 1, but have a timer to go to ViewNumber(2)

        val nestedTimeout = PbftNestedViewChangeTimeout(blockMetadata, ViewNumber(1))
        segmentModule.getSegmentState.currentView shouldBe ViewNumber(1)
        segmentModule.getSegmentState.isViewChangeInProgress shouldBe true
        context.lastDelayedMessage shouldBe Some(
          1 -> nestedTimeout
        )
        context.lastCancelledEvent shouldBe Some(1 -> normalTimeout)
        context.resetLastCancelledEvent()

        val prePrepare = PrePrepare.create(
          blockMetadata,
          ViewNumber.First,
          oneRequestOrderingBlock3Ack,
          CanonicalCommitSet(Set.empty),
          myId,
        )
        val commitCertificate = CommitCertificate(
          prePrepare.fakeSign,
          Seq(
            commitFromPrePrepare(prePrepare)(from = myId),
            commitFromPrePrepare(prePrepare)(from = otherIds(0)),
            commitFromPrePrepare(prePrepare)(from = otherIds(1)),
          ),
        )

        segmentModule.receive(RetransmittedCommitCertificate(otherIds(0), commitCertificate))
        context.runPipedMessagesUntilNoMorePiped(segmentModule)

        // the block got ordered
        consensusBuffer should contain(
          Consensus.ConsensusMessage.BlockOrdered(
            orderedBlockFromPrePrepare(prePrepare),
            commitCertificate,
            hasCompletedLedSegment = false,
          )
        )

        // we haven't canceled anything more since we started the double nested view change timer
        context.lastCancelledEvent shouldBe None
        verifyZeroInteractions(epochMetricsAccumulator)
        context.delayedMessages shouldBe Seq(nestedTimeout)
      }
    }

    "receiving retransmission request" should {
      def createCommitCertificate(i: Int): CommitCertificate = {
        val blockMetadata = secondEpochBlockMetadata4Nodes(i)
        val prePrepare = PrePrepare.create(
          blockMetadata,
          ViewNumber.First,
          oneRequestOrderingBlock3Ack,
          CanonicalCommitSet(Set.empty),
          myId,
        )
        CommitCertificate(
          prePrepare.fakeSign,
          Seq(
            commitFromPrePrepare(prePrepare)(from = myId),
            commitFromPrePrepare(prePrepare)(from = otherIds(0)),
            commitFromPrePrepare(prePrepare)(from = otherIds(1)),
          ),
        )
      }

      "retransmit missing messages and commit certificates" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val segmentState = mock[SegmentState]
        val epoch = Epoch(
          SecondEpochInfo,
          MembershipForTesting(myId, otherNodes = otherIds.toSet),
          MembershipForTesting(myId, otherNodes = otherIds.toSet),
        )
        when(segmentState.epoch).thenReturn(epoch)
        when(segmentState.segment).thenReturn(
          epoch.segments.find(_.originalLeader == myId).getOrElse(fail(""))
        )
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(epochInfo = SecondEpochInfo, overrideSegmentState = Some(segmentState))

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        val from = otherIds(0)
        val commitCertificate = createCommitCertificate(0)

        val otherMessage = mock[PbftNetworkMessage]
        val fromStatus = mock[SegmentStatus.Incomplete]

        when(segmentState.messagesToRetransmit(from, fromStatus)).thenReturn(
          RetransmissionResult(
            messages = Seq(otherMessage.fakeSign),
            commitCerts = Seq(commitCertificate),
          )
        )

        consensus.receive(
          ConsensusSegment.RetransmissionsMessage
            .RetransmissionRequest(from, fromStatus)
        )

        p2pBuffer should contain theSameElementsAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut
            .send(
              P2PNetworkOut.BftOrderingNetworkMessage.ConsensusMessage(otherMessage.fakeSign),
              from,
            ),
          P2PNetworkOut.send(
            P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
              Consensus.RetransmissionsMessage
                .RetransmissionResponse(
                  myId,
                  Seq(commitCertificate),
                )
            ),
            from,
          ),
        )
      }

      "break up commit certificates so they are not too big" in {
        implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
          new ProgrammableUnitTestContext
        val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
        val segmentState = mock[SegmentState]
        val epoch = Epoch(
          SecondEpochInfo,
          MembershipForTesting(myId, otherNodes = otherIds.toSet),
          MembershipForTesting(myId, otherNodes = otherIds.toSet),
        )
        when(segmentState.epoch).thenReturn(epoch)
        when(segmentState.segment).thenReturn(
          epoch.segments.find(_.originalLeader == myId).getOrElse(fail(""))
        )
        val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
          p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
          otherNodes = otherIds.toSet,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(
          epochInfo = SecondEpochInfo,
          overrideSegmentState = Some(segmentState),
          overrideRetransmissionWindow = Some(2),
        )

        consensus.receive(ConsensusSegment.Start)
        context.runPipedMessagesAndReceiveOnModule(consensus)

        val from = otherIds(0)
        val cc0 = createCommitCertificate(0)
        val cc1 = createCommitCertificate(1)
        val cc2 = createCommitCertificate(2)

        val fromStatus = mock[SegmentStatus.Incomplete]

        when(segmentState.messagesToRetransmit(from, fromStatus)).thenReturn(
          RetransmissionResult(
            messages = Seq.empty,
            commitCerts = Seq(cc0, cc1, cc2),
          )
        )

        consensus.receive(
          ConsensusSegment.RetransmissionsMessage
            .RetransmissionRequest(from, fromStatus)
        )

        p2pBuffer should contain theSameElementsAs Seq[P2PNetworkOut.Message](
          P2PNetworkOut.send(
            P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
              Consensus.RetransmissionsMessage
                .RetransmissionResponse(
                  myId,
                  Seq(cc0, cc1),
                )
            ),
            from,
          ),
          P2PNetworkOut.send(
            P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
              Consensus.RetransmissionsMessage
                .RetransmissionResponse(
                  myId,
                  Seq(cc2),
                )
            ),
            from,
          ),
        )
      }
    }

    "not early fetch if preprepare is not valid (but signatures were valid)" in {
      implicit val context: ProgrammableUnitTestContext[ConsensusSegment.Message] =
        new ProgrammableUnitTestContext
      val p2pBuffer = new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
      val parentBuffer =
        new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
      val leader = otherIds(0)
      val consensus = createIssSegmentModule[ProgrammableUnitTestEnv](
        p2pNetworkOutModuleRef = fakeRecordingModule(p2pBuffer),
        parentModuleRef = fakeRecordingModule(parentBuffer),
        otherNodes = otherIds.toSet,
        leader = leader,
        cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
      )(
        epochInfo = SecondEpochInfo
      )

      consensus.receive(ConsensusSegment.Start)
      context.runPipedMessagesAndReceiveOnModule(consensus)

      val blockMetadata = secondEpochBlockMetadata4Nodes.head

      Table(
        ("How many acks", "produces warning"),
        (1, true),
        (2, false),
      ).forEvery { (numAcks, producesWarning) =>
        val remotePrePrepare =
          PrePrepare.create(
            blockMetadata,
            ViewNumber.First,
            OrderingBlock(
              Seq(
                ProofOfAvailability(
                  aBatchId,
                  otherIds
                    .map(AvailabilityAck(_, TestSignatures.noSignature))
                    .take(numAcks),
                  EpochNumber.First,
                )
              )
            ),
            CanonicalCommitSet(Set.empty),
            otherIds(0),
          )

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          consensus.receive(PbftSignedNetworkMessage(remotePrePrepare.fakeSign)),
          xs =>
            if (producesWarning) {
              xs.loneElement.warningMessage should include("PrePrepare validation failed")
            } else { xs shouldBe empty },
        )

        p2pBuffer shouldBe empty
        val expectedParentBuffer =
          if (producesWarning) Seq.empty
          else
            Seq(
              Consensus.ConsensusMessage.EarlyFetchPrePrepare(remotePrePrepare)
            )
        parentBuffer should contain theSameElementsAs expectedParentBuffer
      }
    }
  }

  "ViewChangeTimeoutCalculator" should {
    val baseLine = PositiveFiniteDuration.tryOfSeconds(5)
    val blockMetadata = block0Metadata1Node

    def computeViewTimeouts(calculator: ViewChangeTimeoutCalculator): Seq[FiniteDuration] =
      Seq(0L, 1, 2, 3).map { view =>
        calculator.calculateTimeoutForEvent(PbftNormalTimeout(blockMetadata, ViewNumber(view)))
      }

    "with steps and upper bound" in {
      val sequencingParameters = SequencingParameters.create(
        pbftViewChangeTimeout = baseLine,
        pbftViewChangeTimeoutStep = NonNegativeFiniteDuration.tryFromDuration(2.seconds),
        pbftViewChangeTimeoutUpperBound = NonNegativeFiniteDuration.tryFromDuration(5.seconds),
      )
      val calculator = ViewChangeTimeoutCalculator(None, sequencingParameters)

      // the upper bound is only applying to the steps, so the highest we will go to is 5+5=10
      computeViewTimeouts(calculator) shouldBe Seq(5.seconds, 7.seconds, 9.seconds, 10.seconds)
    }

    "with override" in {
      val overrideConfig = Some(20.seconds)
      val sequencingParameters = SequencingParameters.create(
        pbftViewChangeTimeout = baseLine,
        pbftViewChangeTimeoutStep = NonNegativeFiniteDuration.tryFromDuration(2.seconds),
        pbftViewChangeTimeoutUpperBound = NonNegativeFiniteDuration.tryFromDuration(5.seconds),
      )
      val calculator = ViewChangeTimeoutCalculator(overrideConfig, sequencingParameters)

      computeViewTimeouts(calculator) shouldBe Seq(20.seconds, 20.seconds, 20.seconds, 20.seconds)
    }

  }

  def createIssSegmentModule[E <: BaseIgnoringUnitTestEnv[E]](
      availabilityModuleRef: ModuleRef[Availability.Message[E]] =
        fakeIgnoringModule[Availability.Message[E]],
      p2pNetworkOutModuleRef: ModuleRef[P2PNetworkOut.Message] =
        fakeIgnoringModule[P2PNetworkOut.Message],
      parentModuleRef: ModuleRef[Consensus.Message[E]] = fakeIgnoringModule[Consensus.Message[E]],
      cryptoProvider: CryptoProvider[E] = new FailingCryptoProvider[E],
      leader: BftNodeId = myId,
      epochLength: EpochLength = testEpochLength,
      latestCompletedEpochLastCommits: Seq[SignedMessage[Commit]] = Seq.empty,
      otherNodes: Set[BftNodeId] = Set.empty,
      storeMessages: Boolean = false,
      epochStore: EpochStore[E] = new InMemoryUnitTestEpochStore[E](),
      epochInProgress: EpochStore.EpochInProgress = EpochStore.EpochInProgress(),
      epochMetricsAccumulator: EpochMetricsAccumulator = new EpochMetricsAccumulator(),
      consensusFlushingMinBlocks: Int = DefaultConsensusFlushingMinBlocks,
  )(
      epochInfo: EpochInfo = bootstrapEpoch(TestBootstrapTopologyActivationTime).info.next(
        epochLength,
        TopologyActivationTime(CantonTimestamp.MinValue.immediateSuccessor),
      ),
      overrideSegmentState: Option[SegmentState] = None,
      overrideRetransmissionWindow: Option[Int] = None,
  ): IssSegmentModule[E] = {
    implicit val metricsContext: MetricsContext = MetricsContext.Empty
    implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()

    val epoch = {
      val membership = MembershipForTesting(myId, otherNodes = otherNodes)
      Epoch(
        epochInfo,
        currentMembership = membership,
        previousMembership = membership,
      )
    }
    val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering
    val segmentState = overrideSegmentState.getOrElse {
      val segmentIndex = epoch.segments.indexWhere(_.originalLeader == leader)
      val segment = epoch.segments.lift(segmentIndex).getOrElse(fail(""))
      new SegmentState(
        segment,
        segmentIndex,
        epoch,
        clock,
        epochInProgress.completedBlocks,
        fail(_),
        metrics,
        loggerFactory,
        BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
      )
    }
    new IssSegmentModule[E](
      epoch,
      segmentState,
      epochMetricsAccumulator,
      storePbftMessages = storeMessages,
      epochStore,
      cryptoProvider,
      latestCompletedEpochLastCommits,
      epochInProgress,
      parentModuleRef,
      availabilityModuleRef,
      p2pNetworkOutModuleRef,
      config.consensusEmptyBlockCreationTimeout,
      config.consensusEnableFlushingSegment,
      consensusFlushingMinBlocks,
      overrideRetransmissionWindow
        .map(PositiveInt.tryCreate)
        .orElse(
          config.consensusWindowSizeForRetransmissionOfCommitCertificates
        ),
      config.viewChangeTimeoutOverride,
      metrics,
      timeouts,
      loggerFactory,
      traceContext,
    )
  }

  private def delayCount(
      context: ProgrammableUnitTestContext[ConsensusSegment.Message]
  ): DelayCount =
    context.lastDelayedMessage.getOrElse(fail())._1
}

private object IssSegmentModuleTest {
  private val testEpochLength = EpochLength(10L)
  private val defaultBufferSize = 5
  private val myId = BftNodeId("self")
  private val otherIds: IndexedSeq[BftNodeId] = (1 to 3).map { index =>
    BftNodeId(s"node$index")
  }
  private val allIds = (myId +: otherIds).sorted
  private def fullTopology(implicit pv: ProtocolVersion) =
    OrderingTopologyForTesting(allIds.toSet)
  private val aBatchId = BatchId.createForTesting("A batch id")
  private val oneRequestOrderingBlock1Ack = OrderingBlock(
    Seq(
      ProofOfAvailability(
        aBatchId,
        Seq(AvailabilityAck(myId, TestSignatures.noSignature)),
        EpochNumber.First,
      )
    )
  )
  private val oneRequestOrderingBlock3Ack = OrderingBlock(
    Seq(
      ProofOfAvailability(
        aBatchId,
        otherIds.map(AvailabilityAck(_, TestSignatures.noSignature)),
        EpochNumber.First,
      )
    )
  )

  def prepareFromPrePrepare(prePrepare: PrePrepare)(
      viewNumber: ViewNumber = prePrepare.viewNumber,
      from: BftNodeId = BftNodeId("toBeReplaced"),
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[Prepare] =
    Prepare
      .create(
        prePrepare.blockMetadata,
        viewNumber,
        prePrepare.hash,
        from,
      )
      .fakeSign

  def commitFromPrePrepare(prePrepare: PrePrepare)(
      viewNumber: ViewNumber = prePrepare.viewNumber,
      from: BftNodeId = BftNodeId("toBeReplaced"),
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[Commit] =
    Commit
      .create(
        prePrepare.blockMetadata,
        viewNumber,
        prePrepare.hash,
        CantonTimestamp.Epoch,
        from,
      )
      .fakeSign

  def orderedBlockFromPrePrepare(prePrepare: PrePrepare): OrderedBlock =
    OrderedBlock(
      prePrepare.blockMetadata,
      prePrepare.block.proofs,
      prePrepare.canonicalCommitSet,
    )

  def bottomBlock(
      blockMetadata: BlockMetadata,
      view: ViewNumber,
      from: BftNodeId,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[PrePrepare] =
    PrePrepare
      .create(
        blockMetadata,
        view,
        OrderingBlock.empty,
        CanonicalCommitSet(Set.empty),
        from,
      )
      .fakeSign

  def nextRoundRobinNode(currentNode: BftNodeId): BftNodeId = {
    val currentIndex = allIds.indexOf(currentNode)
    allIds((currentIndex + 1) % allIds.size)
  }

  def nextRoundRobinNodeExcludingSelf(currentNode: BftNodeId): BftNodeId = {
    val nextNode = nextRoundRobinNode(currentNode)
    if (nextNode == myId) nextRoundRobinNode(nextNode)
    else nextNode
  }
}
