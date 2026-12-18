// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{Hash, TestSignatures}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.EpochState.{
  Epoch,
  Segment,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.PbftBlockState.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.SegmentState.computeLeaderOfView
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.Block
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.validation.{
  PbftMessageValidatorImpl,
  ViewChangeMessageValidator,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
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
  PrepareCertificate,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  OrderingTopology,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.RetransmissionsMessage.RetransmissionResponse
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.BlockStatus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.BudgetProvider
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AsyncWordSpec
import org.slf4j.event.Level.{INFO, WARN}

import java.time.Duration

class SegmentStateTest extends AsyncWordSpec with BftSequencerBaseTest {

  import SegmentStateTest.*

  private val clock = new SimClock(loggerFactory = loggerFactory)

  private implicit val mc: MetricsContext = MetricsContext.Empty
  private val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

  "SegmentState" should {

    "process legacy and sender-cleared NewView nesting equivalently" in {
      val nextView = ViewNumber(1)
      val sender = otherId1

      def legacyPrePrepare(pp: SignedMessage[PrePrepare]): SignedMessage[PrePrepare] = {
        val message = pp.message
        SignedMessage.create(
          PrePrepare.create(
            message.blockMetadata,
            message.viewNumber,
            message.block,
            message.canonicalCommitSet,
            message.from,
            Some(sender),
          ),
          pp.signature,
        )(synchronizerProtocolVersion)
      }

      val prepared = createPrepareCertificate(slotNumbers.head1, ViewNumber.First, myId)
      val committed = createCommitCertificate(slotNumbers(1), ViewNumber.First, myId)
      val legacyPrepared = PrepareCertificate(
        legacyPrePrepare(prepared.prePrepare),
        prepared.prepares.map { signed =>
          val message = signed.message
          SignedMessage.create(
            Prepare.create(
              message.blockMetadata,
              message.viewNumber,
              message.hash,
              message.from,
              Some(sender),
            ),
            signed.signature,
          )(synchronizerProtocolVersion)
        },
      )
      val legacyCommitted = CommitCertificate(
        legacyPrePrepare(committed.prePrepare),
        committed.commits.map { signed =>
          val message = signed.message
          SignedMessage.create(
            Commit.create(
              message.blockMetadata,
              message.viewNumber,
              message.hash,
              message.localTimestamp,
              message.from,
              Some(sender),
            ),
            signed.signature,
          )(synchronizerProtocolVersion)
        },
      )
      // Reconstruct the old parser's result: every nested PBFT message inherited the outer sender.
      val legacySignedNewView = createNewView(
        nextView,
        sender,
        allIds.take(fullMembership.orderingTopology.strongQuorum).map { from =>
          ViewChange
            .create(
              blockMetaData,
              nextView,
              Seq[ConsensusCertificate](legacyPrepared, legacyCommitted),
              from,
              Some(sender),
            )
            .fakeSign
        },
        Seq(
          legacyPrepared.prePrepare,
          legacyCommitted.prePrepare,
          legacyPrePrepare(createBottomPrePrepare(slotNumbers(2), nextView, sender)),
        ),
        Some(sender),
      )
      val currentSignedPbftNetworkMessage =
        IssConsensusModule
          .parseNetworkMessage(
            ProtocolVersionValidation.AlwaysValidation,
            BftOrdererLimitsView.default,
            legacySignedNewView.toProtoV30,
            sender,
          )
          .value
      val currentNewView = currentSignedPbftNetworkMessage.message match {
        case nv: NewView => nv
        case other => fail(s"Expected NewView, got $other")
      }
      currentNewView should not be legacySignedNewView.message
      currentSignedPbftNetworkMessage.toProtoV30 shouldBe legacySignedNewView.toProtoV30
      currentNewView.prePrepares.map(_.message.hash) shouldBe
        legacySignedNewView.message.prePrepares.map(_.message.hash)
      currentNewView.prePrepares.foreach(_.message.actualSender shouldBe None)
      legacySignedNewView.message.prePrepares.foreach(_.message.actualSender shouldBe Some(sender))

      val validator = new ViewChangeMessageValidator(
        fullMembership,
        slotNumbers,
        new PbftMessageValidatorImpl(
          Segment(myId, slotNumbers),
          Epoch(epochInfo, fullMembership, fullMembership),
          metrics,
          fullMembership.orderingTopology.sequencingParameters,
        )(fail(_)),
      )
      validator.validateNewViewMessage(legacySignedNewView.message) shouldBe Right(())
      validator.validateNewViewMessage(currentNewView) shouldBe Right(())
      legacySignedNewView.message.viewChanges.foreach { legacyViewChange =>
        val parsed =
          IssConsensusModule
            .parseNetworkMessage(
              ProtocolVersionValidation.AlwaysValidation,
              BftOrdererLimitsView.default,
              legacyViewChange.toProtoV30,
              sender,
            )
            .value
        val currentViewChange = parsed.message match {
          case vc: ViewChange => vc
          case other => fail(s"Expected ViewChange, got $other")
        }
        currentViewChange should not be legacyViewChange.message
        currentViewChange.actualSender shouldBe Some(sender)
        parsed.toProtoV30 shouldBe legacyViewChange.toProtoV30
        validator.validateViewChangeMessage(legacyViewChange.message) shouldBe Right(())
        validator.validateViewChangeMessage(currentViewChange) shouldBe Right(())
      }

      def process(message: SignedMessage[NewView]): Seq[ProcessResult] = {
        val segment = createSegmentState()
        val results = assertLogs(
          segment.processEvent(PbftSignedNetworkMessage(message)),
          log => {
            log.level shouldBe INFO
            log.message should include("moving from view number 0 to 1")
          },
        )
        segment.currentView shouldBe nextView
        segment.isViewChangeInProgress shouldBe false
        results.map {
          case completed: ViewChangeCompleted =>
            completed.store.value.viewChangeMessage.toProtoV30 shouldBe legacySignedNewView.toProtoV30
            completed.copy(store = None)
          case CompletedBlock(certificate, tc) =>
            CompletedBlock(
              CommitCertificate
                .fromProtoV30(
                  ProtocolVersionValidation.AlwaysValidation,
                  BftOrdererLimitsView.default,
                  certificate.toProtoV30,
                )
                .value,
              tc,
            )
          case result => result
        }
      }

      val legacyResults = process(legacySignedNewView)
      val currentResults =
        process(
          SignedMessage.create(currentNewView, currentSignedPbftNetworkMessage.signature)(
            synchronizerProtocolVersion
          )
        )
      currentResults shouldBe legacyResults
      currentResults.collect { case SignPbftMessage(prepare: Prepare) => prepare.hash } shouldBe
        Seq(
          prepared.prePrepare.message.hash,
          legacySignedNewView.message.prePrepares(2).message.hash,
        )
      currentResults.collect { case CompletedBlock(certificate, _) =>
        certificate.toProtoV30
      } shouldBe Seq(committed.toProtoV30)
    }

    "complete the same blocks from legacy and sender-cleared retransmission response certificates" in {
      val sender = otherId1
      val legacyCertificates = slotNumbers.map { blockNumber =>
        val certificate = createCommitCertificate(blockNumber, ViewNumber.First, myId)
        val pp = certificate.prePrepare.message
        CommitCertificate(
          PrePrepare
            .create(
              pp.blockMetadata,
              pp.viewNumber,
              pp.block,
              pp.canonicalCommitSet,
              pp.from,
              Some(sender),
            )
            .fakeSign,
          certificate.commits.map { signed =>
            val commit = signed.message
            Commit
              .create(
                commit.blockMetadata,
                commit.viewNumber,
                commit.hash,
                commit.localTimestamp,
                commit.from,
                Some(sender),
              )
              .fakeSign
          },
        )
      }
      val legacyRetransmissionResponse = RetransmissionResponse(sender, legacyCertificates)
      val parsedRetransmissionResponse = RetransmissionResponse
        .fromProtoV30(
          ProtocolVersionValidation.AlwaysValidation,
          BftOrdererLimitsView.default,
          sender,
          legacyRetransmissionResponse.toProtoV30.message.retransmissionResponse.value,
        )
        .value
      parsedRetransmissionResponse should not be legacyRetransmissionResponse
      parsedRetransmissionResponse.from shouldBe sender
      parsedRetransmissionResponse.toProtoV30 shouldBe legacyRetransmissionResponse.toProtoV30
      parsedRetransmissionResponse.commitCertificates.foreach { certificate =>
        certificate.prePrepare.message.actualSender shouldBe None
        certificate.commits.foreach(_.message.actualSender shouldBe None)
      }

      def process(response: RetransmissionResponse): Seq[Seq[v30.CommitCertificate]] = {
        val segment = createSegmentState()
        val completed = response.commitCertificates.map { certificate =>
          val results = assertNoLogs(
            segment.processEvent(RetransmittedCommitCertificate(response.from, certificate))
          )
          results shouldBe Seq(CompletedBlock(certificate, traceContext))
          segment.confirmCompleteBlockStored(certificate.blockMetadata.blockNumber)
          results.collect { case CompletedBlock(cert, _) => cert.toProtoV30 }
        }
        segment.isSegmentComplete shouldBe true
        completed
      }

      process(parsedRetransmissionResponse) shouldBe process(legacyRetransmissionResponse)
    }

    "complete once all blocks are committed" in {
      val segmentState = createSegmentState()

      slotNumbers.foreach { blockNumber =>
        segmentState.isSegmentComplete shouldBe false
        segmentState.isBlockComplete(blockNumber) shouldBe false

        val prePrepare = createPrePrepare(blockNumber, ViewNumber.First, myId)
        val myPrepare = createPrepare(blockNumber, ViewNumber.First, myId, prePrepare.message.hash)
        val results = segmentState.processEvent(PbftSignedNetworkMessage(prePrepare))
        results shouldBe Seq(
          SendPbftMessage(prePrepare, Some(StorePrePrepare(prePrepare)), traceContext),
          SignPbftMessage(myPrepare.message),
        )
        segmentState.processEvent(prePrepare.message.stored)
        segmentState.processEvent(PbftSignedNetworkMessage(myPrepare)) shouldBe Seq(
          SendPbftMessage(myPrepare, None, traceContext)
        )
        otherIds.foreach { node =>
          val prepare = createPrepare(blockNumber, ViewNumber.First, node, prePrepare.message.hash)
          val commit = createCommit(blockNumber, ViewNumber.First, node, prePrepare.message.hash)
          segmentState.processEvent(PbftSignedNetworkMessage(prepare))
          segmentState.processEvent(PbftSignedNetworkMessage(commit))
        }
        segmentState.processEvent(
          PreparesStored(BlockMetadata.mk(epochInfo.number, blockNumber), ViewNumber.First)
        )
        segmentState.isBlockComplete(blockNumber) shouldBe false
        segmentState.confirmCompleteBlockStored(blockNumber)
        segmentState.isBlockComplete(blockNumber) shouldBe true
      }

      segmentState.isSegmentComplete shouldBe true
    }

    "validate received view-change and new-view messages before processing them" in {
      val segment = createSegmentState()
      val invalidBlockMetadata = BlockMetadata(epochInfo.number, BlockNumber(2L))
      val viewChange = ViewChange
        .create(
          invalidBlockMetadata,
          ViewNumber(ViewNumber.First + 1),
          Seq.empty,
          from = otherId1,
        )
        .fakeSign

      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChange)),
        log => {
          log.level shouldBe WARN
          log.message should include("received invalid PbftViewChangeMessage")
          log.message should include("the blockNumber 2 is not the first block in segment 0")
        },
      ) shouldBe empty
      segment.getViewChangeState shouldBe empty

      val newView = NewView
        .create(
          blockMetaData,
          ViewNumber(ViewNumber.First + 2),
          Seq.empty,
          Seq.empty,
          from = otherId1,
        )
        .fakeSign

      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(newView)),
        log => {
          log.level shouldBe WARN
          log.message should include("received invalid PbftViewChangeMessage")
          log.message should include("expected 3 view-change messages, but got 0")
        },
      ) shouldBe empty
      segment.getViewChangeState shouldBe empty
    }

    "compute round-robin leader rotation" in {

      val originalLeader = myId
      val originalLeaderIndex = allIds.indexOf(originalLeader)
      val farIntoTheFutureLeader = allIds((allIds.indexOf(originalLeader) + 50) % allIds.size)

      forAll(
        Table(
          ("View", "Expected Leader"),
          (ViewNumber.First, myId),
          (ViewNumber.First + 1, otherId1),
          (ViewNumber.First + 2, otherId2),
          (ViewNumber.First + 3, otherId3),
          (ViewNumber.First + 4, myId),
          (ViewNumber.First + 50, farIntoTheFutureLeader),
          (ViewNumber(Long.MaxValue), otherId3), // can handle overflow
        )
      ) { case (n, expectedLeader) =>
        computeLeaderOfView(ViewNumber(n), originalLeaderIndex, allIds) shouldBe expectedLeader
      }
    }

    "start view change via local timeout" in {
      val originalLeader = otherId1
      val segment = createSegmentState(originalLeader)
      segment.isViewChangeInProgress shouldBe false

      // Create and receive "local" timeout event
      val nextView = ViewNumber(ViewNumber.First + 1)
      val results = assertLogs(
        segment.processEvent(createTimeout(ViewNumber.First)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      val message = ViewChange
        .create(
          blockMetaData,
          nextView,
          Seq.empty,
          myId,
        )
        .fakeSign
      results should contain theSameElementsInOrderAs List(
        SignPbftMessage(message.message)
      )
      segment.isViewChangeInProgress shouldBe true
      segment.processEvent(
        PbftSignedNetworkMessage(message)
      ) should contain theSameElementsInOrderAs List(
        SendPbftMessage(
          message,
          store = Some(StoreViewChangeMessage(message)),
          traceContext,
        )
      )
    }

    "start view change via local timeout with only one node" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader, otherNodes = Seq.empty)

      // Create and receive "local" timeout event
      val nextView = ViewNumber(ViewNumber.First + 1)
      val viewChangeMessage = ViewChange
        .create(
          blockMetaData,
          nextView,
          Seq.empty,
          myId,
        )
        .fakeSign
      val prePrepares = Vector(
        createBottomPrePrepare(slotNumbers(0), nextView, myId),
        createBottomPrePrepare(slotNumbers(1), nextView, myId),
        createBottomPrePrepare(slotNumbers(2), nextView, myId),
      )
      val newViewMessage = NewView
        .create(
          blockMetaData,
          nextView,
          Seq(
            viewChangeMessage
          ),
          prePrepares,
          from = myId,
        )
        .fakeSign

      segment.isViewChangeInProgress shouldBe false

      assertLogs(
        segment.processEvent(createTimeout(ViewNumber.First)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      ) should contain theSameElementsInOrderAs List(
        SignPbftMessage(viewChangeMessage.message)
      )
      segment.isViewChangeInProgress shouldBe true

      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage))
      ) should contain theSameElementsInOrderAs List(
        SendPbftMessage(
          viewChangeMessage,
          store = Some(StoreViewChangeMessage(viewChangeMessage)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, nextView),
        SignPrePreparesForNewView(
          blockMetaData,
          ViewNumber(1),
          prePrepares.map(x => Left(x.message)),
        ),
      )
      segment.isViewChangeInProgress shouldBe true

      assertNoLogs(
        segment.processEvent(SignedPrePrepares(blockMetaData, ViewNumber(1), prePrepares))
      ) should contain theSameElementsInOrderAs List(
        SignPbftMessage(newViewMessage.message)
      )
      segment.isViewChangeInProgress shouldBe true

      val results = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(newViewMessage)))
      results.take(2) shouldBe List(
        SendPbftMessage(
          newViewMessage,
          store = Some(StoreViewChangeMessage(newViewMessage)),
          traceContext,
        ),
        ViewChangeCompleted(blockMetaData, nextView, store = None),
      )
      segment.isViewChangeInProgress shouldBe false

      // Below, each 3-tuple represents: SendPbft(Prepare), SendPbft(Commit), CompletedBlock
      results.drop(2) should matchPattern {
        case Seq(
              SignPbftMessage(_: Prepare),
              SignPbftMessage(_: Prepare),
              SignPbftMessage(_: Prepare),
            ) =>
      }

      prePrepares.foreach { pp =>
        val prepare =
          createPrepare(pp.message.blockMetadata.blockNumber, ViewNumber(1), myId, pp.message.hash)
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe empty
      }

      assertNoLogs(segment.processEvent(createNewViewStored(nextView))) should matchPattern {
        case Seq(
              SendPbftMessage(SignedMessage(_: Prepare, _), None, _),
              SignPbftMessage(_: Commit),
              SendPbftMessage(SignedMessage(_: Prepare, _), None, _),
              SignPbftMessage(_: Commit),
              SendPbftMessage(SignedMessage(_: Prepare, _), None, _),
              SignPbftMessage(_: Commit),
            ) =>
      }

      prePrepares.foreach { pp =>
        val prepare =
          createPrepare(pp.message.blockMetadata.blockNumber, ViewNumber(1), myId, pp.message.hash)
        val commit =
          createCommit(pp.message.blockMetadata.blockNumber, ViewNumber(1), myId, pp.message.hash)
        assertNoLogs(
          segment.processEvent(PbftSignedNetworkMessage(commit))
        ) should contain theSameElementsInOrderAs List(
          StorePreparesAndSendCommit(commit, Seq(prepare), traceContext)
        )
      }

      extractCompletedBlocks(
        assertNoLogs(segment.processEvent(createPreparesStored(slotNumbers(0), nextView)))
      ) shouldBe Seq(BlockMetadata.mk(EpochNumber.First, slotNumbers(0)))

      extractCompletedBlocks(
        assertNoLogs(segment.processEvent(createPreparesStored(slotNumbers(1), nextView)))
      ) shouldBe Seq(BlockMetadata.mk(EpochNumber.First, slotNumbers(1)))

      extractCompletedBlocks(
        assertNoLogs(segment.processEvent(createPreparesStored(slotNumbers(2), nextView)))
      ) shouldBe Seq(BlockMetadata.mk(EpochNumber.First, slotNumbers(2)))
    }

    "not duplicate completed block results after re-completing a block as part of a view change" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader, otherNodes = Seq.empty)

      segment.isViewChangeInProgress shouldBe false

      val view1 = ViewNumber.First
      val block1 = slotNumbers.head1
      val pp1 = createPrePrepare(block1, view1, from = myId)
      val myCommit = createCommit(block1, view1, from = myId, pp1.message.hash)

      // Complete slotNumbers.head1 in view; in a 1-node network, processing the PrePrepare produces
      // local Prepare, local Commit, and CompletedBlock processResults
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(pp1)))
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view1, from = myId, pp1.message.hash))
        )
      )
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(myCommit)))
      val _ = assertNoLogs(segment.processEvent(createPrePrepareStored(block1, view1)))
      val _ = assertNoLogs(segment.processEvent(createPreparesStored(block1, view1)))
      segment.confirmCompleteBlockStored(block1)
      segment.isBlockComplete(block1) shouldBe true

      // Create and receive "local" timeout event
      val nextView = ViewNumber(ViewNumber.First + 1)
      val commitCertificate = CommitCertificate(pp1, Seq(myCommit))
      val viewChangeMessage = ViewChange
        .create(
          blockMetaData,
          nextView,
          Seq(commitCertificate),
          myId,
        )
        .fakeSign
      val newViewMessage = NewView
        .create(
          blockMetaData,
          nextView,
          Seq(
            viewChangeMessage
          ),
          Vector(
            pp1,
            createBottomPrePrepare(slotNumbers(1), nextView, myId),
            createBottomPrePrepare(slotNumbers(2), nextView, myId),
          ),
          from = myId,
        )
        .fakeSign

      assertLogs(
        segment.processEvent(createTimeout(ViewNumber.First)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      ) shouldBe List(
        SignPbftMessage(viewChangeMessage.message)
      )

      assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage))) shouldBe List(
        SendPbftMessage(
          viewChangeMessage,
          store = Some(StoreViewChangeMessage(viewChangeMessage)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, nextView),
        SignPrePreparesForNewView(
          blockMetaData,
          nextView,
          Seq(
            Right(pp1),
            Left(createBottomPrePrepare(slotNumbers(1), nextView, myId).message),
            Left(createBottomPrePrepare(slotNumbers(2), nextView, myId).message),
          ),
        ),
      )

      assertNoLogs(
        segment.processEvent(
          SignedPrePrepares(
            blockMetaData,
            nextView,
            Seq(
              pp1,
              createBottomPrePrepare(slotNumbers(1), nextView, myId),
              createBottomPrePrepare(slotNumbers(2), nextView, myId),
            ),
          )
        )
      ) shouldBe List(
        SignPbftMessage(newViewMessage.message)
      )

      val prepare2 =
        createPrepare(
          slotNumbers(1),
          nextView,
          myId,
          createBottomPrePrepare(slotNumbers(1), nextView, myId).message.hash,
        )
      val prepare3 =
        createPrepare(
          slotNumbers(2),
          nextView,
          myId,
          createBottomPrePrepare(slotNumbers(2), nextView, myId).message.hash,
        )

      assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(newViewMessage))) shouldBe List(
        SendPbftMessage(
          newViewMessage,
          store = Some(StoreViewChangeMessage(newViewMessage)),
          traceContext,
        ),
        ViewChangeCompleted(blockMetaData, nextView, store = None),
        SignPbftMessage(prepare2.message),
        SignPbftMessage(prepare3.message),
      )

      // block1 is completing again now as part of a view change, but since it has completed previously
      // we do not return its completion again
      assertNoLogs(segment.processEvent(newViewMessage.message.stored)) shouldBe List()

      def canCompleteFromPrepare(prePrepare: SignedMessage[PrePrepare]) = {
        val blockNumber = prePrepare.message.blockMetadata.blockNumber
        val viewNumber = prePrepare.message.viewNumber
        val prepare = createPrepare(blockNumber, viewNumber, myId, prePrepare.message.hash)
        val commit = createCommit(blockNumber, viewNumber, myId, prePrepare.message.hash)

        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe List(
          SendPbftMessage(prepare, None, traceContext),
          SignPbftMessage(commit.message),
        )

        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(commit))) shouldBe List(
          StorePreparesAndSendCommit(commit, Seq(prepare), traceContext)
        )

        extractCompletedBlocks(
          assertNoLogs(segment.processEvent(createPreparesStored(blockNumber, viewNumber)))
        ) shouldBe Seq(BlockMetadata.mk(EpochNumber.First, blockNumber))
      }

      canCompleteFromPrepare(createBottomPrePrepare(slotNumbers(1), nextView, myId))
      canCompleteFromPrepare(createBottomPrePrepare(slotNumbers(2), nextView, myId))

      segment.isViewChangeInProgress shouldBe false
    }

    "a block with a commit certificate in a valid new-view should immediately be considered completed and early fetch prepare certificate" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      segment.isViewChangeInProgress shouldBe false

      val view1 = ViewNumber.First
      val view2 = ViewNumber(ViewNumber.First + 1)
      val view3 = ViewNumber(view2 + 1)
      val block1 = slotNumbers.head1

      val pp1 = createPrePrepare(block1, view1, from = otherId1)
      val commits = Seq(
        createCommit(block1, view1, from = otherId1, pp1.message.hash),
        createCommit(block1, view1, from = otherId2, pp1.message.hash),
        createCommit(block1, view1, from = otherId3, pp1.message.hash),
      )
      val commitCertificate = CommitCertificate(pp1, commits)

      assertLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(
            createBottomPrePrepare(block1, view2, otherId1, actualSender = Some(otherId1))
          )
        ),
        _.message should include("early PbftNormalCaseMessage"),
      ) shouldBe empty

      val pp2 = createPrePrepare(
        slotNumbers(1),
        view1,
        otherId1,
        block = OrderingBlock(
          Seq(
            createProofOfAvailability("batch", Seq(otherId1, otherId2, otherId3))
          )
        ),
        commitsForCommitSet = commits.toSet,
      )
      val preparesForPP2 = Seq(
        createPrepare(slotNumbers(1), view1, otherId1, pp2.message.hash),
        createPrepare(slotNumbers(1), view1, otherId2, pp2.message.hash),
        createPrepare(slotNumbers(1), view1, otherId3, pp2.message.hash),
      )
      val prepareCertificate = PrepareCertificate(pp2, preparesForPP2)
      val bottomPP3 = createBottomPrePrepare(slotNumbers(2), view2, otherId1)

      // this view change message from another node contains a commit certificate for block1
      // which is included in the new-view message
      val viewChangeMessage = ViewChange
        .create(
          blockMetaData,
          view2,
          Seq[ConsensusCertificate](commitCertificate, prepareCertificate),
          otherId1,
        )
        .fakeSign
      val newViewMessage = NewView
        .create(
          blockMetaData,
          view2,
          Seq(
            viewChangeMessage,
            createViewChange(view2, otherId2),
            createViewChange(view2, otherId3),
          ),
          Vector(
            pp1,
            pp2,
            bottomPP3,
          ),
          from = otherId1,
        )
        .fakeSign

      val results = assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(newViewMessage)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      segment.isViewChangeInProgress shouldBe false
      segment.currentView shouldBe view2

      segment.confirmCompleteBlockStored(block1)

      results should contain theSameElementsInOrderAs List(
        ViewChangeCompleted(
          blockMetaData,
          view2,
          store = Some(StoreViewChangeMessage(newViewMessage)),
        ),
        // as a result of processing the new-view that contains a commit certificate for block1,
        // block one gets completed as see in the presence of the result below and the absence of prepares for it
        CompletedBlock(CommitCertificate(pp1, commits), traceContext),
        // as a result of processing the new-view that contains a prepare certificate for block2,
        // block two gets signed our prepare and early fetched
        SignPbftMessage(
          createPrepare(slotNumbers(1), view2, myId, pp2.message.hash).message
        ),
        EarlyFetchPrePrepare(pp2),
        SignPbftMessage(
          createPrepare(slotNumbers(2), view2, myId, bottomPP3.message.hash).message
        ),
      )

      // in the case of a timeout in the new view, this node will propagate the commit certificate
      val results2 = segment.processEvent(createTimeout(view2))
      val myViewChangeMessage = ViewChange
        .create(
          blockMetaData,
          view3,
          Seq(commitCertificate),
          myId,
        )
        .fakeSign
      results2 shouldBe List(
        SignPbftMessage(
          myViewChangeMessage.message
        )
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(myViewChangeMessage))
      ) shouldBe List(
        SendPbftMessage(
          myViewChangeMessage,
          store = Some(StoreViewChangeMessage(myViewChangeMessage)),
          traceContext,
        )
      )
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe view3

    }

    "start view change via receiving f+1 view change messages from nodes" in {
      val originalLeader = otherId1
      val segment =
        createSegmentState(originalLeader)

      segment.isViewChangeInProgress shouldBe false

      // Create and receive f+1 view change messages from nodes
      val nextView = ViewNumber(ViewNumber.First + 1)
      def viewChangeMessage(from: BftNodeId = otherId2) =
        createViewChange(nextView, from = from, originalLeader, Seq.empty)
      val results1 =
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage())))
      results1 shouldBe empty

      val results2 = assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage(from = otherId3))),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      val viewChangeMessage2 = ViewChange
        .create(
          blockMetaData,
          nextView,
          Seq.empty,
          from = myId,
        )
        .fakeSign
      results2 should contain theSameElementsInOrderAs List(
        SignPbftMessage(
          viewChangeMessage2.message
        )
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage2))
      ) should contain theSameElementsInOrderAs List(
        SendPbftMessage(
          viewChangeMessage2,
          store = Some(StoreViewChangeMessage(viewChangeMessage2)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, nextView),
      )

      // The local node should be waiting for a NewView from the next leader (otherNode2)
      segment.isViewChangeInProgress shouldBe true
    }

    "complete view change when serving as the next leader" in {
      val originalLeader = otherId3
      val segment = createSegmentState(originalLeader)

      val nextView = ViewNumber(ViewNumber.First + 1)
      val botBlock0 = createBottomPrePrepare(slotNumbers(0), nextView, myId)
      val botBlock1 = createBottomPrePrepare(slotNumbers(1), nextView, myId)
      val botBlock2 = createBottomPrePrepare(slotNumbers(2), nextView, myId)

      def viewChangeMessage(from: BftNodeId = otherId1) =
        createViewChange(nextView, from = from, originalLeader, Seq.empty)

      segment.isViewChangeInProgress shouldBe false

      // Create and receive f+1 view change messages from nodes
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage()))
      ) shouldBe empty

      val results = assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage(from = otherId2))),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      val myViewChangeMessage = ViewChange
        .create(
          blockMetaData,
          nextView,
          Seq.empty,
          from = myId,
        )
        .fakeSign
      val newViewMessage = NewView
        .create(
          blockMetaData,
          nextView,
          Seq(
            viewChangeMessage(),
            viewChangeMessage(from = otherId2),
            viewChangeMessage(from = myId),
          ),
          Vector(botBlock0, botBlock1, botBlock2),
          from = myId,
        )
        .fakeSign
      results shouldBe List(
        SignPbftMessage(myViewChangeMessage.message)
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(myViewChangeMessage))
      ) shouldBe List(
        SendPbftMessage(
          myViewChangeMessage,
          store = Some(StoreViewChangeMessage(myViewChangeMessage)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, nextView),
        SignPrePreparesForNewView(
          blockMetaData,
          nextView,
          Seq(botBlock0.message, botBlock1.message, botBlock2.message).map(Left(_)),
        ),
      )
      assertNoLogs(
        segment.processEvent(
          SignedPrePrepares(blockMetaData, nextView, Seq(botBlock0, botBlock1, botBlock2))
        )
      ) shouldBe List(
        SignPbftMessage(newViewMessage.message)
      )
      assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(newViewMessage))) shouldBe List(
        SendPbftMessage(
          newViewMessage,
          store = Some(StoreViewChangeMessage(newViewMessage)),
          traceContext,
        ),
        ViewChangeCompleted(blockMetaData, nextView, store = None),
        SignPbftMessage(
          createPrepare(slotNumbers(0), nextView, myId, botBlock0.message.hash).message
        ),
        SignPbftMessage(
          createPrepare(slotNumbers(1), nextView, myId, botBlock1.message.hash).message
        ),
        SignPbftMessage(
          createPrepare(slotNumbers(2), nextView, myId, botBlock2.message.hash).message
        ),
      )

      // The local node should have completed the view change by sending a NewView after collecting enough ViewChanges
      // In this case, f+1 ViewChange from nodes plus the locally created ViewChange
      segment.isViewChangeInProgress shouldBe false
      segment.currentView shouldBe nextView
    }

    "jump ahead by multiple views when receiving f+1 view change messages" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      // Jump ahead from view=ViewNumber.First to view=5 once f+1 view change messages are received
      // This also verifies we can go from no active view change to active one w/ jump ahead
      val futureView = ViewNumber(5L)
      def viewChangeMessage5(from: BftNodeId = otherId1) =
        createViewChange(futureView, from = from, originalLeader, Seq.empty)
      val results1 =
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage5())))
      results1 shouldBe empty
      segment.isViewChangeInProgress shouldBe false

      val results2 =
        assertLogs(
          segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage5(from = otherId2))),
          log => {
            log.level shouldBe INFO
            log.message should include("starting at block number 0 moving from view number 0 to 5")
          },
        )
      val myViewChangeMessage5 = ViewChange
        .create(
          blockMetaData,
          futureView,
          Seq.empty,
          from = myId,
        )
        .fakeSign
      results2 shouldBe List(
        SignPbftMessage(myViewChangeMessage5.message)
      )
      segment.processEvent(
        PbftSignedNetworkMessage(myViewChangeMessage5)
      ) should contain theSameElementsInOrderAs List(
        SendPbftMessage(
          myViewChangeMessage5,
          store = Some(StoreViewChangeMessage(myViewChangeMessage5)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, futureView),
      )
      segment.currentView shouldBe futureView
      segment.isViewChangeInProgress shouldBe true
      segment.isSegmentComplete shouldBe false
      segment.isBlockComplete(slotNumbers.head1) shouldBe false

      // Jump ahead from view=5 to even further view=21, while view change to 5 is still in progress and
      // the node receives f+1 view change messages from the future view (21)
      val evenFurtherView = ViewNumber(21L)
      def viewChangeMessage21(from: BftNodeId = otherId1) =
        createViewChange(evenFurtherView, from = from, originalLeader, Seq.empty)
      val results3 =
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage21())))
      results3 shouldBe empty

      val results4 =
        assertLogs(
          segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage21(from = otherId2))),
          log => {
            log.level shouldBe INFO
            log.message should include("starting at block number 0 moving from view number 5 to 21")
          },
        )
      val myViewChangeMessageEvenFurther = ViewChange
        .create(
          blockMetaData,
          evenFurtherView,
          Seq.empty,
          from = myId,
        )
        .fakeSign
      results4 shouldBe List(
        SignPbftMessage(myViewChangeMessageEvenFurther.message)
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(myViewChangeMessageEvenFurther))
      ) should contain theSameElementsInOrderAs List(
        SendPbftMessage(
          myViewChangeMessageEvenFurther,
          store = Some(StoreViewChangeMessage(myViewChangeMessageEvenFurther)),
          traceContext,
        ),
        ViewChangeStartNestedTimer(blockMetaData, evenFurtherView),
      )
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe evenFurtherView
      segment.isSegmentComplete shouldBe false
      segment.isBlockComplete(slotNumbers.head1) shouldBe false
    }

    "reject view change messages outside of the view numbers window" in {
      val originalLeader = myId
      val segment = createSegmentState(
        originalLeader,
        getViewChangeWindowSize = _ => NonNegativeInt.tryCreate(1),
      )

      // Discard view change messages outside of the view numbers window while not in view change
      val view3 = ViewNumber(3L)
      segment.processEvent(
        PbftSignedNetworkMessage(
          createViewChange(view3, from = otherId1, originalLeader, Seq.empty)
        )
      )
      segment.getViewChangeState.get(view3) shouldBe None

      // Enter view change
      val view1 = ViewNumber(1L)
      def viewChangeMessage1(from: BftNodeId = otherId1) =
        createViewChange(view1, from = from, originalLeader, Seq.empty)
      segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage1())).discard
      segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage1(from = otherId2))).discard
      segment.isViewChangeInProgress shouldBe true

      // Discard view change messages outside of the view numbers window during a view change
      segment.processEvent(
        PbftSignedNetworkMessage(
          createViewChange(view3, from = otherId1, originalLeader, Seq.empty)
        )
      )
      segment.getViewChangeState.get(view3) shouldBe None
    }

    "reject a NewView with an invalid bottom canonical commit set before storage" in {
      val segment = createSegmentState()
      val nextView = ViewNumber(1)
      val invalidBlock = slotNumbers(1)
      val invalidPrePrepare = PrePrepare
        .create(
          BlockMetadata(epochInfo.number, invalidBlock),
          nextView,
          OrderingBlock.empty,
          CanonicalCommitSet(
            Set(createCommit(invalidBlock, 0, otherId1, createPrePrepare(0, 0, myId).message.hash))
          ),
          otherId1,
        )
        .fakeSign
      val prePrepares = slotNumbers.map { block =>
        if (block == invalidBlock) invalidPrePrepare
        else createBottomPrePrepare(block, nextView, otherId1)
      }
      val viewChanges = Seq(myId, otherId1, otherId2).map { node =>
        createViewChange(nextView, node)
      }
      val newView = createNewView(nextView, otherId1, viewChanges, prePrepares)

      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(newView)),
        log => {
          log.level shouldBe WARN
          log.message should include("received invalid PbftViewChangeMessage")
          log.message should include("canonical commit set")
        },
      ) shouldBe empty
      segment.currentView shouldBe ViewNumber.First
      segment.getViewChangeState.get(nextView) shouldBe None

      val previousBlockHash = createPrePrepare(slotNumbers.head1, 0, myId).message.hash
      val validPrePrepare = PrePrepare
        .create(
          BlockMetadata(epochInfo.number, invalidBlock),
          nextView,
          OrderingBlock.empty,
          CanonicalCommitSet(
            Seq(myId, otherId1, otherId2)
              .map(node => createCommit(slotNumbers.head1, 0, node, previousBlockHash))
              .toSet
          ),
          otherId1,
        )
        .fakeSign
      val validNewView = createNewView(
        nextView,
        otherId1,
        viewChanges,
        prePrepares.map(pp =>
          if (pp.message.blockMetadata.blockNumber == invalidBlock) validPrePrepare else pp
        ),
      )
      val results = assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(validNewView)),
        _.message should include("moving from view number 0 to 1"),
      )
      results should contain(
        ViewChangeCompleted(blockMetaData, nextView, Some(StoreViewChangeMessage(validNewView)))
      )
    }

    "ignore NewView storage for a block whose certified pre-prepare was rejected" in {
      val segment = createSegmentState()
      val nextView = ViewNumber(1)
      val invalidBlock = slotNumbers(1)
      val invalidPrePrepare = PrePrepare
        .create(
          BlockMetadata(epochInfo.number, invalidBlock),
          ViewNumber.First,
          OrderingBlock.empty,
          CanonicalCommitSet(
            Set(createCommit(invalidBlock, 0, otherId1, createPrePrepare(0, 0, myId).message.hash))
          ),
          myId,
        )
        .fakeSign
      val certificate = PrepareCertificate(
        invalidPrePrepare,
        Seq(myId, otherId1, otherId2).map(node =>
          createPrepare(invalidBlock, 0, node, invalidPrePrepare.message.hash)
        ),
      )
      val viewChanges = Seq(myId, otherId1, otherId2).map { node =>
        ViewChange.create(blockMetaData, nextView, Seq(certificate), node).fakeSign
      }
      val prePrepares = slotNumbers.map { block =>
        if (block == invalidBlock) invalidPrePrepare
        else createBottomPrePrepare(block, nextView, otherId1)
      }
      val newView = createNewView(nextView, otherId1, viewChanges, prePrepares)
      val results = assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(newView)),
        _.message should include("moving from view number 0 to 1"),
        _.message should include("PrePrepare validation failed"),
      )
      val accepted = prePrepares.filterNot(_.message.blockMetadata.blockNumber == invalidBlock)
      results shouldBe Seq(
        ViewChangeCompleted(blockMetaData, nextView, Some(StoreViewChangeMessage(newView)))
      ) ++ accepted.map(pp =>
        SignPbftMessage(
          createPrepare(
            pp.message.blockMetadata.blockNumber,
            nextView,
            myId,
            pp.message.hash,
          ).message
        )
      )
      val prepares = accepted.map(pp =>
        createPrepare(pp.message.blockMetadata.blockNumber, nextView, myId, pp.message.hash)
      )
      prepares.foreach(prepare =>
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe empty
      )
      assertNoLogs(segment.processEvent(createNewViewStored(nextView))) shouldBe
        prepares.map(prepare => SendPbftMessage(prepare, None, traceContext))
    }

    "use the NewView proposal instead of a conflicting queued PrePrepare" in {
      // A and B denote two distinct PrePrepare proposals for the same epoch and block number:
      //
      //  A = conflictingPrePrepare, injected early by the target-view leader;
      //  B = selectedPrePrepare, selected by the NewView's prior-view Prepare certificate.
      //
      //  Exercise both ways a proposal can arrive before its NewView: while still in the old view,
      //  or after a timeout has started the target view's view change. Repeat each schedule through
      //  both queues, since network delivery and replay from storage must obey the same invariant.
      forAll(
        Table(
          ("viewChangeStarted", "rehydrated"),
          (false, false),
          (true, false),
          (false, true),
          (true, true),
        )
      ) { (viewChangeStarted, rehydrated) =>
        val segment = createSegmentState(originalLeader = myId)
        val blockNumber = slotNumbers.head1

        // B has a Prepare certificate from the preceding view. The NewView evidence therefore
        //  requires this exact PrePrepare to be carried forward,
        //  including its original view/leader.
        val certificate = createPrepareCertificate(blockNumber, ViewNumber.First, myId)
        val selectedPrePrepare = certificate.prePrepare

        // The Byzantine target-view leader sends A before sending the valid NewView selecting B.
        //  Both helpers use empty ordering blocks, but the different view/leader makes their hashes
        //  distinct.
        val nextView = ViewNumber(ViewNumber.First + 1)
        val conflictingPrePrepare = createBottomPrePrepare(
          blockNumber,
          nextView,
          otherId1,
          actualSender = Some(otherId1),
        )
        conflictingPrePrepare.message.hash should not be selectedPrePrepare.message.hash

        // Without this timeout, A is queued as a future-view message. With it, A is queued because
        //  the target view is active but its view change has not yet completed.
        if (viewChangeStarted)
          assertLogs(
            segment.processEvent(createTimeout(ViewNumber.First)),
            _.message should include("moving from view number 0 to 1"),
          )

        val earlyMessage = PbftSignedNetworkMessage(conflictingPrePrepare)
        // Neither arrival path may produce a vote yet. The attack occurs when completing the
        //  view change later drains this queue, not when the early proposal is initially received.
        if (rehydrated)
          assertLogs(
            segment.processEvent(earlyMessage, rehydrated = true),
            _.message should include("received rehydrated PbftNormalCaseMessage"),
          ) shouldBe empty
        else
          assertLogs(
            segment.processEvent(earlyMessage),
            _.message should include("early PbftNormalCaseMessage"),
          ) shouldBe empty

        // Supply a complete, valid NewView: a strong quorum of view changes carries B's Prepare
        //  certificate, while the other segment slots have no certificates
        //  and use bottom proposals.
        val prePrepares = selectedPrePrepare +: slotNumbers.tail1.map { slot =>
          createBottomPrePrepare(slot, nextView, otherId1, actualSender = Some(otherId1))
        }
        val newView = createNewView(
          nextView,
          otherId1,
          Seq(myId, otherId1, otherId2).map { node =>
            ViewChange.create(blockMetaData, nextView, Seq(certificate), node).fakeSign
          },
          prePrepares,
          actualSender = Some(otherId1),
        )

        // Starting the view change here may log at INFO; an already-started view change does not.
        //  With no expected log entries, assertWarns rejects any WARN or ERROR while allowing INFO
        //  and DEBUG. No warning is expected for the valid NewView; check its exact actions below.
        val results = assertWarns(segment.processEvent(PbftSignedNetworkMessage(newView)))
        val localPrepares = prePrepares.map { pp =>
          createPrepare(pp.message.blockMetadata.blockNumber, nextView, myId, pp.message.hash)
        }

        // This is the primary assertion: the local node must sign for B, never A.
        results shouldBe Seq(
          ViewChangeCompleted(blockMetaData, nextView, Some(StoreViewChangeMessage(newView)))
        ) ++ localPrepares.map(prepare => SignPbftMessage(prepare.message))

        // Simulate the asynchronous signing callbacks. Signing is allowed before storage, but
        //  broadcasting these Prepares must wait until the authoritative NewView has been
        //  persisted.
        localPrepares.foreach { prepare =>
          assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe empty
        }
        assertNoLogs(segment.processEvent(createNewViewStored(nextView))) shouldBe
          localPrepares.map(prepare => SendPbftMessage(prepare, None, traceContext))

        // Continue consensus on B to show that rejecting the injected proposal preserves progress.
        //  The local Prepare plus two peer Prepares form a strong quorum in this four-node
        //  topology.
        val hash = selectedPrePrepare.message.hash
        val otherPrepares = Seq(otherId1, otherId2).map { node =>
          createPrepare(blockNumber, nextView, node, hash)
        }
        assertNoLogs(
          segment.processEvent(PbftSignedNetworkMessage(otherPrepares.head))
        ) shouldBe empty
        val commit = createCommit(blockNumber, nextView, myId, hash)
        assertNoLogs(
          segment.processEvent(PbftSignedNetworkMessage(otherPrepares(1)))
        ) shouldBe Seq(SignPbftMessage(commit.message))

        // Feed back the signed local Commit. Its send action persists the Prepare quorum first;
        //  explicitly acknowledge that storage before allowing the block to finish.
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(commit))) shouldBe Seq(
          StorePreparesAndSendCommit(
            commit,
            (localPrepares.take(1) ++ otherPrepares).sortBy(_.from),
            traceContext,
          )
        )
        assertNoLogs(
          segment.processEvent(createPreparesStored(blockNumber, nextView))
        ) shouldBe empty

        // Two matching peer Commits complete the strong quorum. Assert the exact completed
        //  certificate, not just completion, so a block containing A cannot satisfy the test.
        val otherCommits = Seq(otherId1, otherId2).map { node =>
          createCommit(blockNumber, nextView, node, hash)
        }
        assertNoLogs(
          segment.processEvent(PbftSignedNetworkMessage(otherCommits.head))
        ) shouldBe empty
        assertNoLogs(
          segment.processEvent(PbftSignedNetworkMessage(otherCommits(1)))
        ) shouldBe Seq(
          CompletedBlock(
            CommitCertificate(selectedPrePrepare, (commit +: otherCommits).sortBy(_.from)),
            traceContext,
          )
        )

        // Completion becomes externally visible only after the resulting certificate is stored.
        segment.confirmCompleteBlockStored(blockNumber)
        segment.isBlockComplete(blockNumber) shouldBe true
      }
    }

    "replay previously early messages once a view change completes" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      val nextView = ViewNumber(ViewNumber.First + 1)
      segment.futureQueueSize shouldBe 0

      // Create and receive f+1 view change messages from nodes
      def viewChangeMessage(from: BftNodeId = otherId2) =
        createViewChange(
          nextView,
          from,
          originalLeader,
          Seq.empty,
          actualSender = if (from == myId) None else Some(from),
        )
      assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage())))
      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage(from = otherId3))),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )

      // Create new view message for later, but don't process yet
      val ppBottom1 = createBottomPrePrepare(
        slotNumbers(0),
        nextView,
        from = otherId1,
        actualSender = Some(otherId1),
      )
      val ppBottom2 = createBottomPrePrepare(
        slotNumbers(1),
        nextView,
        from = otherId1,
        actualSender = Some(otherId1),
      )
      val ppBottom3 = createBottomPrePrepare(
        slotNumbers(2),
        nextView,
        from = otherId1,
        actualSender = Some(otherId1),
      )
      val newView = createNewView(
        nextView,
        otherId1,
        Seq(
          viewChangeMessage(from = myId),
          viewChangeMessage(from = otherId3),
          viewChangeMessage(from = otherId2),
        ),
        Seq(ppBottom1, ppBottom2, ppBottom3),
        actualSender = Some(otherId1),
      )
      segment.isViewChangeInProgress shouldBe true

      // Simulate receiving early Prepare messages (for nextView) before receiving the new view message
      def prepare1(from: BftNodeId = myId) =
        createPrepare(
          slotNumbers(0),
          nextView,
          from = from,
          ppBottom1.message.hash,
          actualSender = if (from == myId) None else Some(from),
        )
      val prepare2 = createPrepare(
        slotNumbers(1),
        nextView,
        from = myId,
        ppBottom2.message.hash,
        actualSender = None,
      )
      val prepare3 = createPrepare(
        slotNumbers(2),
        nextView,
        from = myId,
        ppBottom3.message.hash,
        actualSender = None,
      )
      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(prepare1(from = otherId1))),
        log => {
          log.level shouldBe INFO
          log.message should include("early PbftNormalCaseMessage")
        },
      )
      segment.futureQueueSize shouldBe 1

      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(prepare1(from = otherId2))),
        log => {
          log.level shouldBe INFO
          log.message should include("early PbftNormalCaseMessage")
        },
      )
      segment.futureQueueSize shouldBe 2

      // Simulate receiving an early message from an even more future view
      val prepareFuture =
        createPrepare(
          slotNumbers(1),
          nextView + 1,
          from = otherId2,
          ppBottom2.message.hash,
          actualSender = Some(otherId2),
        )
      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(prepareFuture)),
        log => {
          log.level shouldBe INFO
          log.message should include("early PbftNormalCaseMessage")
        },
      )
      segment.futureQueueSize shouldBe 3
      segment.isViewChangeInProgress shouldBe true

      Seq(otherId1, otherId2).foreach { node =>
        assertLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              Commit
                .create(
                  blockMetaData,
                  nextView,
                  ppBottom1.message.hash,
                  CantonTimestamp.Epoch,
                  node,
                  actualSender = Some(node),
                )
                .fakeSign
            )
          ),
          _.message should include("early PbftNormalCaseMessage"),
        ) shouldBe empty
      }
      segment.futureQueueSize shouldBe 5

      // Completing the view change replays current-view votes, leaving the later-view prepare queued.
      val results = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(newView)))
      results should contain theSameElementsInOrderAs List(
        ViewChangeCompleted(blockMetaData, nextView, store = Some(StoreViewChangeMessage(newView))),
        SignPbftMessage(prepare1().message),
        SignPbftMessage(prepare2.message),
        SignPbftMessage(prepare3.message),
      )

      assertNoLogs(segment.processEvent(createNewViewStored(nextView))) shouldBe empty

      val commit = Commit
        .create(
          blockMetaData,
          nextView,
          prepare1().message.hash,
          CantonTimestamp.Epoch,
          from = myId,
        )
      assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare1()))) shouldBe List(
        SendPbftMessage(prepare1(), None, traceContext),
        SignPbftMessage(commit),
      )
      Seq(prepare2, prepare3).foreach { prepare =>
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe List(
          SendPbftMessage(prepare, None, traceContext)
        )
      }

      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(commit.fakeSign))
      ) should contain only StorePreparesAndSendCommit(
        commit.fakeSign,
        Seq(prepare1(), prepare1(from = otherId1), prepare1(from = otherId2))
          .sortBy(_.from),
        traceContext,
      )

      val completed = assertNoLogs(
        segment.processEvent(createPreparesStored(slotNumbers.head1, nextView))
      )
      extractCompletedBlocks(completed) shouldBe Seq(blockMetaData)
      segment.confirmCompleteBlockStored(slotNumbers.head1)
      segment.isBlockComplete(slotNumbers.head1) shouldBe true

      segment.isViewChangeInProgress shouldBe false
      segment.currentView shouldBe nextView
      segment.futureQueueSize shouldBe 1
    }

    "enforce per-node byte limit in the future view queue" in {
      val nextView = ViewNumber(ViewNumber.First + 1)
      val block1 = slotNumbers.head1
      val block2 = slotNumbers(1)
      val hash1 = createBottomPrePrepare(block1, nextView, from = otherId1).message.hash
      val hash2 = createBottomPrePrepare(block2, nextView, from = otherId1).message.hash
      val firstMessage =
        createPrepare(block1, nextView, from = otherId1, hash1, actualSender = Some(otherId1))

      // Set the per-sender byte budget to exactly the first message's serialized size. The next
      //  message from the same sender should therefore exceed the budget.
      val perNodeByteLimit = PositiveInt.tryCreate(firstMessage.toByteString.size())
      val segment = createSegmentState(
        config = BftBlockOrdererConfig(
          consensusQueueMaxTotalItemSizePerNodeQuota = Some(perNodeByteLimit)
        )
      )

      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(firstMessage)),
        _.message should include("early PbftNormalCaseMessage"),
      ) shouldBe empty
      segment.futureQueueSize shouldBe 1

      // The second message is also from otherId1, so it cannot exceed the same per-node byte
      //  budget.
      val secondMessage =
        createPrepare(block2, nextView, from = otherId1, hash2, actualSender = Some(otherId1))
      assertLogs(
        segment.processEvent(PbftSignedNetworkMessage(secondMessage)),
        _.message should include("early PbftNormalCaseMessage"),
      ) shouldBe empty
      segment.futureQueueSize shouldBe 1
    }

    "perform nested view change when local timeout expires during view change" in {
      val originalLeader = myId
      val originalLeaderIndex = allIds.indexOf(originalLeader)
      val segment = createSegmentState(originalLeader)

      val firstView = ViewNumber.First
      val secondView = ViewNumber(firstView + 1)
      val thirdView = ViewNumber(secondView + 1)

      // Initial view change due to local timeout; move from firstView to secondView
      var results = assertLogs(
        segment.processEvent(createTimeout(firstView)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      val viewChangeFromTimeout = ViewChange
        .create(
          blockMetaData,
          secondView,
          Seq.empty,
          myId,
        )
        .fakeSign
      results should contain theSameElementsInOrderAs List(
        SignPbftMessage(viewChangeFromTimeout.message)
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeFromTimeout))
      ) shouldBe List(
        SendPbftMessage(
          viewChangeFromTimeout,
          store = Some(StoreViewChangeMessage(viewChangeFromTimeout)),
          traceContext,
        )
      )
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe secondView

      // Simulate nested view change:
      // - process 2f+1 total view change message for secondView
      results = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(
            createViewChange(secondView, otherId1, originalLeader, Seq.empty)
          )
        )
      )
      results shouldBe empty
      results = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(
            createViewChange(secondView, otherId2, originalLeader, Seq.empty)
          )
        )
      )
      results should contain theSameElementsInOrderAs List(
        ViewChangeStartNestedTimer(blockMetaData, secondView)
      )
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe secondView

      // - then process local timeout of secondView to move to thirdView
      results = assertLogs(
        segment.processEvent(createTimeout(secondView, nested = true)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 1 to 2")
        },
      )
      val viewChangeFromNewTimeout = ViewChange
        .create(
          blockMetaData,
          thirdView,
          Seq.empty,
          myId,
        )
        .fakeSign
      results should contain theSameElementsInOrderAs List(
        SignPbftMessage(viewChangeFromNewTimeout.message)
      )
      assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeFromNewTimeout))
      ) shouldBe List(
        SendPbftMessage(
          viewChangeFromNewTimeout,
          store = Some(StoreViewChangeMessage(viewChangeFromNewTimeout)),
          traceContext,
        )
      )
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe thirdView
      segment.isSegmentComplete shouldBe false
      segment.isBlockComplete(slotNumbers(0)) shouldBe false

      // Verify the latter view change (view = thirdView) can complete
      val thirdViewLeader = computeLeaderOfView(thirdView, originalLeaderIndex, allIds)
      def viewChangeMessage(from: BftNodeId = otherId1) =
        createViewChange(thirdView, from = from, originalLeader, Seq.empty)
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage())))
      segment.processEvent(PbftSignedNetworkMessage(viewChangeMessage(from = otherId2)))
      val bottomBlocks: Seq[SignedMessage[PrePrepare]] = Seq(
        createBottomPrePrepare(slotNumbers(0), thirdView, thirdViewLeader),
        createBottomPrePrepare(slotNumbers(1), thirdView, thirdViewLeader),
        createBottomPrePrepare(slotNumbers(2), thirdView, thirdViewLeader),
      )
      val newView = createNewView(
        thirdView,
        thirdViewLeader,
        Seq(
          viewChangeMessage(from = myId),
          viewChangeMessage(),
          viewChangeMessage(from = otherId2),
        ),
        bottomBlocks,
      )
      val myPrepares = slotNumbers.zipWithIndex.map { case (blockNumber, idx) =>
        createPrepare(blockNumber, thirdView, myId, bottomBlocks(idx).message.hash)
      }.toList
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(newView))) shouldBe (
        ViewChangeCompleted(
          blockMetaData,
          thirdView,
          Some(StoreViewChangeMessage(newView)),
        ) +: myPrepares.map(x => SignPbftMessage(x.message))
      )
      val _ = assertNoLogs(segment.processEvent(createNewViewStored(thirdView))) shouldBe List()

      // sign our prepares
      myPrepares.foreach { prepare =>
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare))) shouldBe List(
          SendPbftMessage(prepare, None, traceContext)
        )
      }

      // For each slot, finish receiving prepares and commits, and confirm DB storage to complete block
      slotNumbers.zipWithIndex.foreach { case (blockNumber, idx) =>
        val _ = assertNoLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              createPrepare(blockNumber, thirdView, otherId1, bottomBlocks(idx).message.hash)
            )
          )
        )
        val myCommit = createCommit(blockNumber, thirdView, myId, bottomBlocks(idx).message.hash)
        val _ = assertNoLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              createPrepare(blockNumber, thirdView, thirdViewLeader, bottomBlocks(idx).message.hash)
            )
          )
        ) shouldBe List(
          SignPbftMessage(myCommit.message)
        )
        val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(myCommit)))
        val _ = assertNoLogs(segment.processEvent(createPreparesStored(blockNumber, thirdView)))
        val _ = assertNoLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              createCommit(blockNumber, thirdView, otherId1, bottomBlocks(idx).message.hash)
            )
          )
        )
        val _ = assertNoLogs(
          segment
            .processEvent(
              PbftSignedNetworkMessage(
                createCommit(
                  blockNumber,
                  thirdView,
                  thirdViewLeader,
                  bottomBlocks(idx).message.hash,
                )
              )
            )
        )

        segment.confirmCompleteBlockStored(blockNumber)
        segment.isBlockComplete(blockNumber) shouldBe true
      }

      segment.isSegmentComplete shouldBe true
      segment.currentView shouldBe thirdView
      segment.isViewChangeInProgress shouldBe false
    }

    "start and complete several simulated view changes" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      val view1 = ViewNumber.First
      val view2 = ViewNumber(view1 + 1)
      val view3 = ViewNumber(view2 + 1)

      val block1 = slotNumbers(0)
      val block2 = slotNumbers(1)
      val block3 = slotNumbers(2)

      val pp1 = createPrePrepare(block1, view1, from = myId)
      val ppBottom2 = createBottomPrePrepare(block2, view2, from = otherId1)
      val ppBottom3 = createBottomPrePrepare(block3, view2, from = otherId1)

      // Complete slotNumbers(0) in view1
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(pp1))) should contain(
        SignPbftMessage(createPrepare(block1, view1, myId, pp1.message.hash).message)
      )
      val _ = assertNoLogs(
        segment.processEvent(createPrePrepareStored(block1, view1))
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view1, myId, pp1.message.hash))
        )
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view1, otherId1, pp1.message.hash))
        )
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view1, otherId2, pp1.message.hash))
        )
      ) should contain(
        SignPbftMessage(createCommit(block1, view1, myId, pp1.message.hash).message)
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createCommit(block1, view1, myId, pp1.message.hash))
        )
      )
      val _ = assertNoLogs(segment.processEvent(createPreparesStored(block1, view1)))
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createCommit(block1, view1, otherId1, pp1.message.hash))
        )
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createCommit(block1, view1, otherId2, pp1.message.hash))
        )
      )
      segment.confirmCompleteBlockStored(block1)
      segment.isBlockComplete(block1) shouldBe true

      // Simulate a local timeout via PbftTimeout event
      var results = assertLogs(
        segment.processEvent(createTimeout(view1)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )
      val commitCertificate = CommitCertificate(
        pp1,
        Seq(
          createCommit(block1, view1, otherId1, pp1.message.hash),
          createCommit(block1, view1, otherId2, pp1.message.hash),
          createCommit(block1, view1, myId, pp1.message.hash),
        ),
      )
      inside(results) { case Seq(SignPbftMessage(vc: ViewChange)) =>
        vc.consensusCerts should have size 1
        vc.consensusCerts.head shouldBe commitCertificate
      }
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe view2
      // Note: we test that isBlockComplete and isSegmentComplete still function even with a view change in progress
      //   for the segment, as this is a likely scenario to occur in practice; the IssConsensus module is unaware of
      //   view changes, but still queries this state to figure out when the epoch completes
      segment.isBlockComplete(block1) shouldBe true
      segment.isSegmentComplete shouldBe false

      // Simulate completing a view change with View Change message(s) and New View message
      def viewChangeMsgForView2(from: BftNodeId) = createViewChange(
        view2,
        from,
        originalLeader,
        Seq(slotNumbers(0) -> view1),
      )
      val _ = assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMsgForView2(from = otherId1)))
      )
      segment.isViewChangeInProgress shouldBe true
      val _ = assertNoLogs(
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMsgForView2(from = otherId2)))
      )
      segment.isViewChangeInProgress shouldBe true
      val myPrepares = List(
        createPrepare(block1, view2, myId, pp1.message.hash),
        createPrepare(block2, view2, myId, ppBottom2.message.hash),
        createPrepare(block3, view2, myId, ppBottom3.message.hash),
      )
      val _ = assertNoLogs(
        segment
          .processEvent(
            PbftSignedNetworkMessage(
              createNewView(
                view2,
                otherId1,
                Seq(
                  viewChangeMsgForView2(from = myId),
                  viewChangeMsgForView2(from = otherId1),
                  viewChangeMsgForView2(from = otherId2),
                ),
                Seq(pp1, ppBottom2, ppBottom3),
              )
            )
          )
      )
      val _ = assertNoLogs(segment.processEvent(createNewViewStored(view2)))

      // Confirm first view change (from view1 to view2) is now complete
      segment.isViewChangeInProgress shouldBe false

      // All [[myPrepares]] get signed
      myPrepares.foreach { prepare =>
        assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(prepare)))
      }

      // Next, simulate some progress being made when view2 is active
      // For block1, which is already complete, no progress should be made (processing stops early)
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view2, otherId2, pp1.message.hash))
        ) shouldBe empty
      )
      val _ = assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(createPrepare(block1, view2, otherId3, pp1.message.hash))
        ) shouldBe empty
      )

      // For block2, suppose node obtains a prepare certificate in view2
      // Note that the local Prepare was already processed during NewView message processing
      val _ =
        assertNoLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              createPrepare(block2, view2, otherId2, ppBottom2.message.hash)
            )
          )
        )
      val _ =
        assertNoLogs(
          segment.processEvent(
            PbftSignedNetworkMessage(
              createPrepare(block2, view2, otherId3, ppBottom2.message.hash)
            )
          )
        )
      val _ = assertNoLogs(segment.processEvent(createPreparesStored(block2, view2)))
      segment.isBlockComplete(block2) shouldBe false

      // Simulate next view change via local timeout again, expecting prepareCert for block1 and block2
      results = assertLogs(
        segment.processEvent(createTimeout(view2)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 1 to 2")
        },
      )
      val myViewChange = inside(results) { case Seq(SignPbftMessage(vc: ViewChange)) =>
        vc.consensusCerts should have size 2
        vc.consensusCerts.head shouldBe commitCertificate

        vc.consensusCerts(1).prePrepare shouldBe ppBottom2
        inside(vc.consensusCerts(1)) { case pc: PrepareCertificate =>
          pc.prepares should contain theSameElementsInOrderAs Seq(
            createPrepare(block2, view2, otherId2, ppBottom2.message.hash),
            createPrepare(block2, view2, otherId3, ppBottom2.message.hash),
            createPrepare(block2, view2, myId, ppBottom2.message.hash),
          )
        }
        vc
      }
      segment.isViewChangeInProgress shouldBe true
      segment.currentView shouldBe view3

      // process our own View Change message after it been signed
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(myViewChange.fakeSign)))

      // Simulate completing a view change with View Change message(s) and New View message
      def viewChangeMsgForView3(from: BftNodeId = otherId1) = createViewChange(
        view3,
        from,
        originalLeader,
        Seq(slotNumbers(0) -> view1, slotNumbers(1) -> view2),
      )
      val _ = assertNoLogs(segment.processEvent(PbftSignedNetworkMessage(viewChangeMsgForView3())))
      results =
        segment.processEvent(PbftSignedNetworkMessage(viewChangeMsgForView3(from = otherId2)))
      results should contain theSameElementsInOrderAs List(
        ViewChangeStartNestedTimer(BlockMetadata(epochInfo.number, block1), view3)
      )
      segment.isViewChangeInProgress shouldBe true
      assertNoLogs(
        segment.processEvent(
          PbftSignedNetworkMessage(
            createNewView(
              view3,
              otherId2,
              Seq(
                viewChangeMsgForView3(from = myId),
                viewChangeMsgForView3(from = otherId1),
                viewChangeMsgForView3(from = otherId2),
              ),
              Seq(pp1, ppBottom2, createBottomPrePrepare(block3, view3, otherId2)),
            )
          )
        )
      )
      segment.isViewChangeInProgress shouldBe false
      segment.isSegmentComplete shouldBe false
    }

    "immediately move to higher view when getting new-view message alone" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      val view1 = ViewNumber.First
      val view2 = ViewNumber(view1 + 1)

      def viewChangeMsgForView2(from: BftNodeId = otherId1) = createViewChange(
        view2,
        from,
        originalLeader,
        Seq(slotNumbers(0) -> view1),
      )

      val pp1 = createPrePrepare(slotNumbers(0), view1, from = myId)
      val ppBottom2 = createBottomPrePrepare(slotNumbers(1), view2, from = otherId1)
      val ppBottom3 = createBottomPrePrepare(slotNumbers(2), view2, from = otherId1)

      // getting new-view message without having gotten any view-change messages
      // although this could indeed happen in real life, it is more commonly seen during rehydration of messages
      val results = assertLogs(
        segment
          .processEvent(
            PbftSignedNetworkMessage(
              createNewView(
                view2,
                otherId1,
                Seq(
                  viewChangeMsgForView2(from = myId),
                  viewChangeMsgForView2(),
                  viewChangeMsgForView2(from = otherId2),
                ),
                Seq(pp1, ppBottom2, ppBottom3),
              )
            )
          ),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      )

      results should matchPattern {
        case List(
              _: ViewChangeCompleted,
              SignPbftMessage(_: Prepare),
              SignPbftMessage(_: Prepare),
              SignPbftMessage(_: Prepare),
            ) =>
      }

      segment.isViewChangeInProgress shouldBe false
      segment.currentView shouldBe view2

    }

    "use rehydrated prepares when rehydrating new view instead of creating new ones" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)

      val view1 = ViewNumber.First
      val view2 = ViewNumber(view1 + 1)

      def viewChangeMsgForView2(from: BftNodeId = otherId1) = createViewChange(
        view2,
        from,
        originalLeader,
        Seq(slotNumbers(0) -> view1),
        actualSender = if (from == myId) None else Some(from),
      )

      val pp1 = createPrePrepare(slotNumbers(0), view1, from = myId)
      val ppBottom2 = createBottomPrePrepare(
        slotNumbers(1),
        view2,
        from = otherId1,
        actualSender = Some(otherId1),
      )
      val ppBottom3 = createBottomPrePrepare(
        slotNumbers(2),
        view2,
        from = otherId1,
        actualSender = Some(otherId1),
      )

      val prepare1 = createPrepare(slotNumbers(0), view2, from = myId, pp1.message.hash)
      val prepare2 = createPrepare(slotNumbers(1), view2, from = myId, ppBottom2.message.hash)
      val prepare3 = createPrepare(slotNumbers(2), view2, from = myId, ppBottom3.message.hash)

      segment.processEvent(PbftSignedNetworkMessage(prepare1), rehydrated = true) shouldBe empty
      segment.processEvent(PbftSignedNetworkMessage(prepare2), rehydrated = true) shouldBe empty
      segment.processEvent(PbftSignedNetworkMessage(prepare3), rehydrated = true) shouldBe empty

      Seq(false, true).foreach { rehydrated =>
        val conflictingPrePrepare = createBottomPrePrepare(
          slotNumbers.head1,
          view2,
          otherId1,
          actualSender = Some(otherId1),
        )
        if (rehydrated)
          assertLogs(
            segment
              .processEvent(PbftSignedNetworkMessage(conflictingPrePrepare), rehydrated = true),
            _.message should include("received rehydrated PbftNormalCaseMessage"),
          ) shouldBe empty
        else
          assertLogs(
            segment.processEvent(PbftSignedNetworkMessage(conflictingPrePrepare)),
            _.message should include("early PbftNormalCaseMessage"),
          ) shouldBe empty
      }

      // getting new-view message without having gotten any view-change messages
      // although this could indeed happen in real life, it is more commonly seen during rehydration of messages
      clock.advance(Duration.ofMinutes(5))
      assertLogs(
        segment
          .processEvent(
            PbftSignedNetworkMessage(
              createNewView(
                view2,
                otherId1,
                Seq(
                  viewChangeMsgForView2(from = myId),
                  viewChangeMsgForView2(),
                  viewChangeMsgForView2(from = otherId2),
                ),
                Seq(pp1, ppBottom2, ppBottom3),
              )
            )
          ),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      ) should matchPattern { case List(_: ViewChangeCompleted) => }

      assertNoLogs(segment.processEvent(createNewViewStored(view2))) should matchPattern {
        case List(
              SendPbftMessage(`prepare1`, _, _),
              SendPbftMessage(`prepare2`, _, _),
              SendPbftMessage(`prepare3`, _, _),
            ) =>
        // because we advanced the clock time, this would fail if new prepares were being created, with different timestamps
      }

      segment.isViewChangeInProgress shouldBe false
      segment.currentView shouldBe view2
    }

    "immediately start view change when rehydrating view-change message from self" in {
      val originalLeader = otherId1
      val segment = createSegmentState(originalLeader)

      val view1 = ViewNumber.First
      val view2 = ViewNumber(view1 + 1)

      val viewChangeMsgForView2 = createViewChange(
        view2,
        from = myId,
        originalLeader,
        Seq(slotNumbers(0) -> view1),
      )

      clock.advance(Duration.ofMinutes(5))
      val results =
        assertLogs(
          segment.processEvent(PbftSignedNetworkMessage(viewChangeMsgForView2)),
          log => {
            log.level shouldBe INFO
            log.message should include("starting at block number 0 moving from view number 0 to 1")
          },
        )
      results shouldBe Seq(SendPbftMessage(viewChangeMsgForView2, None, traceContext))

      segment.currentView shouldBe view2
      segment.isViewChangeInProgress shouldBe true
    }

    "create status message and messages to retransmit" in {
      val segmentState = createSegmentState()
      // The segmentState uses the clock which depending on order the tests run might not be CantonTimestamp.Epoch that
      // we expect, so we reset it here
      clock.reset()

      val zeroProgressBlockStatus = ConsensusStatus.BlockStatus
        .InProgress(
          prePrepared = false,
          preparesPresent = Seq(false, false, false, false),
          commitsPresent = Seq(false, false, false, false),
        )
      val zeroProgressSegmentStatus = ConsensusStatus.SegmentStatus.InProgress(
        ViewNumber.First,
        Seq.fill(slotNumbers.size)(zeroProgressBlockStatus),
      )
      segmentState.status shouldBe zeroProgressSegmentStatus

      val prePrepares =
        slotNumbers.map(blockNumber => createPrePrepare(blockNumber, ViewNumber.First, myId))

      prePrepares.foreach { prePrepare =>
        val prepare = createPrepare(
          prePrepare.message.blockMetadata.blockNumber,
          ViewNumber.First,
          myId,
          prePrepare.message.hash,
        )
        segmentState.processEvent(PbftSignedNetworkMessage(prePrepare)) should contain(
          SignPbftMessage(prepare.message)
        )
        segmentState.processEvent(prePrepare.message.stored)
        segmentState.processEvent(PbftSignedNetworkMessage(prepare))
      }

      prePrepares.drop(1).foreach { prePrepare =>
        val blockNumber = prePrepare.message.blockMetadata.blockNumber
        otherIds.foreach { node =>
          val prepare = createPrepare(blockNumber, ViewNumber.First, node, prePrepare.message.hash)
          segmentState.processEvent(PbftSignedNetworkMessage(prepare))
        }
        segmentState.processEvent(
          PreparesStored(BlockMetadata.mk(epochInfo.number, blockNumber), ViewNumber.First)
        )
      }

      {
        // we send a commit for second block
        val prePrepare = prePrepares(1).message
        val commit = createCommit(
          prePrepare.blockMetadata.blockNumber,
          ViewNumber.First,
          myId,
          prePrepare.hash,
        )
        segmentState.processEvent(PbftSignedNetworkMessage(commit))
      }

      prePrepares.drop(2).foreach { prePrepare =>
        val blockNumber = prePrepare.message.blockMetadata.blockNumber
        otherIds.foreach { node =>
          val commit = createCommit(blockNumber, ViewNumber.First, node, prePrepare.message.hash)
          segmentState.processEvent(PbftSignedNetworkMessage(commit))
        }
      }

      segmentState.status shouldBe ConsensusStatus.SegmentStatus.InProgress(
        ViewNumber.First,
        Seq[BlockStatus](
          ConsensusStatus.BlockStatus
            .InProgress(
              prePrepared = true,
              preparesPresent = Seq(false, false, false, true),
              commitsPresent = Seq(false, false, false, false),
            ),
          ConsensusStatus.BlockStatus
            .InProgress(
              prePrepared = true,
              preparesPresent = Seq(true, true, true, true),
              commitsPresent = Seq(false, false, false, true),
            ),
          ConsensusStatus.BlockStatus.Complete,
        ),
      )

      // retransmit all messages remote node doesn't have
      val retransmissionResult =
        segmentState.messagesToRetransmit(otherId1, zeroProgressSegmentStatus)
      retransmissionResult.commitCerts shouldBe empty
      retransmissionResult.messages.map(_.message) should matchPattern {
        case Seq(
              // first block
              _: PrePrepare,
              _: Prepare,
              // second block
              _: PrePrepare,
              _: Prepare,
              _: Prepare,
              _: Prepare,
              _: Commit,
              // third block
              _: PrePrepare,
              _: Prepare,
              _: Prepare,
              _: Prepare,
              _: Commit,
              _: Commit,
              _: Commit,
            ) =>
      }
    }

    "retransmit new-view if we are ahead (even if we are in view-change), including view change messages for later views" in {
      val segmentState = createSegmentState()

      val viewChanges = Seq(
        createViewChange(1, myId),
        createViewChange(1, otherId1),
        createViewChange(1, otherId2),
      )

      val newView = {
        val prePrepares =
          slotNumbers.map(blockNumber => createPrePrepare(blockNumber, 1, otherId1))
        createNewView(1, otherId1, viewChanges, prePrepares)
      }

      segmentState.processEvent(PbftSignedNetworkMessage(newView))
      segmentState.currentView shouldBe 1

      val viewChange1 = createViewChange(1, myId)
      val viewChange2 = createViewChange(2, myId)
      val viewChange3 = createViewChange(3, myId)

      segmentState.processEvent(PbftSignedNetworkMessage(viewChange1))
      segmentState.processEvent(PbftSignedNetworkMessage(newView))
      segmentState.currentView shouldBe 1

      segmentState.processEvent(PbftSignedNetworkMessage(viewChange2))
      segmentState.currentView shouldBe 2
      segmentState.processEvent(PbftSignedNetworkMessage(viewChange3))
      segmentState.currentView shouldBe 3
      segmentState.isViewChangeInProgress shouldBe true

      // get a retransmission request from node that is in lower view number
      val zeroProgressBlockStatus = ConsensusStatus.BlockStatus
        .InProgress(
          prePrepared = false,
          preparesPresent = Seq(false, false, false, false),
          commitsPresent = Seq(false, false, false, false),
        )
      val zeroProgressSegmentStatus = ConsensusStatus.SegmentStatus.InProgress(
        ViewNumber.First,
        Seq.fill(slotNumbers.size)(zeroProgressBlockStatus),
      )
      val retransmissionResult =
        segmentState.messagesToRetransmit(otherId1, zeroProgressSegmentStatus)

      retransmissionResult.commitCerts shouldBe empty
      retransmissionResult.messages should contain allOf (newView, viewChange2, viewChange3)
    }

    "return all view change messages between originating node's view number and current latest view" in {
      val segmentState = createSegmentState()

      val viewChange1 = createViewChange(1, myId)
      val viewChange2 = createViewChange(2, myId)
      val viewChange3 = createViewChange(3, myId)
      val other2viewChange = createViewChange(1, otherId2)

      val viewChanges = Seq(
        viewChange1,
        createViewChange(1, otherId1),
        other2viewChange,
        viewChange2,
        viewChange3,
      )

      viewChanges.foreach(msg => segmentState.processEvent(PbftSignedNetworkMessage(msg)).discard)

      segmentState.currentView shouldBe 3
      segmentState.isViewChangeInProgress shouldBe true

      val retransmissionResult = {
        val view2ProgressSegmentStatus =
          ConsensusStatus.SegmentStatus.InProgress(ViewNumber(2), Seq.empty)
        segmentState.messagesToRetransmit(otherId1, view2ProgressSegmentStatus)
      }
      retransmissionResult.commitCerts shouldBe empty
      retransmissionResult.messages should contain allOf (viewChange2, viewChange3)

      val retransmissionResult2 = {
        val view1ProgressSegmentStatus =
          ConsensusStatus.SegmentStatus.InViewChange(
            ViewNumber(1),
            // take this information into account as well
            Seq(true, false, false, true),
            Seq(false, false, false, false),
          )
        segmentState.messagesToRetransmit(otherId1, view1ProgressSegmentStatus)
      }
      retransmissionResult2.commitCerts shouldBe empty
      retransmissionResult2.messages should contain allOf (other2viewChange, viewChange2, viewChange3)
    }

    "retransmit with no view change messages" in {
      val segmentState = createSegmentState()

      segmentState.currentView shouldBe 0
      segmentState.isViewChangeInProgress shouldBe false

      val retransmissionResult = {
        val view0ProgressSegmentStatus =
          ConsensusStatus.SegmentStatus.InViewChange(ViewNumber(0), Seq.empty, Seq.empty)
        segmentState.messagesToRetransmit(otherId1, view0ProgressSegmentStatus)
      }

      retransmissionResult.commitCerts shouldBe empty
      retransmissionResult.messages shouldBe empty
    }

    "retransmit completed block to remote nodes that are in higher view" in {
      // A block that is already completed (in view 0)
      val ccForBlockThatIsCompleted = createCommitCertificate(0, view = 0, myId)
      val blockThatIsCompleted = Block(EpochNumber(0), BlockNumber(0), ccForBlockThatIsCompleted)
      val segmentState = createSegmentState(completedBlocks = Seq(blockThatIsCompleted))

      val zeroProgressBlockStatus = ConsensusStatus.BlockStatus
        .InProgress(
          prePrepared = false,
          preparesPresent = Seq(false, false, false, false),
          commitsPresent = Seq(false, false, false, false),
        )
      val remoteStatus = ConsensusStatus.SegmentStatus.InProgress(
        ViewNumber(1), // remote node is in a higher view
        Seq.fill(slotNumbers.size)(zeroProgressBlockStatus),
      )

      val retransmissionResult = segmentState.messagesToRetransmit(otherId1, remoteStatus)

      retransmissionResult.messages shouldBe empty
      retransmissionResult.commitCerts shouldBe Seq(ccForBlockThatIsCompleted)
    }

    "immediately complete a block when receiving a retransmitted commit certificate" in {
      val originalLeader = myId
      val segment = createSegmentState(originalLeader)
      val view1 = ViewNumber.First
      val block1 = slotNumbers.head1
      val block2 = slotNumbers(2)

      val pp1 = createPrePrepare(block1, view1, from = otherId1)
      val commits = Seq(
        createCommit(block1, view1, from = otherId1, pp1.message.hash),
        createCommit(block1, view1, from = otherId2, pp1.message.hash),
        createCommit(block1, view1, from = otherId3, pp1.message.hash),
      )
      val commitCertificate = CommitCertificate(pp1, commits)

      val results = assertNoLogs(
        segment.processEvent(RetransmittedCommitCertificate(otherId1, commitCertificate))
      )

      results should contain theSameElementsInOrderAs List(
        CompletedBlock(CommitCertificate(pp1, commits), traceContext)
      )

      // should also take the commit cert during a view change

      assertLogs(
        segment.processEvent(createTimeout(ViewNumber.First)),
        log => {
          log.level shouldBe INFO
          log.message should include("starting at block number 0 moving from view number 0 to 1")
        },
      ) shouldBe List(
        SignPbftMessage(createViewChange(view1 + 1, myId).message)
      )

      val pp2 = createPrePrepare(block2, view1, from = otherId1)
      val commits2 = Seq(
        createCommit(block2, view1, from = otherId1, pp2.message.hash),
        createCommit(block2, view1, from = otherId2, pp2.message.hash),
        createCommit(block2, view1, from = otherId3, pp2.message.hash),
      )
      val commitCertificate2 = CommitCertificate(pp2, commits2)

      val results2 = assertNoLogs(
        segment.processEvent(RetransmittedCommitCertificate(otherId1, commitCertificate2))
      )

      results2 should contain theSameElementsInOrderAs List(
        CompletedBlock(CommitCertificate(pp2, commits2), traceContext)
      )
    }
  }

  private def createSegmentState(
      originalLeader: BftNodeId = myId,
      otherNodes: Seq[BftNodeId] = otherIds,
      completedBlocks: Seq[Block] = Seq.empty,
      getViewChangeWindowSize: OrderingTopology => NonNegativeInt = _ =>
        NonNegativeInt.tryCreate(20),
      config: BftBlockOrdererConfig = BftBlockOrdererConfig(),
  ) = {
    implicit val implicitConfig: BftBlockOrdererConfig = config
    val membership = MembershipForTesting(myId, otherNodes.toSet)
    new SegmentState(
      Segment(originalLeader, slotNumbers),
      segmentIndex = 0,
      Epoch(
        epochInfo,
        currentMembership = membership,
        previousMembership = membership, // not relevant
      ),
      clock,
      completedBlocks,
      abort = fail(_),
      metrics,
      loggerFactory,
      BudgetProvider(config.consensusQueueMaxTotalItemSizePerNodeQuota),
      getViewChangeWindowSize,
    )
  }
}

object SegmentStateTest {
  import BftSequencerBaseTest.FakeSigner

  val myId: BftNodeId = BftNodeId("self")
  val otherIds: IndexedSeq[BftNodeId] = (1 to 3).map { index =>
    BftNodeId(s"node$index")
  }
  def fullMembership(implicit pv: ProtocolVersion): Membership =
    MembershipForTesting(myId, otherIds.toSet)
  val otherId1: BftNodeId = otherIds.head
  val otherId2: BftNodeId = otherIds(1)
  val otherId3: BftNodeId = otherIds(2)
  val allIds: IndexedSeq[BftNodeId] = (myId +: otherIds).sorted
  val slotNumbers: NonEmpty[Seq[BlockNumber]] =
    NonEmpty.mk(Seq, BlockNumber.First, 4L, 8L).map(BlockNumber(_))
  val epochInfo: EpochInfo =
    EpochInfo.forTesting(
      number = EpochNumber.First,
      startBlockNumber = BlockNumber.First,
      length = 12,
    )
  val blockMetaData: BlockMetadata = BlockMetadata.mk(epochInfo.number, BlockNumber.First)

  def createBottomPrePrepare(
      blockNumber: BlockNumber,
      view: Long,
      from: BftNodeId,
      actualSender: Option[BftNodeId] = None,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[PrePrepare] =
    PrePrepare
      .create(
        BlockMetadata(epochInfo.number, blockNumber),
        ViewNumber(view),
        OrderingBlock.empty,
        CanonicalCommitSet(Set.empty),
        from,
        actualSender,
      )
      .fakeSign

  def createPrePrepare(
      blockNumber: Long,
      view: Long,
      from: BftNodeId,
      block: OrderingBlock = OrderingBlock.empty,
      commitsForCommitSet: Set[SignedMessage[Commit]] = Set.empty,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[PrePrepare] =
    PrePrepare
      .create(
        BlockMetadata.mk(epochInfo.number, blockNumber),
        ViewNumber(view),
        block,
        CanonicalCommitSet(commitsForCommitSet),
        from,
      )
      .fakeSign

  def createProofOfAvailability(
      batch: String,
      nodesThatAcked: Seq[BftNodeId],
  ): ProofOfAvailability = {
    val batchId = BatchId.createForTesting(batch)
    val acks = nodesThatAcked.map(node => AvailabilityAck(node, TestSignatures.noSignature))
    ProofOfAvailability(batchId, acks, epochInfo.number)
  }

  def createPrepare(
      blockNumber: Long,
      view: Long,
      from: BftNodeId,
      hash: Hash,
      actualSender: Option[BftNodeId] = None,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[Prepare] =
    Prepare
      .create(
        BlockMetadata.mk(epochInfo.number, blockNumber),
        ViewNumber(view),
        hash,
        from,
        actualSender,
      )
      .fakeSign

  def createPrePrepareStored(blockNumber: Long, view: Long): PrePrepareStored =
    PrePrepareStored(BlockMetadata.mk(epochInfo.number, blockNumber), ViewNumber(view))
  def createPreparesStored(blockNumber: Long, view: Long): PreparesStored =
    PreparesStored(BlockMetadata.mk(epochInfo.number, blockNumber), ViewNumber(view))
  def createNewViewStored(view: Long): NewViewStored =
    NewViewStored(BlockMetadata.mk(epochInfo.number, slotNumbers(0)), ViewNumber(view))

  def extractCompletedBlocks(results: Seq[ProcessResult]): Seq[BlockMetadata] = results.collect {
    case c: CompletedBlock =>
      c.commitCertificate.prePrepare.message.blockMetadata
  }

  def createCommit(
      blockNumber: Long,
      view: Long,
      from: BftNodeId,
      hash: Hash,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[Commit] =
    Commit
      .create(
        BlockMetadata.mk(epochInfo.number, blockNumber),
        ViewNumber(view),
        hash,
        CantonTimestamp.Epoch,
        from,
      )
      .fakeSign

  def createPrepareCertificate(
      blockNumber: Long,
      view: Long,
      prePrepareSource: BftNodeId,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): PrepareCertificate = {
    val prePrepare = createPrePrepare(blockNumber, view, prePrepareSource)
    val prePrepareHash = prePrepare.message.hash
    val prepareSeq = allIds
      .filterNot(_ == prePrepareSource)
      .take(fullMembership.orderingTopology.strongQuorum)
      .map(node => createPrepare(blockNumber, view, node, prePrepareHash))
    PrepareCertificate(prePrepare, prepareSeq)
  }

  def createCommitCertificate(
      blockNumber: Long,
      view: Long,
      prePrepareSource: BftNodeId,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): CommitCertificate = {
    val prePrepare = createPrePrepare(blockNumber, view, prePrepareSource)
    val prePrepareHash = prePrepare.message.hash
    val commitSeq = allIds
      .filterNot(_ == prePrepareSource)
      .take(fullMembership.orderingTopology.strongQuorum)
      .map(node => createCommit(blockNumber, view, node, prePrepareHash))
    CommitCertificate(prePrepare, commitSeq)
  }

  def createViewChange(
      viewNumber: Long,
      from: BftNodeId,
      originalLeader: BftNodeId = myId,
      slotsAndViewNumbers: Seq[(Long, Long)] = Seq.empty,
      actualSender: Option[BftNodeId] = None,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[ViewChange] = {
    val originalLeaderIndex = allIds.indexOf(originalLeader)
    val certs = slotsAndViewNumbers.map { case (slot, view) =>
      createPrepareCertificate(
        slot,
        view,
        computeLeaderOfView(ViewNumber(view), originalLeaderIndex, allIds),
      )
    }
    ViewChange
      .create(
        blockMetaData,
        ViewNumber(viewNumber),
        consensusCerts = certs,
        from,
        actualSender,
      )
      .fakeSign
  }

  def createViewChangeSet(
      viewNumber: Long,
      originalLeader: BftNodeId,
      viewNumbersPerNode: Seq[Map[Long, Long]],
  )(implicit synchronizerProtocolVersion: ProtocolVersion): IndexedSeq[SignedMessage[ViewChange]] =
    allIds.zip(viewNumbersPerNode).map { case (node, slotToViewNumber) =>
      val slotsAndViewNumbers = slotToViewNumber.toList
      createViewChange(viewNumber, node, originalLeader, slotsAndViewNumbers)
    }

  def createNewView(
      viewNumber: Long,
      from: BftNodeId,
      vcSet: Seq[SignedMessage[ViewChange]],
      ppSet: Seq[SignedMessage[PrePrepare]],
      actualSender: Option[BftNodeId] = None,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SignedMessage[NewView] =
    NewView
      .create(
        blockMetaData,
        viewNumber = ViewNumber(viewNumber),
        viewChanges = vcSet,
        prePrepares = ppSet,
        from,
        actualSender,
      )
      .fakeSign

  def createTimeout(view: Long, nested: Boolean = false): PbftTimeout = {
    val viewNumber = ViewNumber(view)
    if (!nested)
      PbftNormalTimeout(BlockMetadata(epochInfo.number, slotNumbers.head1), viewNumber)
    else
      PbftNestedViewChangeTimeout(
        BlockMetadata(epochInfo.number, slotNumbers.head1),
        viewNumber,
      )
  }
}
