// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.SignatureCheckError
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.retransmissions.RetransmissionsManager.{
  MaxRetransmissionRequestBurstFactorPerNode,
  RetransmissionRequestPeriod,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.retransmissions.{
  EpochStatusBuilder,
  PreviousEpochsRetransmissionsTracker,
  RetransmissionsManager,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.{
  BlockMetadata,
  EpochInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  MembershipForTesting,
  OrderingTopologyForTesting,
  OrderingTopologyInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.PrePrepare
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.{
  BlockStatus,
  EpochStatus,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Consensus,
  ConsensusStatus,
  P2PNetworkOut,
}
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

class RetransmissionsManagerTest extends AnyWordSpec with BftSequencerBaseTest {
  private val self = BftNodeId("self")
  private val other1 = BftNodeId("other1")
  private val others = Set(other1)
  private val allIds: Seq[BftNodeId] = (self +: others.toSeq).sorted

  private val membership = MembershipForTesting(self, others)
  private val epochInfo: EpochInfo = EpochInfo(
    EpochNumber.First,
    BlockNumber.First,
    EpochLength(1),
    TopologyActivationTime(CantonTimestamp.Epoch),
  )
  private val epoch = EpochState.Epoch(
    epochInfo,
    membership,
    membership,
  )

  private def orderingTopologyInfo(
      cryptoProvider: CryptoProvider[ProgrammableUnitTestEnv]
  ): OrderingTopologyInfo[ProgrammableUnitTestEnv] = {
    val topology = OrderingTopologyForTesting(allIds.toSet)
    OrderingTopologyInfo[ProgrammableUnitTestEnv](
      self,
      currentTopology = topology,
      currentCryptoProvider = cryptoProvider,
      currentLeaders = allIds,
      currentBlacklistedNodes = Seq.empty,
      previousTopology = topology,
      previousCryptoProvider = cryptoProvider,
      previousLeaders = allIds,
      previousBlacklistedNodes = Seq.empty,
    )
  }

  private val segmentStatus0 = Consensus.RetransmissionsMessage.SegmentStatus(
    EpochNumber.First,
    segmentIndex = 0,
    ConsensusStatus.SegmentStatus.Complete,
  )
  private val segmentStatus1 = Consensus.RetransmissionsMessage.SegmentStatus(
    EpochNumber.First,
    segmentIndex = 1,
    ConsensusStatus.SegmentStatus.Complete,
  )

  private val inProgressSegment = ConsensusStatus.SegmentStatus.InProgress(
    ViewNumber.First,
    Seq[BlockStatus](
      BlockStatus.Complete,
      BlockStatus.InProgress(prePrepared = true, Seq(false, false), Seq(false, false)),
    ),
  )
  private val segmentStatus1Incomplete = Consensus.RetransmissionsMessage.SegmentStatus(
    EpochNumber.First,
    segmentIndex = 1,
    inProgressSegment,
  )

  private val retransmissionRequest =
    Consensus.RetransmissionsMessage.RetransmissionRequest(
      ConsensusStatus.EpochStatus
        .create(
          self,
          EpochNumber.First,
          NonEmpty.mk(
            Seq,
            ConsensusStatus.SegmentStatus.Complete,
            ConsensusStatus.SegmentStatus.Complete,
          ),
        )
        .fakeSign
    )

  private val retransmissionRequestIncomplete =
    Consensus.RetransmissionsMessage.RetransmissionRequest(
      ConsensusStatus.EpochStatus
        .create(
          self,
          EpochNumber.First,
          NonEmpty.mk(
            Seq,
            ConsensusStatus.SegmentStatus.Complete,
            inProgressSegment,
          ),
        )
        .fakeSign
    )

  private val validRetransmissionRequest =
    Consensus.RetransmissionsMessage.RetransmissionRequest(
      ConsensusStatus.EpochStatus
        .create(
          self,
          EpochNumber.First,
          NonEmpty.mk(
            Seq,
            ConsensusStatus.SegmentStatus.InProgress(
              ViewNumber.First,
              Seq(BlockStatus.InProgress(prePrepared = false, Seq(false, false), Seq(false, false))),
            ),
          ),
        )
        .fakeSign
    )

  private val epochStatus =
    ConsensusStatus.EpochStatus.create(
      other1,
      EpochNumber.First,
      NonEmpty.mk(
        Seq,
        ConsensusStatus.SegmentStatus.InProgress(
          ViewNumber.First,
          Seq(ConsensusStatus.BlockStatus.InProgress(prePrepared = false, Seq.empty, Seq.empty)),
        ),
      ),
    )

  private val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

  def verifySentRequestNRetransmissionRequests(
      cryptoProvider: CryptoProvider[ProgrammableUnitTestEnv],
      networkOut: ModuleRef[P2PNetworkOut.Message],
      wantedNumberOfInvocations: Int,
      message: Consensus.RetransmissionsMessage.RetransmissionRequest = retransmissionRequest,
  ): Unit = {
    verify(cryptoProvider, times(wantedNumberOfInvocations)).signMessage(
      message.signedEpochStatus.message,
      AuthenticatedMessageType.BftSignedRetransmissionMessage,
    )
    verify(networkOut, times(wantedNumberOfInvocations)).asyncSend(
      P2PNetworkOut.Multicast(
        P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(message),
        others,
      )
    )
  }

  "RetransmissionsManager" should {
    "send request upon epoch start" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()
      val manager = createManager(networkOut)

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]

      when(epochState.epoch).thenReturn(epoch)
      when(epochState.requestSegmentStatuses())
        .thenReturn(new EpochStatusBuilder(self, EpochNumber.First, 1 + others.size))

      manager.startEpoch(epochState)

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)

      context.runPipedMessages() shouldBe List()
      verifyZeroInteractions(cryptoProvider)

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1)

      context.runPipedMessages() shouldBe List()

      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 1,
      )
    }

    "not request retransmissions in a one node topology" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]

      val manager = createManager(networkOut)

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(
        EpochState.Epoch(
          epochInfo,
          MembershipForTesting(self),
          MembershipForTesting(self),
        )
      )

      manager.startEpoch(epochState)

      verify(epochState, never).requestSegmentStatuses()
    }

    "have round robin work across changing memberships" in {
      val other1 = BftNodeId("other1")
      val other2 = BftNodeId("other2")
      val other3 = BftNodeId("other3")
      val membership1 = MembershipForTesting(self, Set(other1, other2))
      val membership2 = MembershipForTesting(self, Set(other1, other2, other3))
      val membership3 = MembershipForTesting(self, Set(other1, other3))
      val soloMembership = MembershipForTesting(self)

      val roundRobin = new RetransmissionsManager.NodeRoundRobin()

      roundRobin.nextNode(membership1) shouldBe (other1)
      roundRobin.nextNode(membership1) shouldBe (other2)
      roundRobin.nextNode(membership1) shouldBe (other1)

      roundRobin.nextNode(membership2) shouldBe (other2)
      roundRobin.nextNode(membership2) shouldBe (other3)

      roundRobin.nextNode(membership3) shouldBe (other1)
      roundRobin.nextNode(membership3) shouldBe (other3)

      // We normally avoid returning self, since we don't want to request from self
      // but in a one node network, this is the only node to return from this method.
      // However, in that case, this method would not be called anyway since retransmissions
      // won't be requested from self.
      roundRobin.nextNode(soloMembership) shouldBe self
    }

    "verify network messages" when {
      "continue process if verification is successful" in {
        val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
        implicit val context
            : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]]()
        val manager = createManager(networkOut)

        val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]

        val message = validRetransmissionRequest
        val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
        when(epochState.epoch).thenReturn(epoch)
        manager.startEpoch(epochState)

        when(
          cryptoProvider.verifySignedMessage(
            message.signedEpochStatus,
            AuthenticatedMessageType.BftSignedRetransmissionMessage,
          )
        ).thenReturn(() => Right(()))

        manager.handleMessage(
          orderingTopologyInfo(cryptoProvider),
          Consensus.RetransmissionsMessage.UnverifiedNetworkMessage(message),
        )

        context.runPipedMessages() shouldBe List(
          Consensus.RetransmissionsMessage.VerifiedNetworkMessage(message)
        )
      }

      "not even check signature if basic validation does not pass" in {
        val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
        implicit val context
            : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]]()

        val previousEpochsRetransmissionsTracker = mock[PreviousEpochsRetransmissionsTracker]
        val manager = createManager(
          networkOut,
          previousEpochsRetransmissionsTrackerO = Some(previousEpochsRetransmissionsTracker),
        )

        val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]

        when(previousEpochsRetransmissionsTracker.processRetransmissionsRequest(any[EpochStatus]))
          .thenReturn(Left("basic validation failed"))

        manager.handleMessage(
          orderingTopologyInfo(cryptoProvider),
          Consensus.RetransmissionsMessage.UnverifiedNetworkMessage(retransmissionRequest),
        )

        // manager has not started any epochs yet, so it cannot process the request
        // so we don't even check the signature
        context.runPipedMessages() shouldBe empty
      }
    }

    "drop message if verification failed" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]]()
      val manager = createManager(networkOut)

      val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]

      val message = validRetransmissionRequest
      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)
      manager.startEpoch(epochState)

      when(
        cryptoProvider.verifySignedMessage(
          message.signedEpochStatus,
          AuthenticatedMessageType.BftSignedRetransmissionMessage,
        )
      ).thenReturn(() => Left(SignatureCheckError.InvalidKeyError("failed to verify")))

      manager.handleMessage(
        orderingTopologyInfo(cryptoProvider),
        Consensus.RetransmissionsMessage.UnverifiedNetworkMessage(message),
      )

      assertLogs(
        context.runPipedMessages() shouldBe List(),
        logMessage => logMessage.level shouldBe Level.INFO,
      )
    }

    "not send epoch status if epoch ends" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()
      val manager = createManager(networkOut)

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]

      when(epochState.epoch).thenReturn(epoch)
      when(epochState.requestSegmentStatuses())
        .thenReturn(new EpochStatusBuilder(self, EpochNumber.First, 1 + others.size))

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

      manager.startEpoch(epochState)

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)

      // since epoch ended, segment status for the current epoch will not be broadcast
      manager.epochEnded(Seq.empty)

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1)
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)

      context.runPipedMessages() shouldBe List()
      verifyZeroInteractions(cryptoProvider)
      verifyZeroInteractions(networkOut)
    }

    "schedule new status broadcast after finishing one" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()
      val manager = createManager(networkOut)

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]

      when(epochState.epoch).thenReturn(epoch)
      def builder = new EpochStatusBuilder(self, EpochNumber.First, 1 + others.size)
      when(epochState.requestSegmentStatuses())
        .thenReturn(builder, builder) // we'll need 2 fresh builders in this test

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

      manager.startEpoch(epochState)

      context.lastDelayedMessage shouldBe empty

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1)
      context.runPipedMessages() shouldBe List()

      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 1,
      )

      val periodicMsg = Consensus.RetransmissionsMessage.PeriodicStatusBroadcast

      context.lastDelayedMessage should contain((1, periodicMsg))

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), periodicMsg)

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)

      context.runPipedMessages() shouldBe List()
      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 1,
      )

      context.lastCancelledEvent shouldBe empty

      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1)

      context.runPipedMessages() shouldBe List()
      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 2,
      )

      // after completing broadcasting the request, a new broadcast gets scheduled
      context.lastCancelledEvent.map(_._1) should contain(1)
      context.lastDelayedMessage should contain((2, periodicMsg))

      // ending the epoch cancels the scheduling of the next broadcast
      manager.epochEnded(Seq.empty)
      context.lastCancelledEvent.map(_._1) should contain(2)
    }

    "log status message when waiting for epoch to complete" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()
      val manager = createManager(networkOut)
      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)
      when(epochState.epochCompletionStatus).thenReturn(EpochState.Incomplete)
      def builder = new EpochStatusBuilder(self, EpochNumber.First, 1 + others.size)
      when(epochState.requestSegmentStatuses())
        .thenReturn(builder, builder) // we'll need 2 fresh builders in this test
      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

      // initial request on epoch start
      manager.startEpoch(epochState)
      context.lastDelayedMessage shouldBe empty
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1Incomplete)
      context.runPipedMessages() shouldBe List()
      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 1,
        retransmissionRequestIncomplete,
      )
      val periodicMsg = Consensus.RetransmissionsMessage.PeriodicStatusBroadcast
      context.lastDelayedMessage should contain((1, periodicMsg))

      // once our own segment ends, we re-schedule a new request (with a shorter delay while the epoch doesn't end),
      manager.segmentEnded(Instant.now())
      context.lastDelayedMessage should contain((2, periodicMsg))
      // and once the delay passes, we log a status message (on top of broadcasting a new request)
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), periodicMsg)
      manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus0)
      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        manager.handleMessage(orderingTopologyInfo(cryptoProvider), segmentStatus1Incomplete),
        logEntry => {
          logEntry.infoMessage should include("Still waiting for epoch")
        },
      )
      context.runPipedMessages() shouldBe List()
      verifySentRequestNRetransmissionRequests(
        cryptoProvider,
        networkOut,
        wantedNumberOfInvocations = 2,
        retransmissionRequestIncomplete,
      )
    }

    "process retransmission request of same epoch using the epoch state" in {
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)
      doNothing.when(epochState).processRetransmissionsRequest(epochStatus)

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
      val manager = createManager(mock[ModuleRef[P2PNetworkOut.Message]])

      manager.startEpoch(epochState)

      manager.handleMessage(
        orderingTopologyInfo(cryptoProvider),
        Consensus.RetransmissionsMessage.VerifiedNetworkMessage(
          Consensus.RetransmissionsMessage.RetransmissionRequest(epochStatus.fakeSign)
        ),
      )

      verify(epochState, times(1)).processRetransmissionsRequest(epochStatus)
    }

    "process retransmission request using past commit certificates if epoch has ended" in {
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      val manager = createManager(networkOut)

      val commitCertificate = CommitCertificate(
        PrePrepare
          .create(
            BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
            ViewNumber.First,
            OrderingBlock(Seq()),
            CanonicalCommitSet.empty,
            from = self,
          )
          .fakeSign,
        Seq.empty,
      )

      manager.startEpoch(epochState)
      manager.epochEnded(Seq(commitCertificate))

      manager.handleMessage(
        orderingTopologyInfo(cryptoProvider),
        Consensus.RetransmissionsMessage.VerifiedNetworkMessage(
          Consensus.RetransmissionsMessage.RetransmissionRequest(epochStatus.fakeSign)
        ),
      )

      context.runPipedMessages() shouldBe empty

      val retransmissionResponse =
        Consensus.RetransmissionsMessage.RetransmissionResponse(
          self,
          Seq(commitCertificate),
        )

      verify(networkOut, times(1)).asyncSend(
        P2PNetworkOut.Multicast(
          P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
            retransmissionResponse
          ),
          Set(other1),
        )
      )
    }

    "split retransmission response into multiple messages if it exceeds window size" in {
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()

      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)

      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      val manager = createManager(
        networkOut,
        windowSizeForRetransmissionOfCommitCertificates = Some(PositiveInt.tryCreate(2)),
      )

      def createCommitCertificate(blockNumber: Int): CommitCertificate =
        CommitCertificate(
          PrePrepare
            .create(
              BlockMetadata.mk(EpochNumber.First, BlockNumber(blockNumber.toLong)),
              ViewNumber.First,
              OrderingBlock(Seq()),
              CanonicalCommitSet.empty,
              from = self,
            )
            .fakeSign,
          Seq.empty,
        )

      val cc0 = createCommitCertificate(0)
      val cc1 = createCommitCertificate(1)
      val cc2 = createCommitCertificate(2)

      manager.startEpoch(epochState)
      manager.epochEnded(Seq(cc0, cc1, cc2))

      val epochStatus =
        ConsensusStatus.EpochStatus.create(
          other1,
          EpochNumber.First,
          NonEmpty.mk(
            Seq,
            ConsensusStatus.SegmentStatus.InProgress(
              ViewNumber.First,
              Seq(ConsensusStatus.BlockStatus.InProgress(prePrepared = false, Seq.empty, Seq.empty)),
            ),
            ConsensusStatus.SegmentStatus.InProgress(
              ViewNumber.First,
              Seq(ConsensusStatus.BlockStatus.InProgress(prePrepared = false, Seq.empty, Seq.empty)),
            ),
            ConsensusStatus.SegmentStatus.InProgress(
              ViewNumber.First,
              Seq(ConsensusStatus.BlockStatus.InProgress(prePrepared = false, Seq.empty, Seq.empty)),
            ),
          ),
        )
      manager.handleMessage(
        orderingTopologyInfo(cryptoProvider),
        Consensus.RetransmissionsMessage.VerifiedNetworkMessage(
          Consensus.RetransmissionsMessage.RetransmissionRequest(epochStatus.fakeSign)
        ),
      )

      context.runPipedMessages() shouldBe empty

      verify(networkOut, times(1)).asyncSend(
        P2PNetworkOut.Multicast(
          P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
            Consensus.RetransmissionsMessage.RetransmissionResponse(
              self,
              Seq(cc0, cc1),
            )
          ),
          Set(other1),
        )
      )
      verify(networkOut, times(1)).asyncSend(
        P2PNetworkOut.Multicast(
          P2PNetworkOut.BftOrderingNetworkMessage.RetransmissionMessage(
            Consensus.RetransmissionsMessage.RetransmissionResponse(
              self,
              Seq(cc2),
            )
          ),
          Set(other1),
        )
      )
    }

    "refill the rate limiter from an independent monotonic time source so that requests resume while protocol time is static" in {
      val networkOut = mock[ModuleRef[P2PNetworkOut.Message]]
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]]()

      // An independent monotonic elapsed-time source (nanoseconds) for the rate limiter, decoupled
      //  from protocol time (which, during a view change, can be a non-advancing sim clock). This is
      //  what allows retransmissions to keep refilling and avoids the view-change liveness failure.
      val rateLimiterNanos = new AtomicLong(0L)
      val manager =
        createManager(
          networkOut,
          rateLimiterNanoTime = () => rateLimiterNanos.get(),
          extraAllowedRetransmissionRequestsPerSecond =
            DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond,
        )

      val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
      val message = validRetransmissionRequest
      val epochState = mock[EpochState[ProgrammableUnitTestEnv]]
      when(epochState.epoch).thenReturn(epoch)
      manager.startEpoch(epochState)

      when(
        cryptoProvider.verifySignedMessage(
          message.signedEpochStatus,
          AuthenticatedMessageType.BftSignedRetransmissionMessage,
        )
      ).thenReturn(() => Right(()))

      def sendRequest(): Unit =
        manager.handleMessage(
          orderingTopologyInfo(cryptoProvider),
          Consensus.RetransmissionsMessage.UnverifiedNetworkMessage(message),
        )

      // Exhaust the initial burst (protocol time and the rate-limiter source both held static).
      val burstSize =
        (MaxRetransmissionRequestBurstFactorPerNode /
          RetransmissionRequestPeriod.toSeconds.toDouble).toInt + DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond * MaxRetransmissionRequestBurstFactorPerNode.toInt
      (1 to burstSize).foreach(_ => sendRequest())
      context.runPipedMessages() should have size burstSize.toLong

      // Once the burst is exhausted and time doesn't advance, further requests are rate-limited and dropped.
      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        sendRequest(),
        logEntry => logEntry.infoMessage should include("due to rate limiting"),
      )
      context.runPipedMessages() shouldBe empty

      // Advancing only the independent rate-limiter source (protocol time stays static) refills the
      //  limiter by one token, so retransmission request processing resumes.
      rateLimiterNanos.addAndGet(RetransmissionRequestPeriod.toNanos)
      val allowedNewMessages =
        1 + DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond * RetransmissionRequestPeriod.toSeconds.toInt
      (1 to allowedNewMessages).foreach(_ => sendRequest())
      context.runPipedMessages() should have size allowedNewMessages.toLong

      // With no further advancement, the next request is rate-limited again.
      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        sendRequest(),
        logEntry => logEntry.infoMessage should include("due to rate limiting"),
      )
      context.runPipedMessages() shouldBe empty
    }
  }

  private def createManager(
      networkOut: ModuleRef[P2PNetworkOut.Message],
      windowSizeForRetransmissionOfCommitCertificates: Option[PositiveInt] = None,
      previousEpochsRetransmissionsTrackerO: Option[PreviousEpochsRetransmissionsTracker] = None,
      extraAllowedRetransmissionRequestsPerSecond: Int = 0,
      // Static by default (like a non-advancing sim clock), so tests exercise the burst deterministically.
      rateLimiterNanoTime: () => Long = () => 0L,
  ): RetransmissionsManager[ProgrammableUnitTestEnv] = {
    implicit val metricsContext: MetricsContext = MetricsContext.Empty
    new RetransmissionsManager[ProgrammableUnitTestEnv](
      self,
      networkOut,
      fail(_),
      previousEpochsCommitCerts = Map.empty,
      metrics,
      loggerFactory,
      logEndOfEpochProgress = true,
      windowSizeForRetransmissionOfCommitCertificates,
      extraAllowedRetransmissionRequestsPerSecond,
      previousEpochsRetransmissionsTrackerO,
      rateLimiterNanoTime,
    )
  }
}
