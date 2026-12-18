// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.HasExecutionContext
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.{
  CryptoProvider,
  DelegationCryptoProvider,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.IssConsensusModuleTest.myId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.EpochInProgress
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.{
  Bootstrap,
  EpochStore,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer.StateTransferBehavior.StateTransferType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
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
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  OrderingTopologyInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage.BlockStored
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  PrePrepare,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.ConsensusModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.BudgetProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.TestBootstrapTopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  failingCryptoProvider,
  fakeIgnoringModule,
  fakeModuleExpectingSilence,
  fakeRecordingModule,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec

class StateTransferBehaviorTest
    extends AsyncWordSpec
    with BftSequencerBaseTest
    with HasExecutionContext {

  import IssConsensusModuleTest.*
  import StateTransferBehaviorTest.*

  private val clock = new SimClock(loggerFactory = loggerFactory)

  "StateTransferBehavior" when {

    "ready" should {
      "init" in {
        val (context, stateTransferBehavior) = createStateTransferBehavior()

        stateTransferBehavior.ready(context.self)(
          TraceContext.createNew("state_transfer_behavior_test")
        )

        context.extractSelfMessages() shouldBe Seq(Consensus.Init.KickOff)
      }
    }

    "init" should {
      "cancel the current epoch" in {
        val epochStateMock = mock[EpochState[ProgrammableUnitTestEnv]]
        when(epochStateMock.epoch) thenReturn anEpoch
        val (context, stateTransferBehavior) =
          createStateTransferBehavior(preConfiguredInitialEpochState = Some(_ => epochStateMock))
        implicit val ctx: ContextType = context

        stateTransferBehavior.receive(Consensus.Init.KickOff)

        verify(epochStateMock, times(1)).notifyEpochCancellationToSegments(EpochNumber(1))

        succeed
      }
    }

    "all segments confirm cancelling the epoch" should {
      "start state transfer" in {
        forAll(List(StateTransferType.Catchup, StateTransferType.Onboarding)) { stateTransferType =>
          val epochStateMock = mock[EpochState[ProgrammableUnitTestEnv]]
          when(epochStateMock.epoch) thenReturn anEpoch
          val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
          when(stateTransferManagerMock.inStateTransfer) thenReturn false
          val epochStoreMock = mock[EpochStore[ProgrammableUnitTestEnv]]
          when(epochStoreMock.latestEpoch(includeInProgress = eqTo(false))(any[TraceContext]))
            .thenReturn(() => Some(anEpochStoreEpoch))
          val (context, stateTransferBehavior) =
            createStateTransferBehavior(
              preConfiguredInitialEpochState = Some(_ => epochStateMock),
              maybeStateTransferManager = Some(stateTransferManagerMock),
              epochStore = epochStoreMock,
              stateTransferType = stateTransferType,
            )
          implicit val ctx: ContextType = context

          stateTransferBehavior.receive(Consensus.SegmentCancelledEpoch)

          verify(stateTransferManagerMock, never).startCatchUp(
            any[Membership],
            any[CryptoProvider[ProgrammableUnitTestEnv]],
            any[EpochStore.Epoch],
            any[EpochNumber],
          )(any[String => Nothing])(any[ContextType], any[TraceContext])

          stateTransferBehavior.receive(Consensus.SegmentCancelledEpoch)

          stateTransferType match {
            case StateTransferType.Onboarding =>
              verify(epochStoreMock, times(1)).startEpoch(anEpoch.info)
            case StateTransferType.Catchup =>
              verify(epochStoreMock, never).startEpoch(any[EpochInfo])(any[TraceContext])
              verify(stateTransferManagerMock, times(1)).startCatchUp(
                eqTo(anEpoch.currentMembership),
                any[CryptoProvider[ProgrammableUnitTestEnv]],
                eqTo(anEpochStoreEpoch),
                eqTo(anEpoch.info.number),
              )(any[String => Nothing])(any[ContextType], any[TraceContext])
          }

          succeed
        }
      }
    }

    "receiving a state transfer message" should {
      "hand it to the state transfer manager" in {
        val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
        val epochStoreMock = mock[EpochStore[ProgrammableUnitTestEnv]]
        val epochStateEpoch = EpochState.Epoch(
          anEpochStoreEpoch.info,
          aTopologyInfo.currentMembership,
          aTopologyInfo.previousMembership,
        )
        when(epochStoreMock.latestEpoch(any[Boolean])(any[TraceContext]))
          .thenReturn(() => Some(anEpochStoreEpoch))
        when(epochStoreMock.loadEpochProgress(eqTo(epochStateEpoch))(any[TraceContext]))
          .thenReturn(() => EpochInProgress())
        when(
          stateTransferManagerMock.handleStateTransferMessage(
            any[Consensus.StateTransferMessage],
            any[OrderingTopologyInfo[ProgrammableUnitTestEnv]],
            any[EpochStore.Epoch],
            any[EpochInfo],
          )(any[String => Nothing])(any[ContextType], any[TraceContext])
        ) thenReturn StateTransferMessageResult.Continue
        val (context, stateTransferBehavior) =
          createStateTransferBehavior(
            maybeStateTransferManager = Some(stateTransferManagerMock),
            epochStore = epochStoreMock,
          )
        implicit val ctx: ContextType = context

        val aStateTransferMessage = BlockStored(aCommitCert, anEpochInfo, myId)
        stateTransferBehavior.receive(aStateTransferMessage)

        verify(stateTransferManagerMock, times(1)).handleStateTransferMessage(
          eqTo(aStateTransferMessage),
          eqTo(aTopologyInfo),
          eqTo(anEpochStoreEpoch),
          eqTo(anEpochInfo),
        )(any[String => Nothing])(any[ContextType], any[TraceContext])

        succeed
      }
    }

    "handling a 'Continue' result of processing a state transfer message" should {
      "do nothing" in {
        val (context, stateTransferBehavior) = createStateTransferBehavior()
        implicit val ctx: ContextType = context

        stateTransferBehavior.handleStateTransferMessageResult(
          StateTransferMessageResult.Continue,
          "aMessageType",
        )

        context.runPipedMessages() shouldBe empty
        context.extractSelfMessages() shouldBe empty
        context.extractBecomes() shouldBe empty
        context.delayedMessages shouldBe empty
      }
    }

    "handling a 'NothingToTransfer' result of processing a state transfer message" should {
      "retry state transfer if a new epoch topology message has not been received, " +
        "and the end epoch has not yet been transferred" in {
          Table(
            ("new epoch topology message", "minimum state transfer end epoch"),
            (None, None),
            (
              Some(
                Consensus.NewEpochMembership(
                  EpochNumber.First,
                  aMembership,
                  aFakeCryptoProviderInstance,
                )
              ),
              Some(EpochNumber(7)),
            ),
          ).forEvery { (newEpochTopologyMessage, minimumEndEpoch) =>
            val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
            val epochStoreMock = mock[EpochStore[ProgrammableUnitTestEnv]]
            val epochStateEpoch = EpochState.Epoch(
              anEpochStoreEpoch.info,
              aTopologyInfo.currentMembership,
              aTopologyInfo.previousMembership,
            )
            when(epochStoreMock.latestEpoch(any[Boolean])(any[TraceContext]))
              .thenReturn(() => Some(anEpochStoreEpoch))
            when(epochStoreMock.loadEpochProgress(eqTo(epochStateEpoch))(any[TraceContext]))
              .thenReturn(() => EpochInProgress())
            val catchupDetectorMock = mock[CatchupDetector]
            when(catchupDetectorMock.currentTarget(EpochNumber(1))).thenReturn(minimumEndEpoch)
            val (context, stateTransferBehavior) =
              createStateTransferBehavior(
                epochStore = epochStoreMock,
                maybeCatchupDetector = Some(catchupDetectorMock),
                maybeStateTransferManager = Some(stateTransferManagerMock),
              )
            implicit val ctx: ContextType = context

            stateTransferBehavior.maybeLastReceivedEpochTopology = newEpochTopologyMessage

            val epochNumber = anEpochStoreEpoch.info.number
            stateTransferBehavior.handleStateTransferMessageResult(
              StateTransferMessageResult.NothingToStateTransfer(otherIds.head),
              "aMessageType",
            )

            verify(stateTransferManagerMock, times(1)).stateTransferNewEpoch(
              eqTo(epochNumber),
              eqTo(aMembership),
              eqTo(aFakeCryptoProviderInstance),
              nodesThatTimedOut = eqTo(Seq(otherIds.head)),
              eqTo(minimumEndEpoch),
            )(any[String => Nothing])(eqTo(ctx), any[TraceContext])
            succeed
          }
        }
    }

    "transition back to consensus mode if a new epoch topology message is set, " +
      "and transferred at least up to the minimum end epoch if it's defined" in {
        Table(
          "minimum state transfer end epoch",
          None,
          Some(EpochNumber(anEpochInfo.number)), // the same as the "current epoch", see below
        ).forEvery { minimumEndEpoch =>
          val catchupDetector = mock[CatchupDetector]
          val epochStoreMock = mock[EpochStore[ProgrammableUnitTestEnv]]
          val p2pNetworkOutModuleRefMock = mock[ModuleRef[P2PNetworkOut.Message]]
          val epochStateEpoch = EpochState.Epoch(
            anEpochInfo,
            aTopologyInfo.currentMembership,
            aTopologyInfo.previousMembership,
          )
          when(catchupDetector.currentTarget(anEpochInfo.number)).thenReturn(minimumEndEpoch)
          when(epochStoreMock.latestEpoch(any[Boolean])(any[TraceContext]))
            .thenReturn(() => Some(anEpochStoreEpoch))
          when(epochStoreMock.loadEpochProgress(eqTo(epochStateEpoch))(any[TraceContext]))
            .thenReturn(() => EpochInProgress())
          val (context, stateTransferBehavior) =
            createStateTransferBehavior(
              epochStore = epochStoreMock,
              maybeCatchupDetector = Some(catchupDetector),
              p2pNetworkOutModuleRef = p2pNetworkOutModuleRefMock,
            )
          implicit val ctx: ContextType = context

          stateTransferBehavior.maybeLastReceivedEpochTopology = Some(
            Consensus.NewEpochMembership(
              EpochNumber.First,
              aMembership,
              aFakeCryptoProviderInstance,
            )
          )

          stateTransferBehavior.handleStateTransferMessageResult(
            StateTransferMessageResult.NothingToStateTransfer(otherIds.head),
            "aMessageType",
          )

          verify(p2pNetworkOutModuleRefMock, times(1)).asyncSend(
            eqTo(
              P2PNetworkOut.EndWorkflow(stateTransferBehavior.workflowId)
            )
          )(any[TraceContext], any[MetricsContext])

          val becomes = context.extractBecomes()
          val aTopologyInfoWithPV = aTopologyInfo
          inside(becomes) {
            case Seq(
                  consensusModule @ IssConsensusModule(
                    None, // snapshotAdditionalInfo
                    `aTopologyInfoWithPV`,
                    futurePbftMessageQueue,
                    Some(Seq()), // queuedConsensusMessages
                  )
                ) if futurePbftMessageQueue.isEmpty =>
              // A successful check below means that the new epoch topology message has been resent
              //  and processed by the Consensus module.
              consensusModule.isInitComplete shouldBe true
          }
        }
      }
  }

  "receiving a new epoch topology message" should {
    "store the new epoch and update availability topology" in {
      val epochStoreMock = mock[EpochStore[ProgrammableUnitTestEnv]]
      when(epochStoreMock.latestEpoch(anyBoolean)(anyTraceContext)) thenReturn (() =>
        Some(anEpochStoreEpoch)
      )
      val epochStateEpoch = EpochState.Epoch(
        anEpochStoreEpoch.info,
        aTopologyInfo.currentMembership,
        aTopologyInfo.previousMembership,
      )
      when(epochStoreMock.loadEpochProgress(eqTo(epochStateEpoch))(anyTraceContext))
        .thenReturn(() => EpochInProgress())
      val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
      val availabilityMock = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
      val (context, stateTransferBehavior) =
        createStateTransferBehavior(
          epochStore = epochStoreMock,
          maybeStateTransferManager = Some(stateTransferManagerMock),
          availabilityModuleRef = availabilityMock,
        )
      implicit val ctx: ContextType = context

      val startEpochNumber = anEpochInfo.number
      val newEpochNumber = EpochNumber(startEpochNumber + 1)
      val newEpoch = EpochInfo(
        newEpochNumber,
        BlockNumber(11L),
        TestEpochLength,
        TestBootstrapTopologyActivationTime,
      )

      stateTransferBehavior.receive(
        Consensus.NewEpochMembership(
          newEpochNumber,
          aMembership,
          aFakeCryptoProviderInstance,
        )
      )

      verify(stateTransferManagerMock, times(1)).emitEpochTransferLatency(eqTo(startEpochNumber))(
        any[TraceContext]
      )
      verify(epochStoreMock, times(1)).completeEpoch(startEpochNumber)
      verify(epochStoreMock, times(1)).startEpoch(newEpoch)
      verify(availabilityMock, times(1)).asyncSend(
        Availability.Consensus.UpdateTopology[ProgrammableUnitTestEnv](
          aMembership,
          newEpochNumber,
          DelegationCryptoProvider(aFakeCryptoProviderInstance, aFakeCryptoProviderInstance),
        )
      )

      succeed
    }

    "receiving an internal new epoch stored message" should {
      "set the epoch state, communicate the membership to the P2P output module, " +
        "clean up the postponed message queue, and start state-transferring the epoch" in {
          val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
          val p2pNetworkOutputBuffer = new collection.mutable.ArrayBuffer[P2PNetworkOut.Message]
          val (context, stateTransferBehavior) =
            createStateTransferBehavior(
              maybeStateTransferManager = Some(stateTransferManagerMock),
              p2pNetworkOutModuleRef = fakeRecordingModule(p2pNetworkOutputBuffer),
            )
          implicit val ctx: ContextType = context

          val underlyingMessage = mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
          when(underlyingMessage.blockMetadata).thenReturn(
            BlockMetadata(
              EpochNumber(anEpochInfo.number - 1L), // outdated message
              BlockNumber.First,
            )
          )
          when(underlyingMessage.getCryptographicEvidence).thenReturn(
            ByteString.copyFromUtf8("some-kind-of-message")
          )
          val signedMessage = underlyingMessage.fakeSign
          stateTransferBehavior.postponedConsensusMessages
            .enqueue(
              otherId,
              Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage(signedMessage),
            )

          stateTransferBehavior.receive(
            Consensus.NewEpochStored(
              anEpochInfo,
              aMembership,
              aFakeCryptoProviderInstance,
            )
          )

          p2pNetworkOutputBuffer should contain only P2PNetworkOut.Network.TopologyUpdate(
            aMembership
          )

          // Should have set the new epoch state.
          stateTransferBehavior should matchPattern {
            case StateTransferBehavior(
                  _,
                  _,
                  `anEpochInfo`,
                  _,
                ) =>
          }

          stateTransferBehavior.postponedConsensusMessages.dump shouldBe empty

          verify(stateTransferManagerMock, times(1)).stateTransferNewEpoch(
            eqTo(anEpochInfo.number),
            eqTo(aMembership),
            eqTo(aFakeCryptoProviderInstance),
            nodesThatTimedOut = eqTo(Seq.empty),
            eqTo(None),
          )(any[String => Nothing])(eqTo(ctx), any[TraceContext])

          succeed
        }
    }
  }

  "receiving an unhandled message" should {
    "enqueue it for later" in {
      val catchupDetector = mock[CatchupDetector]
      val (context, stateTransferBehavior) = createStateTransferBehavior(
        maybeCatchupDetector = Some(catchupDetector)
      )
      implicit val ctx: ContextType = context

      // PbftUnverifiedNetworkMessage
      val underlyingMessage = mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
      when(underlyingMessage.actualSender).thenReturn(Some(otherId))
      when(underlyingMessage.from).thenReturn(otherId)
      when(underlyingMessage.blockMetadata).thenReturn(
        BlockMetadata(EpochNumber(7L), BlockNumber(100L))
      )
      when(underlyingMessage.getCryptographicEvidence).thenReturn(
        ByteString.copyFromUtf8("this-is-the-fake-bytes-for-underlying-message-1")
      )
      val signedMessage = underlyingMessage.fakeSign
      val pbftUnverifiedNetworkMessage =
        Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage(signedMessage)
      stateTransferBehavior.receive(pbftUnverifiedNetworkMessage)
      verify(catchupDetector).updateLatestKnownNodeEpoch(otherId, EpochNumber(7L))

      // PbftUnverifiedNetworkMessage with different actualSender
      val underlyingMessageDifferentSender =
        mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
      when(underlyingMessageDifferentSender.actualSender).thenReturn(Some(otherId2))
      when(underlyingMessageDifferentSender.from).thenReturn(otherId)
      when(underlyingMessageDifferentSender.blockMetadata).thenReturn(
        BlockMetadata(EpochNumber(7L), BlockNumber(100L))
      )
      when(underlyingMessageDifferentSender.getCryptographicEvidence).thenReturn(
        ByteString.copyFromUtf8("this-is-the-fake-bytes-for-underlying-message-different-sender")
      )
      val signedMessageDifferentSender = underlyingMessageDifferentSender.fakeSign
      val pbftUnverifiedNetworkMessageDifferentSender =
        Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage(signedMessageDifferentSender)
      stateTransferBehavior.receive(pbftUnverifiedNetworkMessageDifferentSender)
      // since actualSender != from, we don't use this for catchup, but it will be enqueued
      verifyZeroInteractions(catchupDetector)

      // PbftVerifiedNetworkMessage
      val underlyingMessage2 = mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
      when(underlyingMessage2.from).thenReturn(otherId)
      when(underlyingMessage2.getCryptographicEvidence).thenReturn(
        ByteString.copyFromUtf8("this-is-the-fake-bytes-for-underlying-message-2")
      )
      val signedMessage2 = underlyingMessage2.fakeSign
      val pbftVerifiedNetworkMessage =
        Consensus.ConsensusMessage.PbftVerifiedNetworkMessage(signedMessage2)
      stateTransferBehavior.receive(pbftVerifiedNetworkMessage)

      // A different message
      val anotherMessage =
        Consensus.ConsensusMessage.BlockOrdered(
          OrderedBlock(aCommitCert.blockMetadata, batchRefs = Seq.empty, CanonicalCommitSet.empty),
          aCommitCert,
          hasCompletedLedSegment = false,
        )
      stateTransferBehavior.receive(anotherMessage)

      type PostponedMessage = Consensus.Message[ProgrammableUnitTestEnv]
      val expectedMessages =
        Seq[PostponedMessage](
          pbftUnverifiedNetworkMessage,
          pbftUnverifiedNetworkMessageDifferentSender,
          pbftVerifiedNetworkMessage,
          anotherMessage,
        )

      stateTransferBehavior.postponedConsensusMessages.dump should contain theSameElementsInOrderAs expectedMessages

      // check that we attribute in the queue to actualSender
      stateTransferBehavior.postponedConsensusMessages.dumpPerNode shouldBe
        Map[BftNodeId, Seq[PostponedMessage]](
          BftNodeId("") -> Seq(anotherMessage),
          otherId -> Seq[PostponedMessage](
            pbftUnverifiedNetworkMessage,
            pbftVerifiedNetworkMessage,
          ),
          otherId2 -> Seq(pbftUnverifiedNetworkMessageDifferentSender),
        )
    }
  }

  private def createStateTransferBehavior(
      pbftMessageQueue: FairBoundedQueue[Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage] =
        new FairBoundedQueue(
          BftBlockOrdererConfig.DefaultConsensusQueueMaxSize,
          BftBlockOrdererConfig.DefaultConsensusQueuePerNodeQuota,
          budgetProvider = BudgetProvider.NoLimitBudgetProvider,
        ),
      availabilityModuleRef: ModuleRef[Availability.Message[ProgrammableUnitTestEnv]] =
        fakeModuleExpectingSilence,
      outputModuleRef: ModuleRef[Output.Message[ProgrammableUnitTestEnv]] =
        fakeModuleExpectingSilence,
      p2pNetworkOutModuleRef: ModuleRef[P2PNetworkOut.Message] = fakeModuleExpectingSilence,
      topologyInfo: OrderingTopologyInfo[ProgrammableUnitTestEnv] = aTopologyInfo,
      epochStore: EpochStore[ProgrammableUnitTestEnv] =
        new InMemoryUnitTestEpochStore[ProgrammableUnitTestEnv],
      preConfiguredInitialEpochState: Option[
        ContextType => EpochState[ProgrammableUnitTestEnv]
      ] = None,
      segmentModuleFactoryFunction: () => ModuleRef[ConsensusSegment.Message] = () =>
        fakeIgnoringModule,
      maybeStateTransferManager: Option[StateTransferManager[ProgrammableUnitTestEnv]] = None,
      maybeCatchupDetector: Option[CatchupDetector] = None,
      stateTransferType: StateTransferType = StateTransferType.Catchup,
  ): (ContextType, StateTransferBehavior[ProgrammableUnitTestEnv]) = {
    implicit val context: ContextType = new ProgrammableUnitTestContext

    implicit val metricsContext: MetricsContext = MetricsContext.Empty
    implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()

    val dependencies = ConsensusModuleDependencies[ProgrammableUnitTestEnv](
      availabilityModuleRef,
      outputModuleRef,
      p2pNetworkOutModuleRef,
    )

    val latestCompletedEpochFromStore =
      epochStore
        .latestEpoch(includeInProgress = false)(TraceContext.empty)()
        .getOrElse(Bootstrap.bootstrapEpoch(TestBootstrapTopologyActivationTime))

    val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

    val initialEpochState =
      preConfiguredInitialEpochState
        .map(_(context))
        .getOrElse {
          val latestEpochFromStore =
            epochStore
              .latestEpoch(includeInProgress = true)(TraceContext.empty)()
              .getOrElse(Bootstrap.bootstrapEpoch(TestBootstrapTopologyActivationTime))
          val epoch = EpochState.Epoch(
            latestEpochFromStore.info,
            topologyInfo.currentMembership,
            topologyInfo.previousMembership,
          )
          val segmentModuleRefFactory = createSegmentModuleRefFactory(segmentModuleFactoryFunction)(
            context,
            epoch,
            failingCryptoProvider,
            latestCompletedEpochFromStore.lastBlockCommits,
            epochStore.loadEpochProgress(epoch)(TraceContext.empty)(),
            traceContext,
          )
          new EpochState[ProgrammableUnitTestEnv](
            epoch,
            clock,
            abort = fail(_),
            metrics,
            segmentModuleRefFactory,
            loggerFactory = loggerFactory,
            timeouts = timeouts,
          )
        }

    val initialState = StateTransferBehavior.InitialState(
      stateTransferStartEpoch = latestCompletedEpochFromStore.info.number,
      aTopologyInfo,
      initialEpochState,
      latestCompletedEpochFromStore,
      pbftMessageQueue,
    )
    val moduleRefFactory = createSegmentModuleRefFactory(segmentModuleFactoryFunction)

    context ->
      new StateTransferBehavior(
        initialState,
        stateTransferType,
        maybeCatchupDetector.getOrElse(
          new DefaultCatchupDetector(topologyInfo.currentMembership, loggerFactory)
        ),
        epochStore,
        clock,
        metrics,
        moduleRefFactory,
        dependencies,
        loggerFactory,
        timeouts,
      )(maybeStateTransferManager)
  }

  def createSegmentModuleRefFactory(
      segmentModuleFactoryFunction: () => ModuleRef[ConsensusSegment.Message]
  ): SegmentModuleRefFactory[ProgrammableUnitTestEnv] =
    new SegmentModuleRefFactory[ProgrammableUnitTestEnv] {
      override def apply(
          _context: ContextType,
          epoch: EpochState.Epoch,
          cryptoProvider: CryptoProvider[ProgrammableUnitTestEnv],
          latestCompletedEpochLastCommits: Seq[SignedMessage[Commit]],
          epochInProgress: EpochStore.EpochInProgress,
          _traceContext: TraceContext,
      )(
          segmentState: SegmentState,
          metricsAccumulator: EpochMetricsAccumulator,
      ): ModuleRef[ConsensusSegment.Message] = segmentModuleFactoryFunction()
    }
}

object StateTransferBehaviorTest {

  private val TestEpochLength = EpochLength(10L)

  private val anEpochInfo: EpochInfo = EpochInfo(
    EpochNumber(1),
    BlockNumber(1),
    TestEpochLength,
    TopologyActivationTime(CantonTimestamp.Epoch),
  )
  private val otherId: BftNodeId = BftNodeId("other")
  private val otherId2: BftNodeId = BftNodeId("other2")
  private def aMembership(implicit pv: ProtocolVersion) =
    MembershipForTesting(myId, otherNodes = Set(otherId), epochLength = TestEpochLength)
  private def anEpoch(implicit pv: ProtocolVersion) = EpochState.Epoch(
    anEpochInfo,
    currentMembership = aMembership,
    previousMembership = aMembership,
  )
  private val anEpochStoreEpoch = EpochStore.Epoch(anEpochInfo, Seq.empty)

  private def anOrderingTopology(implicit pv: ProtocolVersion) = aMembership.orderingTopology
  private val aFakeCryptoProviderInstance: CryptoProvider[ProgrammableUnitTestEnv] =
    failingCryptoProvider
  private def aTopologyInfo(implicit pv: ProtocolVersion) =
    OrderingTopologyInfo[ProgrammableUnitTestEnv](
      myId,
      currentTopology = anOrderingTopology,
      currentCryptoProvider = aFakeCryptoProviderInstance,
      currentLeaders = aMembership.leaders,
      currentBlacklistedNodes = Seq.empty,
      previousTopology = anOrderingTopology, // Not relevant
      previousCryptoProvider = aFakeCryptoProviderInstance,
      previousLeaders = aMembership.leaders,
      previousBlacklistedNodes = Seq.empty,
    )

  private def aCommitCert(implicit synchronizerProtocolVersion: ProtocolVersion) =
    CommitCertificate(
      PrePrepare
        .create(
          blockMetadata = BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
          viewNumber = ViewNumber.First,
          block = OrderingBlock.empty,
          canonicalCommitSet = CanonicalCommitSet.empty,
          from = myId,
        )
        .fakeSign,
      commits = Seq.empty,
    )
}
