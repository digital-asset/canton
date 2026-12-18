// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.HasExecutionContext
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose, TestSignatures}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.{LogEntry, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultEpochLength
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap.{
  BootstrapEpochNumber,
  bootstrapEpoch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.{
  Block,
  EpochInProgress,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.memory.GenericInMemoryEpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.{
  Bootstrap,
  EpochStore,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.retransmissions.RetransmissionsManager
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer.{
  CatchupDetector,
  DefaultCatchupDetector,
  StateTransferBehavior,
  StateTransferManager,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.memory.GenericInMemoryOutputMetadataStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  BaseIgnoringUnitTestEnv,
  FakePipeToSelfCellUnitTestEnv,
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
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
  OrderedBlock,
  OrderedBlockForOutput,
  OrderingMode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.snapshot.{
  NodeActiveAt,
  SequencerSnapshotAdditionalInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  OrderingTopologyForTesting,
  OrderingTopologyInfo,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.ConsensusMessage.{
  CompleteEpochStored,
  PbftUnverifiedNetworkMessage,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.{
  Internal,
  NewEpochMembership,
  NewEpochStored,
  ProtocolMessage,
  RetransmissionsMessage,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  PrePrepare,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.{
  EpochStatus,
  SegmentStatus,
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
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.scalatest.TryValues
import org.scalatest.exceptions.TestFailedException
import org.scalatest.wordspec.AsyncWordSpec
import org.slf4j.event.Level
import org.slf4j.event.Level.ERROR

import java.time.Instant
import scala.collection.mutable.ArrayBuffer
import scala.util.Try

class IssConsensusModuleTest
    extends AsyncWordSpec
    with BftSequencerBaseTest
    with HasExecutionContext {

  import IssConsensusModuleTest.*

  private val clock = new SimClock(loggerFactory = loggerFactory)

  private implicit val config: BftBlockOrdererConfig = BftBlockOrdererConfig()

  private val blockOrder4Nodes =
    Iterator.continually(allIds).flatten.take(DefaultEpochLength.toInt).toSeq
  private val blockMetadata4Nodes = blockOrder4Nodes.zipWithIndex.map { case (_, blockNum) =>
    BlockMetadata.mk(EpochNumber.First, blockNum.toLong)
  }

  "IssConsensusModule" when {

    "not yet started via explicit signal" should {
      "queue incoming messages and not produce any outgoing messages" in {
        val (context, consensus) = createIssConsensusModule()
        implicit val ctx: ContextType = context
        consensus.receive(
          Consensus.LocalAvailability.ProposalCreated(BlockNumber.First, oneRequestOrderingBlock)
        )
        // verifies that no ModuleRef receives any messages from Consensus
        succeed
      }
    }

    "a new ordering topology is received" should {

      "do nothing if the previous epoch hasn't been completed" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )
        when(epochStore.latestEpoch(anyBoolean)(any[TraceContext]))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(
              newEpochState(
                latestCompletedEpochFromStore,
                _,
              )
            ),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)
        consensus.receive(
          Consensus.NewEpochMembership(
            EpochNumber(2L),
            aMembership,
            failingCryptoProvider,
          )
        )

        verify(epochStore, never).startEpoch(any[EpochInfo])(any[TraceContext])
        succeed
      }

      "start a new epoch when it hasn't been started only if the node is part of the topology" in {
        Table(
          ("topology nodes", "startEpoch calls count"),
          (allIds, times(1)),
          (otherIds, never),
        ).forEvery { case (nodes, expectedStartEpochCalls) =>
          val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
          val latestTopologyActivationTime = TopologyActivationTime(aTimestamp)
          val latestCompletedEpochFromStore = EpochStore.Epoch(
            EpochInfo(
              EpochNumber.First,
              BlockNumber.First,
              epochLength,
              latestTopologyActivationTime,
            ),
            Seq.empty,
          )

          when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
            .thenReturn(() => Some(latestCompletedEpochFromStore))
          when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

          val (context, consensus) =
            createIssConsensusModule(
              epochStore = epochStore,
              preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
            )
          implicit val ctx: ContextType = context

          // emulate time advancing for the next epoch's ordering topology activation
          val nextTopologyActivationTime =
            TopologyActivationTime(latestTopologyActivationTime.value.immediateSuccessor)

          consensus.receive(Consensus.Start)
          consensus.receive(
            Consensus.NewEpochMembership(
              EpochNumber(1L),
              Membership(
                myId,
                OrderingTopologyForTesting(
                  nodes = nodes.toSet,
                  activationTime = nextTopologyActivationTime,
                ),
                leaders = allIds,
                blacklistedNodes = Seq.empty,
              ),
              failingCryptoProvider,
            )
          )

          verify(epochStore, expectedStartEpochCalls).startEpoch(
            latestCompletedEpochFromStore.info
              .next(epochLength, nextTopologyActivationTime)
          )
          succeed
        }
      }

      "inform availability of the new topology even if the node is blacklisted" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )
        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.startEpoch(any[EpochInfo])(anyTraceContext)).thenReturn(() => ())

        val availabilityBuffer =
          new ArrayBuffer[Availability.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val (context, consensus) =
          createIssConsensusModule(
            availabilityModuleRef = fakeRecordingModule(availabilityBuffer),
            p2pNetworkOutModuleRef = fakeIgnoringModule,
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
            maybeRetransmissionsManager =
              Some(mock[RetransmissionsManager[ProgrammableUnitTestEnv]]),
          )
        implicit val ctx: ContextType = context

        val newMembership = Membership(
          myId,
          OrderingTopologyForTesting(
            nodes = allIds.toSet,
            activationTime = TopologyActivationTime(aTimestamp.immediateSuccessor),
          ),
          leaders = otherIds,
          blacklistedNodes = Seq(myId),
        )

        consensus.receive(Consensus.Start)
        consensus.receive(NewEpochMembership(EpochNumber(1L), newMembership, failingCryptoProvider))
        context.runPipedMessagesAndReceiveOnModule(consensus)

        availabilityBuffer.toSeq.collect {
          case Availability.Consensus.UpdateTopology(membership, _, _) =>
            membership
        } should contain(newMembership)
      }

      "start segment modules only once after restart with delayed Start signal" in {
        val segmentModuleMock = mock[ModuleRef[ConsensusSegment.Message]]
        val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
        when(stateTransferManagerMock.inStateTransfer).thenReturn(true)
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val cryptoProvider = failingCryptoProvider[ProgrammableUnitTestEnv]

        val aStartEpoch =
          aBootstrapEpoch.info.next(epochLength, TestBootstrapTopologyActivationTime)
        val newEpochInfo =
          aStartEpoch.next(epochLength, TestBootstrapTopologyActivationTime)
        val membership =
          Membership(
            myId,
            anOrderingTopology.copy(activationTime = TestBootstrapTopologyActivationTime),
            leaders = allIds,
            blacklistedNodes = Seq.empty,
          )
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo.forTesting(
            aStartEpoch.number,
            aStartEpoch.startBlockNumber,
            aStartEpoch.length,
          ),
          Seq.empty,
        )
        val epochStateEpoch =
          EpochState.Epoch(
            latestCompletedEpochFromStore.info,
            currentMembership = membership,
            previousMembership = membership,
          )
        val completedBlocks: Seq[Block] =
          (aStartEpoch.startBlockNumber until aStartEpoch.startBlockNumber + epochLength).map {
            idx =>
              val blockNum = BlockNumber(idx)
              val pp = PrePrepare
                .create(
                  BlockMetadata(aStartEpoch.number, blockNum),
                  ViewNumber.First,
                  OrderingBlock.empty,
                  CanonicalCommitSet.empty,
                  myId,
                )
                .fakeSign
              Block(
                aStartEpoch.number,
                blockNum,
                CommitCertificate(pp, Seq.empty),
              )
          }

        when(epochStore.latestEpoch(includeInProgress = eqTo(false))(any[TraceContext]))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.latestEpoch(includeInProgress = eqTo(true))(any[TraceContext]))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.loadEpochProgress(epochStateEpoch)).thenReturn(() =>
          EpochInProgress(
            completedBlocks = completedBlocks,
            pbftMessagesForIncompleteBlocks = Seq.empty,
          )
        )
        when(epochStore.completeEpoch(aStartEpoch.number)).thenReturn(() => ())
        when(epochStore.startEpoch(any[EpochInfo])(any[TraceContext])).thenReturn(() => ())

        val (context, consensus) =
          createIssConsensusModule(
            availabilityModuleRef = fakeIgnoringModule,
            p2pNetworkOutModuleRef = fakeIgnoringModule,
            segmentModuleFactoryFunction = _ => segmentModuleMock,
            epochStore = epochStore,
            completedBlocks = completedBlocks,
            maybeOnboardingStateTransferManager = Some(stateTransferManagerMock),
            resolveAwaits = true,
          )
        implicit val ctx: ContextType = context

        consensus.receive(
          Consensus.NewEpochMembership(
            newEpochInfo.number,
            membership,
            cryptoProvider,
          )
        )
        context.runPipedMessages() shouldBe empty

        consensus.receive(Consensus.Start)
        context.extractSelfMessages().foreach(consensus.receive)
        context.runPipedMessagesThenVerifyAndReceiveOnModule(consensus) { msg =>
          msg shouldBe Consensus.NewEpochStored(
            newEpochInfo,
            membership,
            cryptoProvider,
          )
        }

        verify(segmentModuleMock, times(membership.orderingTopology.nodes.size))
          .asyncSend(ConsensusSegment.Start)
        succeed
      }

      "do nothing if a new epoch is already in progress" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo.forTesting(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
          ),
          Seq.empty,
        )
        when(
          epochStore.latestEpoch(includeInProgress = eqTo(false))(
            any[TraceContext]
          )
        )
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(
          epochStore.latestEpoch(includeInProgress = eqTo(true))(
            any[TraceContext]
          )
        )
          .thenReturn(() =>
            Some(
              EpochStore.Epoch(
                latestCompletedEpochFromStore.info
                  .next(epochLength, TestBootstrapTopologyActivationTime),
                Seq.empty,
              )
            )
          )
        val activeStartingEpochInfo =
          latestCompletedEpochFromStore.info.next(
            epochLength,
            TestBootstrapTopologyActivationTime,
          )
        val epochStateEpoch =
          EpochState.Epoch(
            activeStartingEpochInfo,
            currentMembership = aMembership,
            previousMembership = aMembership,
          )
        when(epochStore.loadEpochProgress(epochStateEpoch)).thenReturn(() =>
          EpochStore.EpochInProgress(
            Seq.empty,
            Seq.empty,
          )
        )
        when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

        val (context, consensus) =
          createIssConsensusModule(epochStore = epochStore)
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)
        consensus.receive(
          Consensus.NewEpochMembership(
            EpochNumber(1L),
            aMembership,
            failingCryptoProvider,
          )
        )

        verify(epochStore, never).startEpoch(any[EpochInfo])(any[TraceContext])
        succeed
      }

      "abort if the current epoch state is behind the last completed epoch" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )
        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(
              newEpochState(
                EpochStore.Epoch(
                  aBootstrapEpoch.info,
                  Seq.empty,
                ),
                _,
              )
            ),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)

        assertThrows[TestFailedException](
          loggerFactory.assertLogs(
            consensus.receive(
              Consensus.NewEpochMembership(
                EpochNumber(1L),
                aMembership,
                failingCryptoProvider,
              )
            ),
            log => {
              log.level shouldBe ERROR
              log.message should include("the current epoch number is neither")
            },
          )
        )
      }
    }

    "completing an epoch" should {

      "start a new epoch if its topology has already been received but only if the node is part of the topology" in {
        Table(
          ("topology nodes", "startEpoch calls count"),
          (allIds, times(1)),
          (otherIds, never),
        ).forEvery { case (nodes, expectedStartEpochCalls) =>
          val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
          val latestTopologyActivationTime = TopologyActivationTime(aTimestamp)
          val latestCompletedEpochFromStore = EpochStore.Epoch(
            EpochInfo(
              EpochNumber.First,
              BlockNumber.First,
              epochLength,
              latestTopologyActivationTime,
            ),
            Seq.empty,
          )

          when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
            .thenReturn(() => Some(latestCompletedEpochFromStore))
          when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

          // emulate time advancing for the next epoch's ordering topology activation
          val nextTopologyActivationTime =
            TopologyActivationTime(latestTopologyActivationTime.value.immediateSuccessor)

          val (context, consensus) =
            createIssConsensusModule(
              epochStore = epochStore,
              preConfiguredInitialEpochState =
                Some(newEpochState(latestCompletedEpochFromStore, _)),
              newEpochTopology = Some(
                NewEpochMembership(
                  EpochNumber(1L),
                  Membership(
                    myId,
                    OrderingTopologyForTesting(
                      nodes = nodes.toSet,
                      activationTime = nextTopologyActivationTime,
                    ),
                    leaders = nodes,
                    blacklistedNodes = Seq.empty,
                  ),
                  failingCryptoProvider,
                )
              ),
            )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)
          consensus.receive(CompleteEpochStored(latestCompletedEpochFromStore, Seq.empty))

          verify(epochStore, expectedStartEpochCalls).startEpoch(
            latestCompletedEpochFromStore.info
              .next(epochLength, nextTopologyActivationTime)
          )
          succeed
        }
      }

      "schedule a warning timer when topology for the next epoch is missing" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )

        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)
        consensus.receive(CompleteEpochStored(latestCompletedEpochFromStore, Seq.empty))

        context.lastDelayedMessage.map(_._2) shouldBe Some(
          Internal.WarnWaitingForNewEpochMembership
        )
      }

      "cancel the warning timer when a new topology arrives" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )

        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)
        consensus.receive(CompleteEpochStored(latestCompletedEpochFromStore, Seq.empty))

        consensus.receive(
          Consensus.NewEpochMembership(
            EpochNumber.First,
            aMembership,
            failingCryptoProvider,
          )
        )

        context.lastCancelledEvent.map(_._2) shouldBe Some(
          Internal.WarnWaitingForNewEpochMembership
        )
      }

      "emit a warning when the topology wait timer fires" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )

        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)
        consensus.receive(CompleteEpochStored(latestCompletedEpochFromStore, Seq.empty))

        assertLogs(
          context.runOneDelayedMessage(consensus),
          log => {
            log.level shouldBe Level.WARN
            log.message should include("Waiting for new membership after epoch completion")
          },
        ) shouldBe ()
      }
    }

    "completing state transfer" should {
      "complete init, dequeue all messages, and process the new epoch topology message" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestTopologyActivationTime = TopologyActivationTime(aTimestamp)
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            epochLength,
            latestTopologyActivationTime,
          ),
          Seq.empty,
        )

        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

        val futurePbftMessageQueue
            : FairBoundedQueue[Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage] =
          new FairBoundedQueue(
            BftBlockOrdererConfig.DefaultConsensusQueueMaxSize,
            BftBlockOrdererConfig.DefaultConsensusQueuePerNodeQuota,
            budgetProvider = BudgetProvider.NoLimitBudgetProvider,
          )
        val aDummyMessage = Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage(
          ConsensusSegment.ConsensusMessage.ViewChange
            .create(
              BlockMetadata(EpochNumber.First, BlockNumber.First),
              viewNumber = ViewNumber.First,
              consensusCerts = Seq.empty,
              from = myId,
            )
            .fakeSign
        )
        futurePbftMessageQueue.enqueue(myId, aDummyMessage)
        val postponedConsensusMessageQueue =
          new FairBoundedQueue[Consensus.Message[ProgrammableUnitTestEnv]](
            BftBlockOrdererConfig.DefaultConsensusQueueMaxSize,
            BftBlockOrdererConfig.DefaultConsensusQueuePerNodeQuota,
            budgetProvider = BudgetProvider.NoLimitBudgetProvider,
          )
        postponedConsensusMessageQueue.enqueue(otherIds.head, aDummyMessage)

        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(newEpochState(latestCompletedEpochFromStore, _)),
            futurePbftMessageQueue = futurePbftMessageQueue,
            postponedConsensusMessageQueue = postponedConsensusMessageQueue,
          )
        implicit val ctx: ContextType = context

        // emulate time advancing for the next epoch's ordering topology activation
        val nextTopologyActivationTime =
          TopologyActivationTime(latestTopologyActivationTime.value.immediateSuccessor)

        consensus.receive(
          Consensus.StateTransferCompleted(
            Consensus.NewEpochMembership(
              EpochNumber(1L),
              Membership(
                myId,
                OrderingTopologyForTesting(
                  nodes = allIds.toSet,
                  activationTime = nextTopologyActivationTime,
                ),
                leaders = allIds,
                blacklistedNodes = Seq.empty,
              ),
              failingCryptoProvider,
            )
          )
        )

        consensus.isInitComplete shouldBe true
        futurePbftMessageQueue.dump shouldBe empty
        postponedConsensusMessageQueue.dump shouldBe empty
        context.extractSelfMessages() should contain only aDummyMessage
        verify(epochStore, times(1)).startEpoch(
          latestCompletedEpochFromStore.info.next(epochLength, nextTopologyActivationTime)
        )
        succeed
      }
    }

    "started via explicit signal" should {

      "self-send the next epoch's topology if starting from genesis" in {
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore =
          EpochStore.Epoch(
            aBootstrapEpoch.info,
            Seq.empty,
          )
        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        val (context, consensus) =
          createIssConsensusModule(
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(
              newEpochState(
                latestCompletedEpochFromStore,
                _,
              )
            ),
            segmentModuleFactoryFunction = _ => fakeModuleExpectingSilence,
          )
        implicit val ctx: ContextType = context

        consensus.getEpochState.epochCompletionStatus.isComplete shouldBe true
        consensus.receive(Consensus.Start)

        context.extractSelfMessages() should matchPattern {
          case Seq(Consensus.NewEpochMembership(epochNumber, membership, _))
              if epochNumber == EpochNumber.First && membership.orderingTopology == anOrderingTopology =>
        }
      }

      "initialize the retransmissions manager, advance epoch and wait for the next epoch's topology" when {
        "the current epoch is complete" in {
          val commits =
            Seq(
              Commit
                .create(
                  BlockMetadata(EpochNumber.First, BlockNumber(0L)),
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
            )
          val epoch0 =
            EpochStore.Epoch(
              EpochInfo(
                EpochNumber.First,
                BlockNumber.First,
                EpochLength(0),
                TopologyActivationTime(aTimestamp),
              ),
              lastBlockCommits = Seq.empty,
            )
          val epoch1 =
            epoch0.copy(
              info = epoch0.info
                .copy(
                  number = EpochNumber(1L),
                  length = EpochLength(1),
                  topologyActivationTime = TopologyActivationTime(
                    aTimestamp.plusSeconds(1)
                  ), // Not relevant for the test but just to avoid confusion
                ),
              lastBlockCommits = commits,
            )

          Table("latest completed epoch from store", epoch0, epoch1).forEvery {
            latestCompletedEpochFromStore =>
              val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
              val prePrepare =
                PrePrepare
                  .create(
                    BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
                    ViewNumber.First,
                    OrderingBlock.empty,
                    CanonicalCommitSet.empty,
                    from = myId,
                  )
                  .fakeSign
              val retransmissionsManager = mock[RetransmissionsManager[ProgrammableUnitTestEnv]]
              val commitCertificate = CommitCertificate(prePrepare, commits)
              val completedBlocks =
                Seq(
                  EpochStore.Block(
                    EpochNumber(1),
                    BlockNumber(0),
                    commitCertificate,
                  )
                )
              when(epochStore.latestEpoch(includeInProgress = eqTo(false))(any[TraceContext]))
                .thenReturn(() => Some(latestCompletedEpochFromStore))
              when(epochStore.latestEpoch(includeInProgress = eqTo(true))(any[TraceContext]))
                .thenReturn(() => Some(epoch1))
              val epochStateEpoch =
                EpochState.Epoch(
                  epoch1.info,
                  currentMembership = aMembership,
                  previousMembership = aMembership,
                )
              when(epochStore.loadEpochProgress(epochStateEpoch)).thenReturn(() =>
                EpochStore.EpochInProgress(
                  completedBlocks,
                  pbftMessagesForIncompleteBlocks = Seq.empty,
                )
              )
              val (context, consensus) =
                createIssConsensusModule(
                  epochStore = epochStore,
                  segmentModuleFactoryFunction = _ => fakeModuleExpectingSilence,
                  maybeRetransmissionsManager = Some(retransmissionsManager),
                  completedBlocks = completedBlocks,
                  resolveAwaits = true,
                )
              implicit val ctx: ContextType = context

              consensus.getEpochState.epochCompletionStatus.isComplete shouldBe true

              when(epochStore.completeEpoch(epoch1.info.number)).thenReturn(() => ())
              consensus.receive(Consensus.Start)

              verify(retransmissionsManager, times(1))
                .startEpoch(consensus.getEpochState, initInProgress = true)
              verify(retransmissionsManager, times(1))
                .epochEnded(Seq(commitCertificate), initInProgress = true)

              // Regardless if the epoch completion was stored before the consensus module started, it must be now.
              verify(epochStore, times(1)).completeEpoch(epoch1.info.number)
              consensus.getLatestCompletedEpoch shouldBe epoch1

              consensus.getEpochState.isClosing shouldBe true
              consensus.getEpochState.epoch.info shouldBe epoch1.info
              context.runPipedMessages() shouldBe empty
              context.extractSelfMessages() shouldBe empty
          }
        }
      }

      "send a new epoch topology to the P2P output module, " +
        "then complete the new epoch only when all blocks from all segments complete" in {
          val p2pNetworkOutputBuffer =
            new ArrayBuffer[P2PNetworkOut.Message](defaultBufferSize)
          val outputBuffer =
            new ArrayBuffer[Output.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
          val epochLength = DefaultEpochLength

          val (context, consensus) = createIssConsensusModule(
            availabilityModuleRef = fakeIgnoringModule,
            p2pNetworkOutModuleRef = fakeRecordingModule(p2pNetworkOutputBuffer),
            outputModuleRef = fakeRecordingModule(outputBuffer),
          )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)

          // Consensus is starting from genesis, so it'll start a new epoch
          val newEpochTopologyMsg = NewEpochMembership(
            EpochNumber.First,
            aMembership,
            failingCryptoProvider,
          )
          val selfSentMessages = context.extractSelfMessages()
          selfSentMessages should matchPattern {
            case Seq(Consensus.NewEpochMembership(epochNumber, membership, _))
                if epochNumber == newEpochTopologyMsg.epochNumber &&
                  membership.orderingTopology == newEpochTopologyMsg.membership.orderingTopology =>
          }
          selfSentMessages.foreach(consensus.receive)
          // Store the new epoch and update the epoch state
          context.runPipedMessagesAndReceiveOnModule(consensus)

          p2pNetworkOutputBuffer should contain only P2PNetworkOut.Network.TopologyUpdate(
            aMembership
          )
          p2pNetworkOutputBuffer.clear()

          // One by one, complete blocks to finish all segments in the epoch
          (0 until epochLength.toInt).foreach { n =>
            val leaderOfBlock = blockOrder4Nodes(n)
            val isLastBlockInEpoch = n == epochLength - 1
            val prePrepare = PrePrepare.create(
              blockMetadata4Nodes(n),
              ViewNumber.First,
              OrderingBlock(oneRequestOrderingBlock.proofs),
              CanonicalCommitSet(Set.empty),
              leaderOfBlock,
            )
            val expectedOrderedBlock = orderedBlockFromPrePrepare(
              prePrepare
            )

            consensus.receive(
              Consensus.ConsensusMessage
                .BlockOrdered(
                  expectedOrderedBlock,
                  CommitCertificate(prePrepare.fakeSign, Seq.empty),
                  hasCompletedLedSegment = false,
                )
            )
            outputBuffer should contain theSameElementsInOrderAs Seq[
              Output.Message[FakePipeToSelfCellUnitTestEnv]
            ](
              Output.BlockOrdered(
                OrderedBlockForOutput(
                  expectedOrderedBlock,
                  prePrepare.viewNumber,
                  leaderOfBlock,
                  isLastBlockInEpoch,
                  OrderingMode.Consensus,
                )
              )
            )
            outputBuffer.clear()

            if (isLastBlockInEpoch) {
              context.runPipedMessages() should matchPattern {
                case Seq(Consensus.ConsensusMessage.CompleteEpochStored(_, _)) =>
              }
            } else {
              context.extractSelfMessages() shouldBe empty
            }
          }

          succeed
        }

      "ignore stale block completion messages for old epochs" in {
        val outputBuffer =
          new ArrayBuffer[Output.Message[ProgrammableUnitTestEnv]](defaultBufferSize)
        val epochNumber = EpochNumber(4L)
        val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
        val latestCompletedEpochFromStore = EpochStore.Epoch(
          EpochInfo(
            epochNumber,
            BlockNumber(epochLength * epochNumber),
            epochLength,
            TopologyActivationTime(aTimestamp),
          ),
          Seq.empty,
        )
        when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
          .thenReturn(() => Some(latestCompletedEpochFromStore))
        when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

        val (context, consensus) =
          createIssConsensusModule(
            outputModuleRef = fakeRecordingModule(outputBuffer),
            epochStore = epochStore,
            preConfiguredInitialEpochState = Some(
              newEpochState(
                latestCompletedEpochFromStore,
                _,
              )
            ),
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)

        val blockNumber = BlockNumber((epochNumber - 1) * epochLength)
        val leaderOfBlock = myId
        val prePrepare = PrePrepare.create(
          BlockMetadata(EpochNumber(epochNumber - 1), blockNumber),
          ViewNumber.First,
          OrderingBlock(oneRequestOrderingBlock.proofs),
          CanonicalCommitSet(Set.empty),
          leaderOfBlock,
        )
        val expectedOrderedBlock = orderedBlockFromPrePrepare(
          prePrepare
        )
        consensus.receive(
          Consensus.ConsensusMessage
            .BlockOrdered(
              expectedOrderedBlock,
              CommitCertificate(prePrepare.fakeSign, Seq.empty),
              hasCompletedLedSegment = false,
            )
        )
        outputBuffer shouldBe empty
      }

      "refuse messages for future epochs after reaching queue limits" in {
        val (context, consensus) =
          createIssConsensusModule(
            futurePbftMessageQueue = new FairBoundedQueue(
              maxQueueSize = 2,
              perNodeQuota = 1,
              budgetProvider = BudgetProvider.NoLimitBudgetProvider,
            )
          )
        implicit val ctx: ContextType = context

        def underlyingMessage(from: BftNodeId, epochNumber: EpochNumber) = {
          val msg = mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
          when(msg.blockMetadata).thenReturn(BlockMetadata(epochNumber, BlockNumber.First))
          when(msg.from).thenReturn(from)
          when(msg.viewNumber).thenReturn(ViewNumber.First)
          when(msg.actualSender).thenReturn(Some(from))
          msg
        }
        val epochInTheFutureWithinWindow = EpochNumber(
          -1L + IssConsensusModule.futurePbftMessagesHowManyEpochsToKeep
        ) // consensus is currently at epoch -1, window size is 5
        val epochInTheFutureOutsideWindow = EpochNumber(epochInTheFutureWithinWindow + 1)

        consensus.receive(Consensus.Start)
        consensus.receive(
          PbftUnverifiedNetworkMessage(
            underlyingMessage(otherIds(0), epochInTheFutureWithinWindow).fakeSign
          )
        )
        consensus.futurePbftMessageQueue.size shouldBe 1

        // we can only take 1 future messages per node, so the second one is refused
        consensus.receive(
          PbftUnverifiedNetworkMessage(
            underlyingMessage(otherIds(0), epochInTheFutureWithinWindow).fakeSign
          )
        )
        consensus.futurePbftMessageQueue.size shouldBe 1

        // we don't take future messages that are too far in the future, so this one is refused
        consensus.receive(
          PbftUnverifiedNetworkMessage(
            underlyingMessage(otherIds(1), epochInTheFutureOutsideWindow).fakeSign
          )
        )
        consensus.futurePbftMessageQueue.size shouldBe 1

        consensus.receive(
          PbftUnverifiedNetworkMessage(
            underlyingMessage(otherIds(1), epochInTheFutureWithinWindow).fakeSign
          )
        )
        consensus.futurePbftMessageQueue.size shouldBe 2

        // we can only take 2 future messages in total, so the third one is refused
        consensus.receive(
          PbftUnverifiedNetworkMessage(
            underlyingMessage(otherIds(2), epochInTheFutureWithinWindow).fakeSign
          )
        )
        consensus.futurePbftMessageQueue.size shouldBe 2

        succeed
      }

      "start onboarding state transfer when a snapshot is provided" in {
        val segmentModuleMock = mock[ModuleRef[ConsensusSegment.Message]]

        val aStartEpoch =
          aBootstrapEpoch.info.next(
            epochLength,
            TopologyActivationTime(CantonTimestamp.MinValue.immediateSuccessor),
          )
        val aStartEpochNumber = aStartEpoch.number

        val (context, consensus) =
          createIssConsensusModule(
            p2pNetworkOutModuleRef = fakeIgnoringModule,
            // Trigger state transfer for onboarding
            sequencerSnapshotAdditionalInfo = Some(
              SequencerSnapshotAdditionalInfo(
                Map(
                  myId -> NodeActiveAt(
                    timestamp = TopologyActivationTime(CantonTimestamp.Epoch),
                    startEpochNumber = Some(aStartEpochNumber),
                    firstBlockNumberInStartEpoch = Some(aStartEpoch.startBlockNumber),
                    startEpochTopologyQueryTimestamp = Some(aStartEpoch.topologyActivationTime),
                    startEpochCouldAlterOrderingTopology = None,
                    previousBftTime = None,
                    previousEpochTopologyQueryTimestamp = None,
                    leaderSelectionPolicyState = None,
                  )
                )
              )
            ),
            segmentModuleFactoryFunction = _ => segmentModuleMock,
          )
        implicit val ctx: ContextType = context

        consensus.receive(Consensus.Start)

        // Should not overwrite the initial active topology
        consensus.getActiveTopologyInfo shouldBe aTopologyInfo // the default from the initial state

        val becomes = context.extractBecomes()

        val aTopologyInfoWithPv = aTopologyInfo
        becomes should matchPattern {
          case Seq(
                StateTransferBehavior(
                  `aStartEpochNumber`,
                  `aTopologyInfoWithPv`,
                  `aStartEpoch`,
                  `aBootstrapEpoch`,
                )
              ) =>
        }
        // Should not yet start segment modules
        verify(segmentModuleMock, never).asyncSend(ConsensusSegment.Start)
        succeed
      }

      "start catch-up if the detector says so and no epoch is being stored" in {
        Table[ProtocolMessage](
          "message",
          PbftUnverifiedNetworkMessage(
            SignedMessage.create(
              PrePrepare.create( // Just to trigger the catch-up check
                blockMetadata4Nodes(1),
                ViewNumber.First,
                OrderingBlock(oneRequestOrderingBlock.proofs),
                CanonicalCommitSet(Set.empty),
                from = allIds(1),
                actualSender = Some(allIds(1)),
              ),
              TestSignatures.noSignature,
            )(synchronizerProtocolVersion)
          ),
          RetransmissionsMessage.VerifiedNetworkMessage(
            RetransmissionsMessage.RetransmissionRequest(
              EpochStatus
                .create(allIds(1), EpochNumber.First, NonEmpty.mk(Seq, SegmentStatus.Complete))
                .fakeSign
            )
          ),
        ).forEvery { message =>
          val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
          val retransmissionsManagerMock = mock[RetransmissionsManager[ProgrammableUnitTestEnv]]
          val segmentModuleMock = mock[ModuleRef[ConsensusSegment.Message]]
          val catchupDetectorMock = mock[CatchupDetector]
          when(catchupDetectorMock.updateLatestKnownNodeEpoch(any[BftNodeId], any[EpochNumber]))
            .thenReturn(true)
          val catchUpToEpochNumber = Some(EpochNumber(7))
          when(catchupDetectorMock.shouldCatchUpTo(any[EpochNumber])(any[TraceContext]))
            .thenReturn(catchUpToEpochNumber)

          val (context, consensus) =
            createIssConsensusModule(
              p2pNetworkOutModuleRef = fakeIgnoringModule,
              segmentModuleFactoryFunction = _ => segmentModuleMock,
              maybeOnboardingStateTransferManager = Some(stateTransferManagerMock),
              maybeCatchupDetector = Some(catchupDetectorMock),
              maybeRetransmissionsManager = Some(retransmissionsManagerMock),
            )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)
          consensus.receive(message)

          verify(catchupDetectorMock, times(1))
            .updateLatestKnownNodeEpoch(allIds(1), EpochNumber.First)
          verify(catchupDetectorMock, times(1))
            .shouldCatchUpTo(eqTo(BootstrapEpochNumber))(any[TraceContext])
          verify(retransmissionsManagerMock, never)
            .handleMessage(
              any[OrderingTopologyInfo[ProgrammableUnitTestEnv]],
              any[RetransmissionsMessage],
            )(any[ContextType], any[TraceContext])
          val aTopologyInfoWithPv = aTopologyInfo
          context.extractBecomes() should matchPattern {
            case Seq(
                  StateTransferBehavior(
                    BootstrapEpochNumber,
                    `aTopologyInfoWithPv`,
                    `aBootstrapEpochInfo`,
                    EpochStore.Epoch(`aBootstrapEpochInfo`, Seq()),
                  )
                ) =>
          }
        }
      }

      "not start catch-up" when {
        "we get future messages that are retransmitted" in {
          val futureMessageToTriggerDetector = PbftUnverifiedNetworkMessage(
            SignedMessage.create(
              PrePrepare.create( // Just to trigger the catch-up check
                BlockMetadata.mk(EpochNumber(7L), BlockNumber(100L)),
                ViewNumber.First,
                OrderingBlock(oneRequestOrderingBlock.proofs),
                CanonicalCommitSet(Set.empty),
                from = allIds(1),
                actualSender = Some(allIds(2)), // actual sender is different
              ),
              TestSignatures.noSignature,
            )(synchronizerProtocolVersion)
          )

          val catchupDetectorMock = mock[CatchupDetector]
          when(catchupDetectorMock.shouldCatchUpTo(EpochNumber(-1))).thenReturn(None)

          val (context, consensus) =
            createIssConsensusModule(
              p2pNetworkOutModuleRef = fakeIgnoringModule,
              maybeCatchupDetector = Some(catchupDetectorMock),
            )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)
          consensus.receive(futureMessageToTriggerDetector)

          // we want to make sure we don't update the catchupDetector, but the code will always call [[shouldCatchUpTo]]
          // that will not update state so it is okay. We verify that this is the only call we make
          verify(catchupDetectorMock).shouldCatchUpTo(EpochNumber(-1))
          verifyZeroInteractions(catchupDetectorMock)
          succeed
        }

        "the detector says so but we are advancing epoch" in {
          val epochOfFutureMessage = EpochNumber(7L)
          val futureMessageToTriggerDetector = PbftUnverifiedNetworkMessage(
            SignedMessage.create(
              PrePrepare.create( // Just to trigger the catch-up check
                BlockMetadata.mk(epochOfFutureMessage, BlockNumber(100L)),
                ViewNumber.First,
                OrderingBlock(oneRequestOrderingBlock.proofs),
                CanonicalCommitSet(Set.empty),
                from = allIds(1),
                actualSender = Some(allIds(1)),
              ),
              TestSignatures.noSignature,
            )(synchronizerProtocolVersion)
          )
          val currentEpochState = EpochStore.Epoch(
            EpochInfo(
              EpochNumber.First,
              BlockNumber.First,
              epochLength,
              TopologyActivationTime(aTimestamp),
            ),
            Seq.empty,
          )
          val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
          val retransmissionsManagerMock = mock[RetransmissionsManager[ProgrammableUnitTestEnv]]
          val segmentModuleMock = mock[ModuleRef[ConsensusSegment.Message]]
          val catchupDetectorMock = mock[CatchupDetector]
          when(catchupDetectorMock.updateLatestKnownNodeEpoch(any[BftNodeId], any[EpochNumber]))
            .thenReturn(true)
          val catchUpToEpochNumber = Some(EpochNumber(7))
          when(catchupDetectorMock.shouldCatchUpTo(any[EpochNumber])(any[TraceContext]))
            .thenReturn(catchUpToEpochNumber)

          val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
          when(epochStore.latestEpoch(anyBoolean)(anyTraceContext))
            .thenReturn(() => Some(currentEpochState))
          val (context, consensus) =
            createIssConsensusModule(
              p2pNetworkOutModuleRef = fakeIgnoringModule,
              preConfiguredInitialEpochState = Some { context =>
                newEpochState(currentEpochState, context)
              },
              epochStore = epochStore,
              segmentModuleFactoryFunction = _ => segmentModuleMock,
              maybeOnboardingStateTransferManager = Some(stateTransferManagerMock),
              maybeCatchupDetector = Some(catchupDetectorMock),
              maybeRetransmissionsManager = Some(retransmissionsManagerMock),
            )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)

          // simulate epoch completed
          consensus.getEpochState.isClosing shouldBe false
          consensus.receive(CompleteEpochStored(currentEpochState, Seq.empty))
          consensus.getEpochState.isClosing shouldBe true
          // we don't start new epoch because we are missing the next topology
          verify(epochStore, never).startEpoch(any[EpochInfo])(any[TraceContext])

          // now we get message that triggers catchupDetector (that would normally start state transfer)
          consensus.receive(futureMessageToTriggerDetector)

          verify(catchupDetectorMock, times(1))
            .updateLatestKnownNodeEpoch(allIds(1), EpochNumber(epochOfFutureMessage))
          verify(catchupDetectorMock, times(1))
            .shouldCatchUpTo(eqTo(EpochNumber.First))(any[TraceContext])
          verify(retransmissionsManagerMock, never)
            .handleMessage(
              any[OrderingTopologyInfo[ProgrammableUnitTestEnv]],
              any[RetransmissionsMessage],
            )(any[ContextType], any[TraceContext])

          // but we are not doing state transfer because we are currently advancing epoch
          context.extractBecomes() shouldBe empty
        }

        "the detector says so but we are storing a new epoch" in {
          val epochOfFutureMessage = EpochNumber(7L)
          val futureMessageToTriggerDetector = PbftUnverifiedNetworkMessage(
            SignedMessage.create(
              PrePrepare.create( // Just to trigger the catch-up check
                BlockMetadata.mk(epochOfFutureMessage, BlockNumber(100L)),
                ViewNumber.First,
                OrderingBlock(oneRequestOrderingBlock.proofs),
                CanonicalCommitSet(Set.empty),
                from = allIds(1),
                actualSender = Some(allIds(1)),
              ),
              TestSignatures.noSignature,
            )(synchronizerProtocolVersion)
          )
          val currentEpochState = EpochStore.Epoch(
            Bootstrap.bootstrapEpochInfo(TopologyActivationTime(aTimestamp)),
            Seq.empty,
          )
          val stateTransferManagerMock = mock[StateTransferManager[ProgrammableUnitTestEnv]]
          val retransmissionsManagerMock = mock[RetransmissionsManager[ProgrammableUnitTestEnv]]
          val segmentModuleMock = mock[ModuleRef[ConsensusSegment.Message]]
          val catchupDetectorMock = mock[CatchupDetector]
          when(catchupDetectorMock.updateLatestKnownNodeEpoch(any[BftNodeId], any[EpochNumber]))
            .thenReturn(true)
          val catchUpToEpochNumber = Some(EpochNumber(7))
          when(catchupDetectorMock.shouldCatchUpTo(any[EpochNumber])(any[TraceContext]))
            .thenReturn(catchUpToEpochNumber)

          val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
          when(epochStore.latestEpoch(anyBoolean)(anyTraceContext)).thenReturn(() =>
            Some(currentEpochState)
          )
          val (context, consensus) =
            createIssConsensusModule(
              availabilityModuleRef = fakeIgnoringModule,
              p2pNetworkOutModuleRef = fakeIgnoringModule,
              preConfiguredInitialEpochState = Some { context =>
                newEpochState(currentEpochState, context)
              },
              epochStore = epochStore,
              segmentModuleFactoryFunction = _ => segmentModuleMock,
              maybeOnboardingStateTransferManager = Some(stateTransferManagerMock),
              maybeCatchupDetector = Some(catchupDetectorMock),
              maybeRetransmissionsManager = Some(retransmissionsManagerMock),
            )
          implicit val ctx: ContextType = context

          consensus.receive(Consensus.Start)

          consensus.getEpochState.isClosing shouldBe false
          consensus.storingNewEpoch shouldBe false
          // simulate starting the first epoch (whose topology is self-sent by consensus)
          consensus.receive(
            NewEpochMembership(
              EpochNumber.First,
              aMembership,
              failingCryptoProvider,
            )
          )
          consensus.getEpochState.isClosing shouldBe false
          consensus.storingNewEpoch shouldBe true

          // now we get message that triggers catchupDetector (that would normally start state transfer)
          consensus.receive(futureMessageToTriggerDetector)

          verify(catchupDetectorMock, times(1))
            .updateLatestKnownNodeEpoch(allIds(1), EpochNumber(epochOfFutureMessage))
          verify(catchupDetectorMock, times(1))
            .shouldCatchUpTo(eqTo(Bootstrap.BootstrapEpochNumber))(any[TraceContext])
          verify(retransmissionsManagerMock, never)
            .handleMessage(
              any[OrderingTopologyInfo[ProgrammableUnitTestEnv]],
              any[RetransmissionsMessage],
            )(any[ContextType], any[TraceContext])

          // but we are not doing state transfer because we are currently storing an epoch
          context.extractBecomes() shouldBe empty

          // simulate completing storing the new epoch
          consensus.receive(
            NewEpochStored(
              EpochInfo(
                EpochNumber.First,
                BlockNumber.First,
                epochLength,
                TopologyActivationTime(aTimestamp),
              ),
              aMembership,
              failingCryptoProvider,
            )
          )
          consensus.storingNewEpoch shouldBe false

          // triggers catchupDetector again after completing storing the new epoch
          consensus.receive(futureMessageToTriggerDetector)

          verify(catchupDetectorMock, times(2))
            .updateLatestKnownNodeEpoch(allIds(1), EpochNumber(epochOfFutureMessage))
          verify(catchupDetectorMock, times(1))
            .shouldCatchUpTo(eqTo(EpochNumber.First))(any[TraceContext])

          // Switch to catchup state transfer because we are no longer storing an epoch
          context.extractBecomes() should not be empty

          succeed
        }
      }

      "drop remote PBFT messages" when {
        "unauthorized" in {
          val epochStore = mock[EpochStore[ProgrammableUnitTestEnv]]
          val latestCompletedEpochFromStore = EpochStore.Epoch(
            EpochInfo(
              EpochNumber.First,
              BlockNumber.First,
              epochLength,
              TopologyActivationTime(aTimestamp),
            ),
            Seq.empty,
          )
          when(epochStore.latestEpoch(anyBoolean)(any[TraceContext]))
            .thenReturn(() => Some(latestCompletedEpochFromStore))
          when(epochStore.startEpoch(latestCompletedEpochFromStore.info)).thenReturn(() => ())

          val (context, consensus) =
            createIssConsensusModule(
              epochStore = epochStore,
              preConfiguredInitialEpochState = Some(
                newEpochState(
                  latestCompletedEpochFromStore,
                  _,
                )
              ),
            )
          implicit val ctx: ContextType = context

          val underlyingMessage = mock[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
          when(underlyingMessage.blockMetadata).thenReturn(
            BlockMetadata(
              EpochNumber.First,
              BlockNumber.First,
            )
          )
          val unauthorizedNodeId = BftNodeId("unauthorized")
          when(underlyingMessage.from).thenReturn(unauthorizedNodeId)
          when(underlyingMessage.actualSender).thenReturn(Some(unauthorizedNodeId))
          when(underlyingMessage.viewNumber).thenReturn(ViewNumber.First)
          val signedMessage = underlyingMessage.fakeSign

          consensus.receive(Consensus.Start)

          consensus.receive(PbftUnverifiedNetworkMessage(signedMessage))

          assertLogs(
            context.runPipedMessages(),
            (logEntry: LogEntry) => {
              logEntry.level shouldBe Level.INFO
              logEntry.message should include(
                s"Cannot verify signature from node $unauthorizedNodeId, because it is not currently a valid member"
              )
            },
          ) shouldBe empty
        }
      }
    }
  }

  private def newEpochState(
      latestCompletedEpochFromStore: EpochStore.Epoch,
      context: ContextType,
      segmentModuleFactoryFunction: EpochState.Epoch => ModuleRef[ConsensusSegment.Message] = _ =>
        fakeIgnoringModule,
  ): EpochState[ProgrammableUnitTestEnv] = {
    val membership = MembershipForTesting(myId)
    val epochStateEpoch =
      EpochState.Epoch(
        latestCompletedEpochFromStore.info,
        currentMembership = membership,
        previousMembership = membership,
      )
    new EpochState[ProgrammableUnitTestEnv](
      epoch = epochStateEpoch,
      clock,
      fail(_),
      SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
      createSegmentModuleRefFactory(segmentModuleFactoryFunction)(
        context,
        epochStateEpoch,
        failingCryptoProvider,
        Seq.empty,
        EpochStore.EpochInProgress(),
        traceContext,
      ),
      Seq.empty,
      loggerFactory,
      timeouts,
    )
  }

  private def createIssConsensusModule(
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
      sequencerSnapshotAdditionalInfo: Option[SequencerSnapshotAdditionalInfo] = None,
      segmentModuleFactoryFunction: EpochState.Epoch => ModuleRef[ConsensusSegment.Message] = _ =>
        fakeIgnoringModule,
      maybeOnboardingStateTransferManager: Option[StateTransferManager[ProgrammableUnitTestEnv]] =
        None,
      maybeCatchupDetector: Option[CatchupDetector] = None,
      maybeRetransmissionsManager: Option[RetransmissionsManager[ProgrammableUnitTestEnv]] = None,
      newEpochTopology: Option[NewEpochMembership[ProgrammableUnitTestEnv]] = None,
      completedBlocks: Seq[EpochStore.Block] = Seq.empty,
      resolveAwaits: Boolean = false,
      futurePbftMessageQueue: FairBoundedQueue[
        Consensus.ConsensusMessage.PbftUnverifiedNetworkMessage
      ] = new FairBoundedQueue(
        BftBlockOrdererConfig.DefaultConsensusQueueMaxSize,
        BftBlockOrdererConfig.DefaultConsensusQueuePerNodeQuota,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      ),
      postponedConsensusMessageQueue: FairBoundedQueue[Consensus.Message[ProgrammableUnitTestEnv]] =
        new FairBoundedQueue(
          BftBlockOrdererConfig.DefaultConsensusQueueMaxSize,
          BftBlockOrdererConfig.DefaultConsensusQueuePerNodeQuota,
          budgetProvider = BudgetProvider.NoLimitBudgetProvider,
        ),
  ): (ContextType, IssConsensusModule[ProgrammableUnitTestEnv]) = {
    implicit val context: ContextType = new ProgrammableUnitTestContext(resolveAwaits)

    implicit val metricsContext: MetricsContext = MetricsContext.Empty

    val dependencies = ConsensusModuleDependencies[ProgrammableUnitTestEnv](
      availabilityModuleRef,
      outputModuleRef,
      p2pNetworkOutModuleRef,
    )

    val latestCompletedEpochFromStore =
      epochStore
        .latestEpoch(includeInProgress = false)(TraceContext.empty)()
        .getOrElse(bootstrapEpoch(TestBootstrapTopologyActivationTime))
    val latestEpochFromStore =
      epochStore
        .latestEpoch(includeInProgress = true)(TraceContext.empty)()
        .getOrElse(bootstrapEpoch(TestBootstrapTopologyActivationTime))

    val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

    val initialEpochState =
      preConfiguredInitialEpochState
        .map(_(context))
        .getOrElse {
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
            completedBlocks = completedBlocks,
            loggerFactory = loggerFactory,
            timeouts = timeouts,
          )
        }

    val initialState = IssConsensusModule.InitialState(
      topologyInfo,
      initialEpochState,
      latestCompletedEpochFromStore,
      sequencerSnapshotAdditionalInfo,
    )
    val moduleRefFactory = createSegmentModuleRefFactory(segmentModuleFactoryFunction)

    context ->
      new IssConsensusModule(
        initialState,
        epochStore,
        clock,
        metrics,
        moduleRefFactory,
        maybeRetransmissionsManager.getOrElse(
          new RetransmissionsManager[ProgrammableUnitTestEnv](
            topologyInfo.thisNode,
            p2pNetworkOutModuleRef,
            fail(_),
            previousEpochsCommitCerts = Map.empty,
            metrics,
            loggerFactory,
            logEndOfEpochProgress = true,
            consensusExtraAllowedRetransmissionRequestsPerSecond = 0,
            windowSizeForRetransmissionOfCommitCertificates = None,
          )
        ),
        dependencies,
        loggerFactory,
        timeouts,
        futurePbftMessageQueue,
        Some(postponedConsensusMessageQueue),
      )(
        maybeOnboardingStateTransferManager,
        initTraceContext = TraceContext.createNew("iss-consensus-module-test"),
      )(
        catchupDetector = maybeCatchupDetector.getOrElse(
          new DefaultCatchupDetector(topologyInfo.currentMembership, loggerFactory)
        ),
        newEpochTopology = newEpochTopology,
      )
  }
}

private[iss] object IssConsensusModuleTest {

  type ContextType =
    ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]]
  val epochLength: EpochLength = DefaultEpochLength
  val aTimestamp: CantonTimestamp =
    CantonTimestamp.assertFromInstant(Instant.parse("2024-03-08T12:00:00.000Z"))
  val defaultBufferSize = 5
  val myId: BftNodeId = BftNodeId("self")
  val otherIds: IndexedSeq[BftNodeId] = (1 to 3).map { index =>
    BftNodeId(s"node$index")
  }
  val allIds: Seq[BftNodeId] = (myId +: otherIds).sorted
  val aBatchId: BatchId = BatchId.createForTesting("A batch id")
  val oneRequestOrderingBlock: OrderingBlock = OrderingBlock(
    Seq(ProofOfAvailability(aBatchId, Seq.empty, EpochNumber.First))
  )

  private def anOrderingTopology(implicit pv: ProtocolVersion) =
    OrderingTopologyForTesting(allIds.toSet)
  private def aMembership(implicit pv: ProtocolVersion) =
    Membership(myId, anOrderingTopology, allIds, Seq.empty)
  private val aFakeCryptoProviderInstance1: CryptoProvider[ProgrammableUnitTestEnv] =
    failingCryptoProvider
  private val aFakeCryptoProviderInstance2: CryptoProvider[ProgrammableUnitTestEnv] =
    failingCryptoProvider
  private def aTopologyInfo(implicit pv: ProtocolVersion) =
    OrderingTopologyInfo[ProgrammableUnitTestEnv](
      myId,
      currentTopology = anOrderingTopology,
      currentCryptoProvider = aFakeCryptoProviderInstance2,
      currentLeaders = allIds,
      currentBlacklistedNodes = Seq.empty,
      previousTopology = anOrderingTopology, // not relevant
      previousCryptoProvider = aFakeCryptoProviderInstance1,
      previousLeaders = allIds,
      previousBlacklistedNodes = Seq.empty,
    )
  private val aBootstrapEpoch = bootstrapEpoch(TestBootstrapTopologyActivationTime)
  private val aBootstrapEpochInfo = aBootstrapEpoch.info

  def createSegmentModuleRefFactory(
      segmentModuleFactoryFunction: EpochState.Epoch => ModuleRef[ConsensusSegment.Message]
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
      ): ModuleRef[ConsensusSegment.Message] = segmentModuleFactoryFunction(epoch)
    }

  def orderedBlockFromPrePrepare(prePrepare: PrePrepare): OrderedBlock =
    OrderedBlock(
      prePrepare.blockMetadata,
      prePrepare.block.proofs,
      prePrepare.canonicalCommitSet,
    )
}

final class InMemoryUnitTestEpochStore[E <: BaseIgnoringUnitTestEnv[E]]
    extends GenericInMemoryEpochStore[E]
    with TryValues {

  override protected def createFuture[T](action: String)(
      value: () => Try[T]
  ): E#FutureUnlessShutdownT[T] = () => value().success.value

  override def close(): Unit = ()
}

final class InMemoryUnitTestOutputMetadataStore[E <: BaseIgnoringUnitTestEnv[E]](
    override val loggerFactory: NamedLoggerFactory
) extends GenericInMemoryOutputMetadataStore[E]
    with TryValues
    with NamedLogging {

  override protected def createFuture[T](action: String)(
      value: () => Try[T]
  ): E#FutureUnlessShutdownT[T] = () => value().success.value

  override def close(): Unit = ()

  override protected def reportError(errorMessage: String)(implicit
      traceContext: TraceContext
  ): Unit = logger.error(errorMessage)
}
