// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.{
  Fingerprint,
  Hash,
  Signature,
  SignatureFormat,
  TestSignatures,
}
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.AvailabilityModule.quorum
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore.BatchIdAndEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.memory.GenericInMemoryAvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  BaseIgnoringUnitTestEnv,
  IgnoringUnitTestContext,
  IgnoringUnitTestEnv,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftKeyId,
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.DisseminationStatus.TimestampedSend
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  OrderedBlock,
  OrderedBlockForOutput,
  OrderingMode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology.NodeTopologyInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  MessageAuthorizer,
  OrderingTopologyForTesting,
  SequencingParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  CompleteBlockData,
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteDissemination
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.LocalAvailability.ProposalCreated
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.AvailabilityModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.JitterGenerator
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  failingCryptoProvider,
  fakeIgnoringModule,
  fakeModuleExpectingSilence,
}
import com.digitalasset.canton.time.{Clock, SimClock}
import com.digitalasset.canton.tracing.{NoReportingTracerProvider, TraceContext, Traced}
import com.digitalasset.canton.util.MaxBytesToDecompress
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.{Random, Try}

private[availability] trait AvailabilityModuleTestUtils { self: BftSequencerBaseTest =>

  protected val metrics =
    SequencerMetrics.noop(getClass.getSimpleName).bftOrdering

  protected val jitterStream =
    OutputFetchProtocolState.createJitterGenerator(BftBlockOrdererConfig(), new Random(0L))
  protected val Node0 = node(0)
  protected val Node1 = node(1)
  protected val Node2 = node(2)
  protected val Node3 = node(3)
  protected val Node1And2 = (1 to 2).map(node).toSet
  protected val Node2And3 = (2 to 3).map(node).toSet
  protected val Node0To3 = (0 to 3).map(node).toSet
  protected val Node1To3 = (1 to 3).map(node).toSet
  protected val Node1To6 = (1 to 6).map(node).toSet
  protected val Node4To6 = (4 to 6).map(node).toSet
  protected val AnotherBatchId = BatchId.createForTesting("AnotherBatchId")
  protected val anEpochNumber = EpochNumber.First
  protected val anOrderingRequest: Traced[OrderingRequest] = Traced(
    OrderingRequest(BlockFormat.SendTag, messageId = "", ByteString.EMPTY)
  )
  protected val anOrderingRequestWithInvalidTag: Traced[OrderingRequest] = Traced(
    OrderingRequest("invalidTag", messageId = "", ByteString.EMPTY)
  )
  protected val aNonEmptyOrderingRequest: Traced[OrderingRequest] = Traced(
    OrderingRequest(BlockFormat.SendTag, messageId = "", ByteString.copyFromUtf8("request"))
  )
  protected val ABatch = OrderingRequestBatch.create(
    Seq(anOrderingRequest),
    anEpochNumber,
  )
  protected val ANonEmptyBatch = OrderingRequestBatch.create(
    Seq(aNonEmptyOrderingRequest),
    anEpochNumber,
  )
  protected val ABatchWithInvalidTags = OrderingRequestBatch.create(
    Seq(anOrderingRequest, anOrderingRequestWithInvalidTag),
    anEpochNumber,
  )
  protected val ABatchId = BatchId.from(ABatch, logger)
  protected val ABatchTuple = BatchIdAndEpochNumber(ABatchId, anEpochNumber)
  protected val ANonEmptyBatchId = BatchId.from(ANonEmptyBatch, logger)
  protected val ABatchIdWithInvalidTags = BatchId.from(ABatchWithInvalidTags, logger)
  protected val OrderingTopologyNode0 = OrderingTopologyForTesting(Set(Node0))
  protected val MembershipNode0 = MembershipForTesting(Node0, OrderingTopologyNode0)
  protected val Node0Ack = AvailabilityAck(from = Node0, TestSignatures.noSignature)
  protected val Node0Acks = Set(Node0Ack)
  protected val Node1Ack = AvailabilityAck(from = Node1, TestSignatures.noSignature)
  protected val Node1Acks = Set(Node1Ack)
  protected val AnInProgressBatchMetadata =
    DisseminationStatus.InProgress(
      membership = MembershipForTesting(Node0, OrderingTopologyNode0),
      Traced(ABatchId),
      acks = Node0Acks,
      epochNumber = anEpochNumber,
      stats = ABatch.stats,
    )
  protected val WrongBatchId = BatchId.createForTesting("Wrong BatchId")
  protected val ABlockMetadata: BlockMetadata =
    BlockMetadata.mk(
      epochNumber = 0,
      blockNumber = 0,
    )
  protected val AnOrderedBlockForOutput = OrderedBlockForOutput(
    OrderedBlock(
      ABlockMetadata,
      Seq(ProofOfAvailability(ABatchId, Seq.empty, anEpochNumber)),
      CanonicalCommitSet(Set.empty),
    ),
    ViewNumber.First,
    isLastInEpoch = false, // Irrelevant for availability
    orderingMode = OrderingMode.Consensus,
    originalLeader = Node0,
  )
  protected val AnotherOrderedBlockForOutput = OrderedBlockForOutput(
    OrderedBlock(
      ABlockMetadata,
      Seq(
        ProofOfAvailability(ABatchId, Seq.empty, anEpochNumber),
        ProofOfAvailability(AnotherBatchId, Seq.empty, anEpochNumber),
      ),
      CanonicalCommitSet(Set.empty),
    ),
    ViewNumber.First,
    isLastInEpoch = false, // Irrelevant for availability
    orderingMode = OrderingMode.Consensus,
    originalLeader = Node0,
  )
  protected val ACompleteBlock = CompleteBlockData(
    AnOrderedBlockForOutput,
    Seq(ABatchId -> ABatch),
  )
  protected val Node0And1Acks = Seq(
    AvailabilityAck(from = Node0, TestSignatures.noSignature),
    AvailabilityAck(from = Node1, TestSignatures.noSignature),
  )
  protected val FirstFourNodesQuorumAcks = (0 until quorum(numberOfNodes = 4)).map { idx =>
    AvailabilityAck(from = node(idx), TestSignatures.noSignature)
  }
  protected val Nodes0And4To6Acks =
    (Range.inclusive(0, 0) ++ (4 until 7)).map { idx =>
      AvailabilityAck(from = node(idx), TestSignatures.noSignature)
    }
  protected val anotherNoSignature =
    Signature.create(
      SignatureFormat.Symbolic,
      ByteString.EMPTY,
      Fingerprint.tryFromString("another-no-fingerprint"),
      None,
    )
  protected val Node1And2Acks = Seq(
    AvailabilityAck(from = Node1, TestSignatures.noSignature),
    AvailabilityAck(from = Node2, TestSignatures.noSignature),
  )
  protected val ADisseminationProgressNode0WithNode0Vote = AnInProgressBatchMetadata
  protected val OrderingTopologyNodes0And1 =
    OrderingTopologyForTesting(Set(Node0, Node1))
  protected val MembershipNodes0And1 =
    MembershipForTesting(Node0, OrderingTopologyNodes0And1)

  protected val ADisseminationProgressNode0And1WithNode0Vote =
    ADisseminationProgressNode0WithNode0Vote.copy(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0And1)
    )
  protected val ADisseminationProgressNode0And1WithNode0And1Votes =
    AnInProgressBatchMetadata.copy(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0And1),
      acks = Node0And1Acks.toSet,
    )
  protected val OrderingTopologyNodes0To3 = OrderingTopologyForTesting(Node0To3)
  protected val MembershipNodes0To3 = MembershipForTesting(Node0, Node0To3)
  protected val Node0To6 = (0 to 6).map(node).toSet
  protected val OrderingTopologyNodes0To6 = OrderingTopologyForTesting(Node0To6)
  protected val MembershipNodes0To6 = MembershipForTesting(Node0, Node0To6)
  protected val ADisseminationProgressNode0To3WithNode0Vote =
    ADisseminationProgressNode0WithNode0Vote.copy(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0To3)
    )
  protected val ADisseminationProgressNode0To6WithNode0Vote =
    ADisseminationProgressNode0WithNode0Vote.copy(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0To6)
    )
  protected val ADisseminationProgressNode0To6WithNode0And1Vote =
    ADisseminationProgressNode0And1WithNode0And1Votes.copy(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0To6)
    )
  protected val QuorumAcksForNode0To3 =
    (0 until quorum(numberOfNodes = 4)).map { idx =>
      remoteBatchAcknowledged(idx)
    }
  protected val NonQuorumAcksForNode0To6 =
    (0 until quorum(numberOfNodes = 7) - 1).map { idx =>
      remoteBatchAcknowledged(idx)
    }
  protected val ADisseminationProgressNode0To6WithNonQuorumVotes =
    ADisseminationProgressNode0To6WithNode0Vote.copy(
      acks = (0 until quorum(numberOfNodes = 7) - 1).map { idx =>
        AvailabilityAck(from = node(idx), TestSignatures.noSignature)
      }.toSet
    )
  protected val ABatchDisseminationProgressNode0And1WithNode0Vote =
    ABatchId -> ADisseminationProgressNode0And1WithNode0Vote
  protected val ANonEmptyBatchIdDisseminationProgressNode0And1WithNode0Vote =
    ANonEmptyBatchId -> DisseminationStatus.InProgress(
      membership = MembershipForTesting(Node0, OrderingTopologyNodes0And1),
      Traced(ANonEmptyBatchId),
      acks = Node0Acks,
      epochNumber = anEpochNumber,
      stats = ANonEmptyBatch.stats,
    )
  protected val ABatchDisseminationProgressNode0To3WithNode0Vote =
    ABatchId -> ADisseminationProgressNode0To3WithNode0Vote
  protected val ABatchDisseminationProgressNode0To6WithNode0Vote =
    ABatchId -> ADisseminationProgressNode0To6WithNode0Vote
  protected val ABatchDisseminationProgressNode0To6WithNode0And1Votes =
    ABatchId -> ADisseminationProgressNode0To6WithNode0And1Vote
  protected val ABatchDisseminationProgressNode0To6WithNonQuorumVotes =
    ABatchId -> ADisseminationProgressNode0To6WithNonQuorumVotes
  protected val ProofOfAvailabilityNode0AckNode0InTopology = ProofOfAvailability(
    ABatchId,
    Node0Acks.toSeq,
    anEpochNumber,
  )
  protected val ProofOfAvailabilityNode0AckNode0To2InTopology = ProofOfAvailability(
    ABatchId,
    Node0Acks.toSeq,
    anEpochNumber,
  )
  protected val ProofOfAvailabilityNode1AckNode1InTopology = ProofOfAvailability(
    ABatchId,
    Node1Acks.toSeq,
    anEpochNumber,
  )
  protected val ProofOfAvailabilityNode1And2AcksNode1And2InTopology = ProofOfAvailability(
    ABatchId,
    Node1And2Acks,
    anEpochNumber,
  )
  protected val BatchReadyForOrderingNode0Vote =
    ABatchId -> DisseminationStatus
      .InProgress(
        MembershipForTesting(Node0, OrderingTopologyNode0),
        Traced(ABatchId),
        acks = ProofOfAvailabilityNode0AckNode0InTopology.acks.toSet,
        epochNumber = anEpochNumber,
        stats = ABatch.stats,
      )
      .update()
      .toEither
      .getOrElse(fail())
  protected val ABatchProposalNode0VoteNode0InTopology =
    Consensus.LocalAvailability.ProposalCreated(
      BlockNumber.First,
      OrderingBlock(
        Seq(ProofOfAvailabilityNode0AckNode0InTopology)
      ),
    )
  protected val ABatchProposalNode0VoteNodes0To2InTopology =
    Consensus.LocalAvailability.ProposalCreated(
      BlockNumber.First,
      OrderingBlock(
        Seq(ProofOfAvailabilityNode0AckNode0To2InTopology)
      ),
    )
  protected val ProofOfAvailabilityNode0And1VotesNodes0And1InTopology = ProofOfAvailability(
    ABatchId,
    Node0And1Acks,
    anEpochNumber,
  )
  protected val ProofOfAvailability4NodesQuorumVotesNodes0To3InTopology = ProofOfAvailability(
    ABatchId,
    FirstFourNodesQuorumAcks,
    anEpochNumber,
  )
  protected val ProofOfAvailability6NodesQuorumVotesNodes0And4To6InTopology = ProofOfAvailability(
    ABatchId,
    Nodes0And4To6Acks,
    anEpochNumber,
  )
  protected val BatchReadyForOrderingNode0And1Votes =
    ABatchId -> DisseminationStatus
      .InProgress(
        MembershipForTesting(Node0, OrderingTopologyNodes0And1),
        Traced(ABatchId),
        acks = ProofOfAvailabilityNode0And1VotesNodes0And1InTopology.acks.toSet,
        epochNumber = anEpochNumber,
        stats = ABatch.stats,
      )
      .update()
      .toEither
      .getOrElse(fail())
  protected val BatchReadyForOrdering4NodesQuorumVotes =
    ABatchId -> DisseminationStatus
      .InProgress(
        MembershipForTesting(Node0, OrderingTopologyNodes0To3),
        Traced(ABatchId),
        acks = ProofOfAvailability4NodesQuorumVotesNodes0To3InTopology.acks.toSet,
        epochNumber = anEpochNumber,
        stats = ABatch.stats,
      )
      .update()
      .toEither
      .getOrElse(fail())
  protected val AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes =
    AnotherBatchId -> DisseminationStatus
      .InProgress(
        MembershipForTesting(Node0, OrderingTopologyNodes0To6),
        Traced(AnotherBatchId),
        acks = ProofOfAvailability6NodesQuorumVotesNodes0And4To6InTopology.acks.toSet,
        epochNumber = anEpochNumber,
        stats = ABatch.stats,
      )
      .update()
      .toEither
      .getOrElse(fail())
  protected val ABatchProposalNode0And1Votes = Consensus.LocalAvailability.ProposalCreated(
    BlockNumber.First,
    OrderingBlock(
      Seq(ProofOfAvailabilityNode0And1VotesNodes0And1InTopology)
    ),
  )
  protected val ABatchProposal4NodesQuorumVotes = Consensus.LocalAvailability.ProposalCreated(
    BlockNumber.First,
    OrderingBlock(
      Seq(ProofOfAvailability4NodesQuorumVotesNodes0To3InTopology)
    ),
  )
  protected val AMissingBatchStatusNode1Ack =
    MissingBatchStatus(
      ABatchId,
      ProofOfAvailabilityNode1AckNode1InTopology,
      numberOfAttempts = 1,
      jitterStream = jitterStream,
      orderingMode = OrderingMode.Consensus,
      firstTimeWeMadeRequest = Map.empty,
    )
  protected val AMissingBatchStatusNode1And2Acks =
    MissingBatchStatus(
      ABatchId,
      ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
      numberOfAttempts = 1,
      jitterStream = jitterStream,
      orderingMode = OrderingMode.Consensus,
      firstTimeWeMadeRequest = Map.empty,
    )
  protected val ANextToBeProvidedToConsensus =
    NextToBeProvidedToConsensus(
      BlockNumber.First,
      Some(SequencingParameters.DefaultMaxBatchesPerProposal),
    )

  protected implicit val fakeTimerIgnoringUnitTestContext
      : IgnoringUnitTestContext[Availability.Message[IgnoringUnitTestEnv]] =
    IgnoringUnitTestContext()

  protected class FakeAvailabilityStore[E <: BaseIgnoringUnitTestEnv[E]](
      storage: TrieMap[BatchId, OrderingRequestBatch] = TrieMap.empty
  ) extends GenericInMemoryAvailabilityStore[E](storage) {
    override def createFuture[A](action: String)(x: () => Try[A]): () => A = () => x().success.value
    override def close(): Unit = ()
  }

  protected def createAndStartAvailability[E <: BaseIgnoringUnitTestEnv[E]](
      myId: BftNodeId = Node0,
      otherNodes: Set[BftNodeId] = Set.empty,
      otherNodesCustomKeys: Map[BftNodeId, BftKeyId] = Map.empty,
      initialEpochNumber: EpochNumber = EpochNumber.First,
      maxRequestPayloadBytes: Int = MaxBytesToDecompress.HardcodedDefault.limit.value,
      maxRequestsInBatch: Short = SequencingParameters.DefaultMaxRequestsInBatch,
      maxBatchesPerProposal: Short = SequencingParameters.DefaultMaxBatchesPerProposal,
      maxNonOrderedBatchesPerNode: Short =
        BftBlockOrdererConfig.DefaultAvailabilityMaxNonOrderedBatchesPerNode,
      mempool: ModuleRef[Mempool.Message] = fakeIgnoringModule,
      cryptoProvider: CryptoProvider[E] = failingCryptoProvider[E],
      availabilityStore: data.AvailabilityStore[E] = new FakeAvailabilityStore[E],
      clock: Clock = new SimClock(loggerFactory = loggerFactory),
      output: ModuleRef[Output.Message[E]] = fakeModuleExpectingSilence,
      consensus: ModuleRef[Consensus.Message[E]] = fakeModuleExpectingSilence,
      p2pNetworkOut: ModuleRef[P2PNetworkOut.Message] = fakeIgnoringModule,
      disseminationProtocolState: DisseminationProtocolState = new DisseminationProtocolState(),
      outputFetchProtocolState: MainOutputFetchProtocolState = new MainOutputFetchProtocolState(),
      customMembership: Option[Membership] = None,
      customMessageAuthorizer: Option[MessageAuthorizer] = None,
      jitterConstructor: (BftBlockOrdererConfig, Random) => JitterGenerator =
        OutputFetchProtocolState.createJitterGenerator,
      enableReDissemination: Boolean = false,
      outputFetchMinimumDelay: FiniteDuration =
        BftBlockOrdererConfig.DefaultOutputFetchMinimumDelay,
      availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch: FiniteDuration =
        BftBlockOrdererConfig.DefaultAvailabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch,
      rateLimiterNanoTime: () => Long = () => System.nanoTime(),
  )(implicit
      synchronizerProtocolVersion: ProtocolVersion,
      context: E#ActorContextT[Availability.Message[E]],
  ): AvailabilityModule[E] = {
    val dependencies = AvailabilityModuleDependencies[E](
      mempool,
      p2pNetworkOut,
      consensus,
      output,
    )
    val membership =
      customMembership.getOrElse(
        MembershipForTesting(
          myId,
          otherNodes,
          sequencingParameters = Some(
            SequencingParameters.create(
              maxRequestsInBatch = maxRequestsInBatch,
              maxBatchesPerBlockProposal = maxBatchesPerProposal,
            )
          ),
          maxRequestPayloadBytes = NonNegativeInt.tryCreate(maxRequestPayloadBytes),
          nodesTopologyInfos = otherNodesCustomKeys.map { case (nodeId, keyId) =>
            nodeId -> NodeTopologyInfo(Set(keyId))
          },
        )
      )
    val messageAuthorizer = customMessageAuthorizer.getOrElse(membership.orderingTopology)
    val availability = new AvailabilityModule[E](
      membership,
      initialEpochNumber,
      cryptoProvider,
      availabilityStore,
      clock,
      new Random(0),
      metrics,
      dependencies,
      loggerFactory,
      timeouts,
      disseminationProtocolState,
      outputFetchProtocolState,
      rateLimiterNanoTime = rateLimiterNanoTime,
    )(messageAuthorizer, jitterConstructor)(
      new BftBlockOrdererConfig(
        outputFetchTimeout = BftBlockOrdererConfig.DefaultOutputFetchTimeout,
        outputFetchMinimumDelay = outputFetchMinimumDelay,
        availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch =
          availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch,
        availabilityMaxNonOrderedBatchesPerNode = maxNonOrderedBatchesPerNode,
        availabilityDisseminationPatience = Option.when(enableReDissemination)(5.seconds),
      ),
      synchronizerProtocolVersion,
      MetricsContext.Empty,
      NoReportingTracerProvider.tracer,
    )
    availability.receive(Availability.Start)
    availability
  }

  protected def withFixedTimestamp(
      t: Instant,
      disseminationProgress: mutable.Map[BatchId, DisseminationStatus],
  ): Map[BatchId, DisseminationStatus] =
    disseminationProgress.view.mapValues { status =>
      val batchSentToWithFixedTimestamps =
        status.sentToLast.map { case TimestampedSend(n, _) => TimestampedSend(n, t) }
      status match {
        case ip: DisseminationStatus.InProgress =>
          ip.copy(sentToLast = batchSentToWithFixedTimestamps)
        case c: DisseminationStatus.Complete =>
          c.copy(sentToLast = batchSentToWithFixedTimestamps)
      }
    }.toMap

  protected def remoteBatchAcknowledged(idx: Int): RemoteDissemination.RemoteBatchAcknowledged =
    RemoteDissemination.RemoteBatchAcknowledged.create(
      ABatchId,
      from = node(idx),
      TestSignatures.noSignature,
    )

  protected def newMockCrypto: CryptoProvider[ProgrammableUnitTestEnv] = {
    val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
    when(cryptoProvider.psid).thenReturn(testPsid)
    when(cryptoProvider.signHash(any[Hash], any[String])(any[TraceContext], any[MetricsContext]))
      .thenReturn(() => Right(TestSignatures.noSignature))
    cryptoProvider
  }

  protected def getPoas(
      consensusCell: AtomicReference[Option[Consensus.ProtocolMessage]]
  ): Seq[ProofOfAvailability] =
    consensusCell
      .get()
      .getOrElse(fail())
      .asInstanceOf[ProposalCreated]
      .orderingBlock
      .proofs

  protected def node(n: Int): BftNodeId =
    BftNodeId(s"node$n")
}
