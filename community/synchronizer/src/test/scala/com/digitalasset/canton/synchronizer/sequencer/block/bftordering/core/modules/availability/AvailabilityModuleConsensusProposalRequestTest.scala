// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.crypto.TestSignatures.noSignature
import com.digitalasset.canton.crypto.{Hash, TestSignatures}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType.BftSignedAvailabilityMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  FakePipeToSelfQueueUnitTestContext,
  FakePipeToSelfQueueUnitTestEnv,
  IgnoringUnitTestEnv,
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftKeyId,
  BlockNumber,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.DisseminationStatus.TimestampedSend
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  MembershipForTesting,
  SequencingParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  OrderingRequestBatch,
  OrderingRequestBatchStats,
  SignedMessage,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.LocalDissemination.LocalBatchStoredSigned
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.{
  LocalDissemination,
  RemoteDissemination,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  failingCryptoProvider,
  fakeCellModule,
  fakeIgnoringModule,
  fakeModuleExpectingSilence,
  fakeRecordingModule,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.tracing.Traced
import org.scalatest.exceptions.TestFailedException
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.DurationInt

class AvailabilityModuleConsensusProposalRequestTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with AvailabilityModuleTestUtils {

  "The availability module" when {

    "it receives Consensus.CreateProposal (from local consensus) and " +
      "there are no batches ready for ordering" should {

        "record the proposal request" in {
          implicit val ctx
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext()

          val clock = new SimClock(loggerFactory = loggerFactory)
          val disseminationProtocolState =
            new DisseminationProtocolState(lastProposalRequestTime = Some(clock.now))
          val mempoolCell = new AtomicReference[Option[Mempool.Message]](None)
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)

          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              mempool = fakeCellModule(mempoolCell),
              consensus = fakeCellModule(consensusCell),
              clock = clock,
            )
          mempoolCell.get() should contain(
            Mempool.CreateLocalBatches(
              (SequencingParameters.DefaultMaxBatchesPerProposal * AvailabilityModule.DisseminateAheadMultiplier).toShort
            )
          )
          consensusCell.get() shouldBe empty

          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNode0,
                failingCryptoProvider,
              )
          )

          // because we don't have the max batches per proposal ready, we delay responding
          consensusCell.get() shouldBe empty
          ctx.lastDelayedMessage.map(_._2) should contain(Availability.DelayedProposalResponse)
          // after the delay, we still have no proposals, so we respond with that
          availability.receive(Availability.DelayedProposalResponse)
          consensusCell.get() should contain(Consensus.LocalAvailability.NoProposalAvailableYet)

          disseminationProtocolState.disseminationProgress should be(empty)
          disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
        }
      }

    "it receives the same topology (from local consensus)" should {
      "Change nothing in the dissemination progress" in {
        val disseminationProtocolState = new DisseminationProtocolState()

        implicit val actorContext
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = false)
        val availabilityStore =
          new FakeAvailabilityStore[ProgrammableUnitTestEnv](
            TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
          )
        val availability =
          createAndStartAvailability[ProgrammableUnitTestEnv](
            otherNodes = Set(Node1),
            disseminationProtocolState = disseminationProtocolState,
            availabilityStore = availabilityStore,
            consensus = fakeIgnoringModule,
            p2pNetworkOut =
              fakeModuleExpectingSilence, // Will throw if anything is sent out to the network
          )
        disseminationProtocolState.disseminationProgress.addOne(
          ABatchDisseminationProgressNode0And1WithNode0Vote
        )

        availability.receive(
          Availability.Consensus
            .CreateProposal(
              BlockNumber.First,
              EpochNumber.First,
              MembershipNodes0And1,
              failingCryptoProvider,
            )
        )

        disseminationProtocolState.disseminationProgress should contain only ABatchDisseminationProgressNode0And1WithNode0Vote // No review
        disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
      }
    }

    "it receives a topology (from local consensus) and there are disseminated in-progress batches" when {

      "they are fully disseminated" should {
        "not disseminate them again" in {

          val disseminationProtocolState = new DisseminationProtocolState()

          implicit val actorContext
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext(resolveAwaits = false)
          val availabilityStore =
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
            )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeIgnoringModule,
              p2pNetworkOut =
                fakeModuleExpectingSilence, // Will throw if anything is sent out to the network
            )
          disseminationProtocolState.disseminationProgress.addOne(
            ABatchDisseminationProgressNode0To6WithNonQuorumVotes._1 ->
              ABatchDisseminationProgressNode0To6WithNonQuorumVotes._2
                .copy(sentToLast = Node1To6.map(TimestampedSend(_, Instant.now)))
          )

          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNodes0To6,
                failingCryptoProvider,
              )
          )

          // No fetches nor self-messages because all batches are already fully disseminated
          actorContext.runPipedMessages() shouldBe empty
          actorContext.extractSelfMessages() shouldBe empty
        }
      }

      "they are partially disseminated" should {
        "disseminate them partially" in {
          val disseminationProtocolState = new DisseminationProtocolState()

          implicit val actorContext
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext(resolveAwaits = false)
          val availabilityStore =
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
            )
          val p2pNetworkOutBuffer = new mutable.ArrayBuffer[P2PNetworkOut.Message]()
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeIgnoringModule,
              p2pNetworkOut = fakeRecordingModule(p2pNetworkOutBuffer),
            )
          disseminationProtocolState.disseminationProgress.addOne(
            ABatchDisseminationProgressNode0To6WithNonQuorumVotes._1 ->
              ABatchDisseminationProgressNode0To6WithNonQuorumVotes._2
                .copy(sentToLast = Node4To6.map(TimestampedSend(_, Instant.now)))
          )

          val cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider

          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNodes0To6,
                cryptoProvider,
              )
          )

          actorContext.runPipedMessagesUntilNoMorePiped(availability)
          p2pNetworkOutBuffer.toSeq should matchPattern {
            case Seq(
                  P2PNetworkOut.Multicast(
                    _,
                    nodes,
                  )
                ) if nodes == Node2And3 => // Node1 has already acked it
          }
        }
      }
    }

    "it receives Consensus.CreateProposal (from local consensus), " +
      "there are more batches ready for ordering than " +
      "requested by local consensus and " +
      "topology is unchanged" should {

        "send a fully-sized proposal to local consensus and " +
          "have batches left ready for ordering" in {
            val disseminationProtocolState = new DisseminationProtocolState()
            val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
            implicit val ctx
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext()

            val numberOfBatchesReadyForOrdering =
              SequencingParameters.DefaultMaxBatchesPerProposal.toInt
            val batchesReadyForOrderingRange =
              0 to numberOfBatchesReadyForOrdering // both interval extremes are inclusive, i.e., 1 extra batch
            val batchIds = batchesReadyForOrderingRange
              .map(i => BatchId.createForTesting(s"batch $i"))
            val batchIdsWithDisseminationCompletions =
              batchesReadyForOrderingRange.map(n =>
                batchIds(n) -> DisseminationStatus
                  .InProgress(
                    MembershipForTesting(Node0, OrderingTopologyNode0),
                    Traced(batchIds(n)),
                    acks = ProofOfAvailabilityNode0AckNode0InTopology
                      .copy(batchId = batchIds(n))
                      .acks
                      .toSet,
                    epochNumber = anEpochNumber,
                    stats = OrderingRequestBatchStats.ForTesting,
                  )
                  .update()
                  .toEither
                  .getOrElse(fail("Batch should be complete with the given metadata"))
              )
            disseminationProtocolState.disseminationProgress.addAll(
              batchIdsWithDisseminationCompletions
            )
            val mempoolCell = new AtomicReference[Option[Mempool.Message]](None)

            val availability =
              createAndStartAvailability[ProgrammableUnitTestEnv](
                disseminationProtocolState = disseminationProtocolState,
                consensus = fakeCellModule(consensusCell),
                mempool = fakeCellModule(mempoolCell),
              )
            mempoolCell.get() should contain(
              Mempool.CreateLocalBatches(
                (SequencingParameters.DefaultMaxBatchesPerProposal * AvailabilityModule.DisseminateAheadMultiplier - numberOfBatchesReadyForOrdering - 1).toShort
              )
            )
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber.First,
                  EpochNumber.First,
                  MembershipNode0,
                  failingCryptoProvider,
                )
            )
            // because in this case we have enough batches to reach the max batches per proposal,
            // we don't need to delay the creation of the proposal at all
            ctx.lastDelayedMessage shouldBe empty

            val batchIdsWithProofsOfAvailabilityReadyForOrdering =
              batchIdsWithDisseminationCompletions
                .slice(0, numberOfBatchesReadyForOrdering)
            val proposedProofsOfAvailability =
              batchIdsWithProofsOfAvailabilityReadyForOrdering.map(_._2)
            consensusCell.get() should matchPattern {
              case Some(
                    Consensus.LocalAvailability
                      .ProposalCreated(
                        BlockNumber.First,
                        OrderingBlock(poas),
                      )
                  )
                  if poas.toSet.sizeIs == SequencingParameters.DefaultMaxBatchesPerProposal.toInt =>
            }
            ctx.sizeOfPipedMessages shouldBe 0

            disseminationProtocolState.disseminationInProgressView shouldBe empty
            disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None

            availability.receive(
              Availability.Consensus.Ordered(
                proposedProofsOfAvailability.map(_.tracedProofOfAvailability.value.batchId)
              )
            )
            disseminationProtocolState.disseminationCompleteView should
              contain only batchIdsWithDisseminationCompletions(
                numberOfBatchesReadyForOrdering
              )
            mempoolCell.get() should contain(
              Mempool.CreateLocalBatches(
                (SequencingParameters.DefaultMaxBatchesPerProposal * AvailabilityModule.DisseminateAheadMultiplier - 1).toShort
              )
            )
          }

        "return the same response if no ack is given from consensus" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
          val pipeToSelfQueue =
            new mutable.Queue[() => Option[Availability.Message[FakePipeToSelfQueueUnitTestEnv]]]()
          implicit val selfPipeRecordingContext: FakePipeToSelfQueueUnitTestContext[
            Availability.Message[FakePipeToSelfQueueUnitTestEnv]
          ] =
            FakePipeToSelfQueueUnitTestContext(pipeToSelfQueue)

          val numberOfBatchesReadyForOrdering =
            SequencingParameters.DefaultMaxBatchesPerProposal.toInt * 2
          val batchIds =
            (0 until numberOfBatchesReadyForOrdering)
              .map(i => BatchId.createForTesting(s"batch $i"))
          val batchIdsWithDisseminationCompletions =
            (0 until numberOfBatchesReadyForOrdering).map(n =>
              batchIds(n) -> DisseminationStatus
                .InProgress(
                  MembershipForTesting(Node0, OrderingTopologyNode0),
                  Traced(batchIds(n)),
                  acks = ProofOfAvailabilityNode0AckNode0InTopology
                    .copy(batchId = batchIds(n))
                    .acks
                    .toSet,
                  epochNumber = anEpochNumber,
                  stats = OrderingRequestBatchStats.ForTesting,
                )
                .update()
                .toEither
                .getOrElse(fail("Batch should be complete with the given metadata"))
            )
          disseminationProtocolState.disseminationProgress.addAll(
            batchIdsWithDisseminationCompletions
          )
          val availability = createAndStartAvailability[FakePipeToSelfQueueUnitTestEnv](
            disseminationProtocolState = disseminationProtocolState,
            consensus = fakeCellModule(consensusCell),
          )

          {
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber.First,
                  EpochNumber.First,
                  MembershipNode0,
                  failingCryptoProvider,
                )
            )
            consensusCell.get() should matchPattern {
              case Some(
                    Consensus.LocalAvailability
                      .ProposalCreated(
                        EpochNumber.First,
                        OrderingBlock(poas),
                      )
                  )
                  if poas.toSet.sizeIs == SequencingParameters.DefaultMaxBatchesPerProposal.toInt =>
            }
            pipeToSelfQueue shouldBe empty

            val proposedProofsOfAvailability = getPoas(consensusCell)
            consensusCell.set(None)

            // if we ask for a proposal again without acking the previous response, we'll get the same thing again
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber(1),
                  EpochNumber.First,
                  MembershipNode0,
                  failingCryptoProvider,
                )
            )
            consensusCell.get() should contain(
              Consensus.LocalAvailability
                .ProposalCreated(
                  BlockNumber(1),
                  OrderingBlock(proposedProofsOfAvailability),
                )
            )
            pipeToSelfQueue shouldBe empty

            consensusCell.set(None)

            // now we ask for a new proposal, but ack the previous one
            availability.receive(
              Availability.Consensus.CreateProposal(
                BlockNumber(2),
                EpochNumber.First,
                MembershipNode0,
                failingCryptoProvider,
                orderedBatchIds = proposedProofsOfAvailability.map(_.batchId),
              )
            )

            pipeToSelfQueue shouldBe empty
          }

          {
            val proposedProofsOfAvailability = getPoas(consensusCell)

            consensusCell.get() should contain(
              Consensus.LocalAvailability
                .ProposalCreated(BlockNumber(2), OrderingBlock(proposedProofsOfAvailability))
            )

            availability.receive(
              Availability.Consensus.Ordered(proposedProofsOfAvailability.map(_.batchId))
            )
          }

          disseminationProtocolState.disseminationProgress should be(empty)
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
        }
      }

    "it receives Consensus.CreateProposal (from local consensus), " +
      "there are fewer batches ready for ordering than " +
      "requested by local consensus and " +
      "topology is unchanged" should {

        def createBatchIdsWithDisseminationCompletions(numberOfBatches: Int) = {
          val batchIds =
            (0 until numberOfBatches)
              .map(i => BatchId.createForTesting(s"batch $i"))
          (0 until numberOfBatches).map(n =>
            batchIds(n) -> DisseminationStatus
              .InProgress(
                MembershipForTesting(Node0, OrderingTopologyNode0),
                Traced(batchIds(n)),
                acks = ProofOfAvailabilityNode0AckNode0InTopology
                  .copy(batchId = batchIds(n))
                  .acks
                  .toSet,
                epochNumber = anEpochNumber,
                stats = OrderingRequestBatchStats.ForTesting,
              )
              .update()
              .toEither
              .getOrElse(fail("Batch should be complete with the given metadata"))
          )
        }

        "send a non-empty but not fully-sized proposal to local consensus and " +
          "have no batches left ready for ordering" in {
            val clock = new SimClock(loggerFactory = loggerFactory)
            val disseminationProtocolState =
              new DisseminationProtocolState(lastProposalRequestTime = Some(clock.now))
            val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
            implicit val ctx
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext()
            val numberOfBatchesReadyForOrdering =
              SequencingParameters.DefaultMaxBatchesPerProposal.toInt - 2
            val batchIdsWithDisseminationCompletions =
              createBatchIdsWithDisseminationCompletions(numberOfBatchesReadyForOrdering)
            disseminationProtocolState.disseminationProgress.addAll(
              batchIdsWithDisseminationCompletions
            )
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              consensus = fakeCellModule(consensusCell),
            )
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber.First,
                  EpochNumber.First,
                  MembershipNode0,
                  failingCryptoProvider,
                )
            )
            disseminationProtocolState.disseminationInProgressView.toList shouldBe (empty)
            disseminationProtocolState.disseminationCompleteView.toList should not be (empty)
            disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe defined

            // because we don't have the max batches per proposal ready, we delay responding
            consensusCell.get() shouldBe empty
            ctx.lastDelayedMessage.map(_._2) should contain(Availability.DelayedProposalResponse)

            // after the delay, send the batches that we have, even if its not the max batch size
            availability.receive(Availability.DelayedProposalResponse)
            disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe empty
            val proposedProofsOfAvailability =
              batchIdsWithDisseminationCompletions.map(_._2).map(_.tracedProofOfAvailability)
            consensusCell.get() should matchPattern {
              case Some(
                    Consensus.LocalAvailability
                      .ProposalCreated(BlockNumber.First, OrderingBlock(poas))
                  ) if poas.toSet.sizeIs == numberOfBatchesReadyForOrdering =>
            }
            ctx.sizeOfPipedMessages shouldBe 0

            availability.receive(
              Availability.Consensus.Ordered(proposedProofsOfAvailability.map(_.value.batchId))
            )
            disseminationProtocolState.disseminationInProgressView should be(empty)
          }

        "send fully-sized proposal to local consensus if dissemination adds enough" +
          "extra batches before end of delayed response " in {
            val clock = new SimClock(loggerFactory = loggerFactory)
            val disseminationProtocolState =
              new DisseminationProtocolState(lastProposalRequestTime = Some(clock.now))
            val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
            implicit val ctx
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext()
            val numberOfBatchesReadyForOrdering =
              SequencingParameters.DefaultMaxBatchesPerProposal.toInt - 2
            val batchIdsWithDisseminationCompletions =
              createBatchIdsWithDisseminationCompletions(numberOfBatchesReadyForOrdering)
            disseminationProtocolState.disseminationProgress.addAll(
              batchIdsWithDisseminationCompletions
            )
            val cryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
            when(cryptoProvider.psid).thenReturn(testPsid)
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              consensus = fakeCellModule(consensusCell),
              cryptoProvider = cryptoProvider,
            )
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber.First,
                  EpochNumber.First,
                  MembershipNode0,
                  cryptoProvider,
                )
            )
            // we are one batch short of reaching the max batches per proposal, so we delay the response
            consensusCell.get() shouldBe empty
            ctx.lastDelayedMessage.map(_._2) should contain(Availability.DelayedProposalResponse)

            // add two batches that still need an ack
            disseminationProtocolState.disseminationProgress.addOne(
              ABatchDisseminationProgressNode0And1WithNode0Vote
            )
            disseminationProtocolState.disseminationProgress.addOne(
              ANonEmptyBatchIdDisseminationProgressNode0And1WithNode0Vote
            )

            def applyAck(msg: RemoteDissemination.RemoteBatchAcknowledged): Unit = {
              availability.receive(msg)
              verify(cryptoProvider).verifySignature(
                AvailabilityAck.hashFor(
                  msg.batchId,
                  anEpochNumber,
                  msg.from,
                  metrics,
                  testPsid,
                  synchronizerProtocolVersion,
                ),
                msg.from,
                msg.signature,
                operationId = "availability-signature-verify-ack",
              )
              availability.receive(
                LocalDissemination.RemoteBatchAcknowledgeVerified(
                  msg.batchId,
                  msg.from,
                  msg.signature,
                )
              )
            }
            // one ack is not enough to reach max batches per proposal
            applyAck(remoteBatchAcknowledged(idx = 1))
            consensusCell.get() shouldBe empty

            val msg2 = RemoteDissemination.RemoteBatchAcknowledged.create(
              ANonEmptyBatchId,
              from = node(1),
              TestSignatures.noSignature,
            )

            // with the second ack, we reach the max batches per proposal
            applyAck(msg2)
            // that causes availability to respond to consensus and quit delaying the response
            consensusCell.get() should matchPattern {
              case Some(
                    Consensus.LocalAvailability
                      .ProposalCreated(BlockNumber.First, OrderingBlock(poas))
                  )
                  if poas.toSet.sizeIs == SequencingParameters.DefaultMaxBatchesPerProposal.toInt =>
            }
          }

      }

    "it receives Consensus.CreateProposal (from local consensus), " +
      "there are no batches ready for ordering but " +
      "the new topology has a smaller weak quorum and " +
      "an in-progress batch already has a new weak quorum" should {

        "move the in-progress batch to ready and " +
          "send it in a proposal to local consensus" in {
            val disseminationProtocolState = new DisseminationProtocolState()
            val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
            implicit val ctx
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext()

            disseminationProtocolState.disseminationProgress.addOne(
              ABatchDisseminationProgressNode0To6WithNonQuorumVotes
            )
            val availability =
              createAndStartAvailability[ProgrammableUnitTestEnv](
                disseminationProtocolState = disseminationProtocolState,
                consensus = fakeCellModule(consensusCell),
              )
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber.First,
                  EpochNumber.First,
                  MembershipNodes0To3,
                  failingCryptoProvider,
                )
            )

            disseminationProtocolState.disseminationInProgressView should be(empty)

            val poa =
              ADisseminationProgressNode0To6WithNonQuorumVotes
                .copy(membership = MembershipForTesting(Node0, OrderingTopologyNodes0To3))
                .update()
                .toEither
                .getOrElse(fail("PoA should be ready in new topology but isn't"))
                .tracedProofOfAvailability
                .value

            disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
            consensusCell.get() should contain(
              Consensus.LocalAvailability
                .ProposalCreated(BlockNumber.First, OrderingBlock(Seq(poa)))
            )
            ctx.sizeOfPipedMessages shouldBe 1 // We'll try to complete dissemination while the batch isn't yet ordered

            availability.receive(Availability.Consensus.Ordered(Seq(poa.batchId)))
            disseminationProtocolState.disseminationCompleteView should be(empty)
          }
      }

    "it receives Consensus.CreateProposal (from local consensus) and " +
      "there is a batch ready for ordering but " +
      "the new topology has a bigger weak quorum and " +
      "the batch that was ready for ordering doesn't have a new weak quorum" should {

        "complete batch dissemination" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
          implicit val actorContext
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext()

          disseminationProtocolState.disseminationProgress.addOne(BatchReadyForOrderingNode0Vote)
          val availabilityStore =
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
            )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeCellModule(consensusCell),
            )
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNodes0To6,
                failingCryptoProvider,
              )
          )
          availability.receive(Availability.DelayedProposalResponse)
          val membership = availability.getActiveMembership
          val reviewedProgress =
            BatchReadyForOrderingNode0Vote._2
              .changeMembership(membership.copy(orderingTopology = OrderingTopologyNodes0To6))
              .toEither
              .leftOrFail("Batch should not be complete in new topology")
          disseminationProtocolState.disseminationInProgressView should contain only (ABatchId -> reviewedProgress
            // Regressions are reset by metrics emission
            .copy(regressionsToSigning = 0, disseminationRegressions = 0))
          disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
          disseminationProtocolState.disseminationCompleteView should be(empty)

          consensusCell.get() should contain(Consensus.LocalAvailability.NoProposalAvailableYet)

          val selfSendMessages = actorContext.runPipedMessages()
          selfSendMessages should contain only
            Availability.LocalDissemination.LocalBatchesStoredSigned(
              Seq(
                LocalBatchStoredSigned(Traced(ABatchId), ABatch, membership, signature = None)
              )
            )
        }
      }

    "it receives Consensus.CreateProposal (from local consensus), " +
      "there is a pending proposal request from consensus," +
      "there is a batch ready for ordering," +
      "there is a batch in progress but " +
      "the new topology has a smaller weak quorum; after that " +
      "the in-progress batch has a new weak quorum and " +
      "the batch that was ready for ordering doesn't have a new weak quorum" should {

        "move the previously in-progress batch to ready, " +
          "move the previously ready batch to in-progress, " +
          "propose only the ready batch to local consensus and " +
          "complete dissemination of the in-progress batch" in {
            val disseminationProtocolState = new DisseminationProtocolState()
            val consensusBuffer =
              new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]]()
            implicit val ctx
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext()

            // This in-progress batch will become ready in the new topology
            disseminationProtocolState.disseminationProgress.addOne(
              ABatchDisseminationProgressNode0To6WithNode0And1Votes
            )
            // This ready batch will become stale in the new topology
            disseminationProtocolState.disseminationProgress.addOne(
              AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes
            )
            // We need local consensus pulls for both the in-progress and ready batches, to ensure that
            //  the ready batch that becomes stale is not included in a proposal to consensus even
            //  if there is one pending.
            disseminationProtocolState.nextToBeProvidedToConsensus =
              NextToBeProvidedToConsensus(BlockNumber.First, Some(1))
            val availabilityStore = new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch, AnotherBatchId -> ABatch)
            )
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeRecordingModule(consensusBuffer),
            )
            availability.receive(
              Availability.Consensus
                .CreateProposal(
                  BlockNumber(1),
                  EpochNumber.First,
                  MembershipNodes0To3,
                  failingCryptoProvider,
                )
            )

            val reviewedProgress =
              AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2
                .changeMembership(
                  availability.getActiveMembership
                    .copy(orderingTopology = OrderingTopologyNodes0To3)
                )
                .toEither
                .leftOrFail("Batch should not be complete in new topology")
            disseminationProtocolState.disseminationProgress should contain(
              AnotherBatchId ->
                // Regressions are reset by metrics emission
                reviewedProgress.copy(regressionsToSigning = 0, disseminationRegressions = 0)
            )
            disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
            disseminationProtocolState
              .disseminationStatusView(_.asComplete)
              .map(_._1) should contain(
              ABatchId
            )

            val proposedProofsOfAvailability = ADisseminationProgressNode0To6WithNonQuorumVotes
              .copy(membership =
                availability.getActiveMembership.copy(orderingTopology = OrderingTopologyNodes0To3)
              )
              .update()
              .toEither
              .getOrElse(
                fail("PoA should be ready in new topology but isn't")
              )
              .tracedProofOfAvailability
              .value

            val poa = proposedProofsOfAvailability
            consensusBuffer should contain only
              Consensus.LocalAvailability.ProposalCreated(
                BlockNumber(1),
                OrderingBlock(Seq(poa)),
              )

            val selfMessages = ctx.runPipedMessages()
            selfMessages should contain only
              Availability.LocalDissemination
                .LocalBatchesStoredSigned(
                  Seq(
                    LocalBatchStoredSigned(
                      Traced(ABatchId),
                      ABatch,
                      MembershipNodes0To3,
                      signature = None,
                    ),
                    LocalBatchStoredSigned(
                      Traced(AnotherBatchId),
                      ABatch,
                      MembershipNodes0To3,
                      signature = None,
                    ),
                  )
                )
          }
      }
  }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there is a batch ready for ordering, containing ack from node that will be removed" +
    "the new topology has a smaller weak quorum; after that " +
    "the batch that was ready for ordering have a new weak quorum" should {

      "keep the previously ready batch but without the removed node" +
        "propose the ready batch to local consensus" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          val consensusBuffer =
            new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]]()
          implicit val ctx
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext()

          val acksBefore = ProofOfAvailability6NodesQuorumVotesNodes0And4To6InTopology.acks

          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              consensus = fakeRecordingModule(consensusBuffer),
            )
          disseminationProtocolState.disseminationProgress.addOne(
            ABatchId -> DisseminationStatus
              .InProgress(
                availability.getActiveMembership.copy(orderingTopology = OrderingTopologyNodes0To6),
                Traced(ABatchId),
                acks = acksBefore.toSet,
                epochNumber = anEpochNumber,
                stats = ABatch.stats,
              )
              .update()
              .toEither
              .getOrElse(fail("Batch should be complete with the given metadata"))
          )
          val newMembership =
            MembershipForTesting(Node0, Node0To6.filterNot(_ == "node6"))
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                newMembership,
                failingCryptoProvider,
              )
          )
          val acksAfter = acksBefore.filterNot(_.from == "node6")

          val poa = ProofOfAvailability(ABatchId, acks = acksAfter, anEpochNumber)

          disseminationProtocolState.disseminationInProgressView shouldBe empty
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
          disseminationProtocolState.disseminationCompleteView
            .map(_._1) should contain only ABatchId

          ctx.sizeOfPipedMessages shouldBe 1 // We'll try to complete dissemination while the batch isn't yet ordered

          consensusBuffer shouldBe Seq(
            Consensus.LocalAvailability.ProposalCreated(
              BlockNumber.First,
              OrderingBlock(Seq(poa)),
            )
          )
        }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there is a batch ready for ordering but " +
    "the new topology has the same size but different keys and " +
    "invalidates one of its acks from other nodes" should {

      "move the previously ready batch to in-progress and " +
        "complete dissemination of the in-progress batch" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          val consensusBuffer =
            new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]]()
          implicit val ctx
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext()

          // This ready batch will become stale in the new topology
          disseminationProtocolState.disseminationProgress.addOne(
            AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes
          )

          val availabilityStore = new FakeAvailabilityStore[ProgrammableUnitTestEnv](
            TrieMap[BatchId, OrderingRequestBatch](
              AnotherBatchId -> ABatch
            )
          )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeRecordingModule(consensusBuffer),
            )
          val newMembership =
            MembershipForTesting(
              Node0,
              OrderingTopologyNodes0To6.copy(
                nodesTopologyInfo =
                  OrderingTopologyNodes0To6.nodesTopologyInfo.map { case (nodeId, nodeInfo) =>
                    // Change the key of node5 and node6 so that the PoA is only left with 2 valid acks < f+1 = 3
                    nodeId -> (if (nodeId == "node5" || nodeId == "node6")
                                 nodeInfo.copy(keyIds =
                                   Set(
                                     BftKeyId(
                                       anotherNoSignature.authorizingLongTermKey.toProtoPrimitive
                                     )
                                   )
                                 )
                               else nodeInfo)
                  }
              ),
            )
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                newMembership,
                failingCryptoProvider,
              )
          )

          val reviewedProgress =
            AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2
              .changeMembership(newMembership)
              .toEither
              .leftOrFail("Progress was not regressed")

          disseminationProtocolState.disseminationInProgressView should contain only (AnotherBatchId ->
            // Regressions are reset by metrics emission
            reviewedProgress.copy(regressionsToSigning = 0, disseminationRegressions = 0))
          disseminationProtocolState.nextToBeProvidedToConsensus shouldBe
            NextToBeProvidedToConsensus(BlockNumber.First, Some(16))
          disseminationProtocolState.disseminationCompleteView shouldBe empty
          consensusBuffer should contain(Consensus.LocalAvailability.NoProposalAvailableYet)

          val selfMessages = ctx.runPipedMessages()
          selfMessages should contain only Availability.LocalDissemination
            .LocalBatchesStoredSigned(
              Seq(
                LocalBatchStoredSigned(
                  Traced(AnotherBatchId),
                  ABatch,
                  newMembership,
                  signature = None,
                )
              )
            )
        }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there is a batch ready for ordering but " +
    "the new topology has the same size but different keys and " +
    "invalidates the ack from the disseminating node" should {

      "move the previously ready batch to in-progress, " +
        "sign the batch again and " +
        "re-disseminate the in-progress batch to all recipients" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          val spiedNoSignatureCryptoProvider =
            spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
          val consensusBuffer =
            new ArrayBuffer[Consensus.Message[ProgrammableUnitTestEnv]]()
          val p2pNetworkOutBuffer = new ArrayBuffer[P2PNetworkOut.Message]()
          implicit val ctx
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]]()

          // This ready batch will become stale in the new topology
          disseminationProtocolState.disseminationProgress.addOne(
            AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._1 ->
              AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2.copy(sentToLast =
                Set(Node1).map(TimestampedSend(_, Instant.now))
              )
          )

          val availabilityStore = new FakeAvailabilityStore[ProgrammableUnitTestEnv](
            TrieMap[BatchId, OrderingRequestBatch](
              AnotherBatchId -> ABatch
            )
          )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeRecordingModule(consensusBuffer),
              p2pNetworkOut = fakeRecordingModule(p2pNetworkOutBuffer),
              cryptoProvider = spiedNoSignatureCryptoProvider,
            )
          val newMembership =
            MembershipForTesting(
              Node0,
              OrderingTopologyNodes0To6.copy(
                nodesTopologyInfo =
                  OrderingTopologyNodes0To6.nodesTopologyInfo.map { case (nodeId, nodeInfo) =>
                    // Change the key of node0 and node6 so that the PoA is only left with 1 valid ack < f+1 = 3
                    //  and it will be re-signed and disseminated by node0
                    nodeId -> (if (nodeId == "node0" || nodeId == "node5" || nodeId == "node6")
                                 nodeInfo.copy(keyIds =
                                   Set(
                                     BftKeyId(
                                       anotherNoSignature.authorizingLongTermKey.toProtoPrimitive
                                     )
                                   )
                                 )
                               else nodeInfo)
                  }
              ),
            )
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                newMembership,
                spiedNoSignatureCryptoProvider,
              )
          )

          val t = Instant.now
          withFixedTimestamp(
            t,
            disseminationProtocolState.disseminationProgress,
          ) should contain only (AnotherBatchId ->
            AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2
              .changeMembership(newMembership)
              .toEither
              .leftOrFail("Progress was not regressed")
              .copy(
                sentToLast = Set(TimestampedSend(Node1, t)),
                acks = AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2.acks
                  .filterNot(a => a.from == "node0" || a.from == "node5" || a.from == "node6"),
                // Regressions are reset by metrics emission
                regressionsToSigning = 0,
                disseminationRegressions = 0,
              ))
          disseminationProtocolState.nextToBeProvidedToConsensus shouldBe
            NextToBeProvidedToConsensus(BlockNumber.First, Some(16))
          disseminationProtocolState.disseminationCompleteView shouldBe empty
          consensusBuffer should contain(Consensus.LocalAvailability.NoProposalAvailableYet)

          val pipedMessages = ctx.runPipedMessages()
          pipedMessages should contain only Availability.LocalDissemination
            .LocalBatchesStored(
              Seq(Traced(AnotherBatchId) -> ABatch)
            )

          pipedMessages.foreach(availability.receive)

          ctx.runPipedMessagesUntilNoMorePiped(availability)

          // Node 0 signed, so also acked

          verify(spiedNoSignatureCryptoProvider, times(1)).signHash(
            any[Hash],
            eqTo("availability-sign-local-batchId"),
          )(anyTraceContext, any[MetricsContext])

          withFixedTimestamp(
            t,
            disseminationProtocolState.disseminationProgress,
          ) should contain only (AnotherBatchId ->
            AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2
              .changeMembership(newMembership)
              .toEither
              .leftOrFail("Progress was not regressed")
              .copy(
                sentToLast = Set(
                  TimestampedSend(Node1, t),
                  TimestampedSend(Node2, t),
                  TimestampedSend(Node3, t),
                  TimestampedSend(node(5), t),
                  TimestampedSend(node(6), t),
                ),
                acks = AnotherBatchReadyForOrdering6NodesQuorumNodes0And4To6Votes._2.acks
                  .filterNot(a => a.from == "node5" || a.from == "node6"),
                // Regressions are reset by metrics emission
                regressionsToSigning = 0,
                disseminationRegressions = 0,
              ))

          // For dissemination we expect 1 message signing and 1 multicast to the nodes that need to receive the batch,
          //  i.e., the ones in the active membership that hadn't acked it and weren't yet sent the batch.

          val disseminationMessage = Availability.RemoteDissemination.RemoteBatch
            .create(AnotherBatchId, ABatch, from = Node0)

          verify(spiedNoSignatureCryptoProvider, times(1)).signMessage(
            eqTo(disseminationMessage),
            eqTo(BftSignedAvailabilityMessage),
          )(anyTraceContext, any[MetricsContext])
          val remoteMessage =
            P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
              SignedMessage.create(disseminationMessage, noSignature)(testedProtocolVersion)
            )
          p2pNetworkOutBuffer should contain only
            P2PNetworkOut
              .Multicast(
                remoteMessage,
                Set(Node2, Node3, node(5), node(6)),
              )
        }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there are expired batches ready for ordering" should {

      "only propose non-expired batches and remove the expired batches from the dissemination status " in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
        val initialEpochNumber = EpochNumber(OrderingRequestBatch.BatchValidityDurationEpochs + 1L)
        implicit val ctx
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]]()

        val availability =
          createAndStartAvailability[ProgrammableUnitTestEnv](
            consensus = fakeCellModule(consensusCell),
            disseminationProtocolState = disseminationProtocolState,
            initialEpochNumber = EpochNumber(initialEpochNumber - 1L),
          )

        val (validBatchIds, expiredBatchIds) = {
          val numberOfBatchesReadyForOrdering =
            SequencingParameters.DefaultMaxBatchesPerProposal.toInt
          val batchIds =
            (0 until numberOfBatchesReadyForOrdering).map(i =>
              BatchId.createForTesting(s"batch $i")
            )
          (
            batchIds.take(numberOfBatchesReadyForOrdering / 2),
            batchIds.drop(numberOfBatchesReadyForOrdering / 2),
          )
        }

        {
          def batchIdWithMetadata(batchId: BatchId, epochNumber: EpochNumber) =
            batchId -> DisseminationStatus
              .InProgress(
                MembershipForTesting(Node0, OrderingTopologyNode0),
                Traced(batchId),
                acks =
                  ProofOfAvailabilityNode0AckNode0InTopology.copy(batchId = batchId).acks.toSet,
                epochNumber = epochNumber,
                stats = OrderingRequestBatchStats.ForTesting,
              )
              .update()
              .toEither
              .getOrElse(fail("Batch should be complete with the given metadata"))

          val validBatchIdsWithMetadata =
            validBatchIds.map(batchId => batchIdWithMetadata(batchId, initialEpochNumber))
          val expiredBatchIdsWithMetadata =
            expiredBatchIds.map(batchId => batchIdWithMetadata(batchId, EpochNumber.First))
          disseminationProtocolState.disseminationProgress.addAll(
            validBatchIdsWithMetadata ++ expiredBatchIdsWithMetadata
          )
        }

        loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                initialEpochNumber,
                MembershipNode0,
                failingCryptoProvider,
              )
          ),
          log => {
            log.level shouldBe Level.INFO
            log.message should include("discarding expired batches")
          },
        )

        inside(consensusCell.get()) {
          case Some(
                Consensus.LocalAvailability
                  .ProposalCreated(
                    BlockNumber.First,
                    OrderingBlock(poas),
                  )
              ) =>
            poas.map(_.batchId) should contain theSameElementsAs validBatchIds
        }

        disseminationProtocolState.disseminationCompleteView
          .map(_._1) should contain theSameElementsAs validBatchIds
      }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there are expired batches being disseminated" should {

      "remove the expired batches from dissemination" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
        val initialEpochNumber = EpochNumber(OrderingRequestBatch.BatchValidityDurationEpochs + 1L)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            consensus = fakeCellModule(consensusCell),
            disseminationProtocolState = disseminationProtocolState,
            initialEpochNumber = EpochNumber(initialEpochNumber - 1L),
          )

        val (validBatchIds, expiredBatchIds) = {
          val numberOfBatchesInDissemination = 10
          val batchIds =
            (0 until numberOfBatchesInDissemination).map(i => BatchId.createForTesting(s"batch $i"))
          (
            batchIds.take(numberOfBatchesInDissemination / 2),
            batchIds.drop(numberOfBatchesInDissemination / 2),
          )
        }

        {
          def batchIdWithMetadata(batchId: BatchId, epochNumber: EpochNumber) =
            batchId -> DisseminationStatus.InProgress(
              MembershipForTesting(Node0, OrderingTopologyNodes0To3),
              Traced(batchId),
              acks = Set(AvailabilityAck(Node0, TestSignatures.noSignature)),
              epochNumber = epochNumber,
              stats = OrderingRequestBatchStats.ForTesting,
            )

          val validBatchIdsWithMetadata =
            validBatchIds.map(batchId => batchIdWithMetadata(batchId, initialEpochNumber))
          val expiredBatchIdsWithMetadata =
            expiredBatchIds.map(batchId => batchIdWithMetadata(batchId, EpochNumber.First))
          disseminationProtocolState.disseminationProgress.addAll(
            validBatchIdsWithMetadata ++ expiredBatchIdsWithMetadata
          )
        }

        loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                initialEpochNumber,
                MembershipNodes0To3,
                failingCryptoProvider,
              )
          ),
          log => {
            log.level shouldBe Level.INFO
            log.message should include("discarding expired batches")
          },
        )

        disseminationProtocolState.disseminationInProgressView.map(
          _._1
        ) should contain theSameElementsAs validBatchIds
      }
    }

  "it receives multiple Consensus.CreateProposal (from local consensus) and " +
    "no batches are ready for ordering" should {

      "discard all requests but the one for the highest block" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val consensusBuffer = new ArrayBuffer[Consensus.Message[IgnoringUnitTestEnv]]()

        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            disseminationProtocolState = disseminationProtocolState,
            consensus = fakeRecordingModule(consensusBuffer),
          )

        Seq(1, 2, 3).foreach { blockNum =>
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber(blockNum.toLong),
                EpochNumber.First,
                MembershipNode0,
                failingCryptoProvider,
              )
          )
        }

        disseminationProtocolState.nextToBeProvidedToConsensus shouldBe
          NextToBeProvidedToConsensus(
            BlockNumber(3),
            Some(SequencingParameters.DefaultMaxBatchesPerProposal),
          )
      }

      "abort if a request is made for a previous block" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val consensusBuffer = new ArrayBuffer[Consensus.Message[IgnoringUnitTestEnv]]()

        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            disseminationProtocolState = disseminationProtocolState,
            consensus = fakeRecordingModule(consensusBuffer),
          )

        // A proposal request for expected block 0 is OK
        availability.receive(
          Availability.Consensus
            .CreateProposal(
              BlockNumber.First,
              EpochNumber.First,
              MembershipNode0,
              failingCryptoProvider,
            )
        )

        // A proposal request for already requested block 0 fails
        suppressProblemLogs(
          a[TestFailedException] should be thrownBy (availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNode0,
                failingCryptoProvider,
              )
          )),
          count = 2,
        )

        // A proposal request for blocks greater than minimum expected 1 is OK
        availability.receive(
          Availability.Consensus
            .CreateProposal(
              BlockNumber(2),
              EpochNumber.First,
              MembershipNode0,
              failingCryptoProvider,
            )
        )

        // A proposal request for a previous block fails
        suppressProblemLogs(
          a[TestFailedException] should be thrownBy (availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNode0,
                failingCryptoProvider,
              )
          )),
          count = 2,
        )
      }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "there are both in-progress and complete batches with expired patience, " +
    "and the topology has not changed" should {

      "trigger re-dissemination for both in-progress and complete batches" when {
        "re-dissemination is enabled" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          implicit val actorContext
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext(resolveAwaits = false)

          val longAgo = CantonTimestamp.Epoch

          val longAgoInstant = longAgo.toInstant
          val inProgressBatch =
            ABatchId -> ADisseminationProgressNode0To3WithNode0Vote
              .copy(sentToLast = Node1To3.map(TimestampedSend(_, longAgoInstant)))

          val completeBatch =
            AnotherBatchId -> DisseminationStatus
              .InProgress(
                membership = MembershipNodes0To3,
                Traced(AnotherBatchId),
                acks = Set(
                  AvailabilityAck(from = Node0, TestSignatures.noSignature),
                  AvailabilityAck(from = Node1, TestSignatures.noSignature),
                ),
                epochNumber = anEpochNumber,
                stats = ABatch.stats,
                sentToLast = Node2And3.map(TimestampedSend(_, longAgoInstant)),
              )
              .update()
              .toEither
              .getOrElse(fail("Batch should be complete with 2 acks in a 4-node topology"))

          disseminationProtocolState.disseminationProgress.addOne(inProgressBatch)
          disseminationProtocolState.disseminationProgress.addOne(completeBatch)

          val availabilityStore =
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch, AnotherBatchId -> ABatch)
            )

          val clock =
            new SimClock(
              // 10s after the last sent timestamps, exceeding patience
              start = longAgo.add(10.seconds),
              loggerFactory = loggerFactory,
            )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeIgnoringModule,
              customMembership = Some(MembershipNodes0To3),
              clock = clock,
              enableReDissemination = true,
            )

          // Send CreateProposal with the same topology
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNodes0To3,
                failingCryptoProvider,
              )
          )

          // Both the in-progress and complete batches should trigger re-dissemination
          //  because their patience has expired and they miss acks
          val selfSendMessages = actorContext.runPipedMessages()
          selfSendMessages should have size 1
          selfSendMessages.head should matchPattern {
            case Availability.LocalDissemination.LocalBatchesStoredSigned(batches)
                if batches.sizeIs == 2 && batches
                  .map(_.batchId.value)
                  .sorted == Seq(ABatchId, AnotherBatchId).sorted =>
          }
        }
      }

      "do not trigger re-dissemination for both in-progress and complete batches" when {
        "re-dissemination is disabled (default)" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          implicit val actorContext
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext(resolveAwaits = false)

          val longAgo = CantonTimestamp.Epoch

          val longAgoInstant = longAgo.toInstant
          val inProgressBatch =
            ABatchId -> ADisseminationProgressNode0To3WithNode0Vote
              .copy(sentToLast = Node1To3.map(TimestampedSend(_, longAgoInstant)))

          val completeBatch =
            AnotherBatchId -> DisseminationStatus
              .InProgress(
                membership = MembershipNodes0To3,
                Traced(AnotherBatchId),
                acks = Set(
                  AvailabilityAck(from = Node0, TestSignatures.noSignature),
                  AvailabilityAck(from = Node1, TestSignatures.noSignature),
                ),
                epochNumber = anEpochNumber,
                stats = ABatch.stats,
                sentToLast = Node2And3.map(TimestampedSend(_, longAgoInstant)),
              )
              .update()
              .toEither
              .getOrElse(fail("Batch should be complete with 2 acks in a 4-node topology"))

          disseminationProtocolState.disseminationProgress.addOne(inProgressBatch)
          disseminationProtocolState.disseminationProgress.addOne(completeBatch)

          val availabilityStore =
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch, AnotherBatchId -> ABatch)
            )

          val clock =
            new SimClock(
              // 10s after the last sent timestamps, exceeding patience
              start = longAgo.add(10.seconds),
              loggerFactory = loggerFactory,
            )
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              availabilityStore = availabilityStore,
              consensus = fakeIgnoringModule,
              customMembership = Some(MembershipNodes0To3),
              clock = clock,
            )

          // Send CreateProposal with the same topology
          availability.receive(
            Availability.Consensus
              .CreateProposal(
                BlockNumber.First,
                EpochNumber.First,
                MembershipNodes0To3,
                failingCryptoProvider,
              )
          )

          // Both the in-progress and complete batches should not trigger re-dissemination
          val selfSendMessages = actorContext.runPipedMessages()
          selfSendMessages shouldBe empty
        }
      }
    }

  "it receives Consensus.CreateProposal (from local consensus), " +
    "then Dissemination.LocalBatchStoredSigned (from self), " +
    "the active membership is different from the signing one and" +
    "it has rotated the key of the disseminator" should {
      "update the acks and re-sign" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val availabilityStore =
          new FakeAvailabilityStore[ProgrammableUnitTestEnv](
            TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
          )
        val availability =
          createAndStartAvailability[ProgrammableUnitTestEnv](
            availabilityStore = availabilityStore,
            disseminationProtocolState = disseminationProtocolState,
            consensus = fakeIgnoringModule,
          )
        val membership = availability.getActiveMembership
        val newMembership = MembershipForTesting(
          Node0,
          OrderingTopologyNode0.copy(
            nodesTopologyInfo =
              OrderingTopologyNode0.nodesTopologyInfo.map { case (nodeId, nodeInfo) =>
                // Change the key of node0 and node6 so that the PoA is only left with 1 valid ack < f+1 = 3
                //  and it will be re-signed and disseminated by node0
                nodeId ->
                  nodeInfo.copy(keyIds =
                    Set(BftKeyId(anotherNoSignature.authorizingLongTermKey.toProtoPrimitive))
                  )
              }
          ),
        )
        availability.receive(
          Availability.Consensus
            .CreateProposal(
              BlockNumber.First,
              EpochNumber.First,
              newMembership,
              failingCryptoProvider,
            )
        )
        availability.receive(
          Availability.LocalDissemination.LocalBatchesStoredSigned(
            Seq(
              LocalBatchStoredSigned(
                Traced(ABatchId),
                ABatch,
                membership,
                signature = Some(TestSignatures.noSignature),
              )
            )
          )
        )

        disseminationProtocolState.disseminationProgress should contain only (ABatchId ->
          ADisseminationProgressNode0WithNode0Vote
            .changeMembership(newMembership)
            .toEither
            .leftOrFail("Progress was not updated with new membership"))

        context.runPipedMessages() should contain only Availability.LocalDissemination
          .LocalBatchesStored(
            Seq(Traced(ABatchId) -> ABatch)
          )
      }
    }
}
