// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.OutputModuleTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  IgnoringUnitTestEnv,
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BlockNumber,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.DisseminationStatus.TimestampedSend
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.LocalDissemination.LocalBatchStoredSigned
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.{
  LocalDissemination,
  RemoteDissemination,
  RemoteOutputFetch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.{
  Availability,
  Consensus,
  P2PNetworkOut,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  failingCryptoProvider,
  fakeCellModule,
  fakeIgnoringModule,
}
import com.digitalasset.canton.tracing.Traced
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

class AvailabilityModuleDisseminationTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with AvailabilityModuleTestUtils {

  "The availability module" when {

    "it receives Dissemination.LocalBatchCreated (from local mempool)" should {

      "should store in the local store" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])

        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            availabilityStore = availabilityStore,
            disseminationProtocolState = disseminationProtocolState,
          )
        availability.receive(
          LocalDissemination.LocalBatchCreated(Seq(anOrderingRequest))
        )

        disseminationProtocolState.disseminationProgress should be(empty)
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
        verify(availabilityStore, times(1)).addBatch(ABatchId, ABatch)
      }

      "should create the batch using the known epoch number" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])

        val epochNumber = EpochNumber(50)

        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            availabilityStore = availabilityStore,
            disseminationProtocolState = disseminationProtocolState,
            initialEpochNumber = epochNumber,
          )
        availability.receive(
          LocalDissemination.LocalBatchCreated(Seq(anOrderingRequest))
        )

        val batch = OrderingRequestBatch.create(
          Seq(anOrderingRequest),
          epochNumber,
        )

        verify(availabilityStore, times(1)).addBatch(BatchId.from(batch, logger), batch)
      }
    }
  }

  "it receives Dissemination.LocalBatchStored (from local store), " +
    "there are no consensus requests and " +
    "there are no other nodes (so, F == 0)" should {

      "clear dissemination progress and " +
        "mark the batch ready for ordering" in {
          implicit val ctx
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext()
          val disseminationProtocolState = new DisseminationProtocolState()

          val cryptoProvider = newMockCrypto

          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              disseminationProtocolState = disseminationProtocolState,
              cryptoProvider = cryptoProvider,
            )
          availability.receive(
            LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch))
          )
          ctx.runPipedMessagesAndReceiveOnModule(availability) // Perform signing

          verify(cryptoProvider).signHash(
            AvailabilityAck.hashFor(
              ABatchId,
              anEpochNumber,
              Node0,
              metrics,
              testPsid,
              synchronizerProtocolVersion,
            ),
            operationId = "availability-sign-local-batchId",
          )

          disseminationProtocolState.disseminationInProgressView should be(empty)
          val reviewedProgress =
            BatchReadyForOrderingNode0Vote._2
              .update()
              .asComplete
              .getOrElse(fail("should be complete"))
          locally {
            import reviewedProgress.*
            disseminationProtocolState.disseminationCompleteView.map(_._2).toSeq should
              matchPattern {
                case Seq(
                      DisseminationStatus.Complete(
                        _,
                        `tracedProofOfAvailability`,
                        `epochNumber`,
                        _,
                        `stats`,
                        _,
                        _,
                        _,
                        _,
                        _,
                      )
                    ) =>
              }
          }
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
        }
    }

  "it receives Dissemination.LocalBatchStored (from local store), " +
    "there are no consensus requests and " +
    "F > 0" should {

      "just update dissemination progress" in {
        implicit val ctx
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext()
        val disseminationProtocolState = new DisseminationProtocolState()

        val cryptoProvider = newMockCrypto

        val availability =
          createAndStartAvailability[ProgrammableUnitTestEnv](
            otherNodes = Node1To3,
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        availability.receive(LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch)))
        ctx.runPipedMessagesAndReceiveOnModule(availability) // Perform signing

        verify(cryptoProvider).signHash(
          AvailabilityAck.hashFor(
            ABatchId,
            anEpochNumber,
            Node0,
            metrics,
            testPsid,
            synchronizerProtocolVersion,
          ),
          operationId = "availability-sign-local-batchId",
        )

        val t = Instant.now
        withFixedTimestamp(
          t,
          disseminationProtocolState.disseminationProgress,
        ) should contain only ABatchDisseminationProgressNode0To3WithNode0Vote._1 -> ABatchDisseminationProgressNode0To3WithNode0Vote._2
          .copy(sentToLast = Node1To3.map(TimestampedSend(_, t)))
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      }
    }

  "it receives Dissemination.LocalBatchStored (from local store), " +
    "there are consensus requests, " +
    "there are no other nodes (so, F == 0) " should {

      "just send proposal to local consensus" in {
        implicit val ctx
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext()
        val disseminationProtocolState = new DisseminationProtocolState()
        disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
        val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
        val cryptoProvider = newMockCrypto
        val me = Node0
        val availability =
          createAndStartAvailability[ProgrammableUnitTestEnv](
            consensus = fakeCellModule(consensusCell),
            myId = me,
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        availability.receive(LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch)))
        ctx.runPipedMessagesAndReceiveOnModule(availability) // Perform signing

        verify(cryptoProvider).signHash(
          AvailabilityAck
            .hashFor(ABatchId, anEpochNumber, me, metrics, testPsid, synchronizerProtocolVersion),
          operationId = "availability-sign-local-batchId",
        )

        disseminationProtocolState.disseminationProgress should not be empty
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None

        consensusCell.get() should contain(ABatchProposalNode0VoteNode0InTopology)
        availability.receive(Availability.Consensus.Ordered(Seq(ABatchId)))
        disseminationProtocolState.disseminationProgress should be(empty)
      }
    }

  "it receives Dissemination.LocalBatchStored (from local store), " +
    "there are consensus requests, " +
    "there are other nodes and " +
    "F == 0" should {

      "send proposal to local consensus and " +
        "broadcast Dissemination.RemoteBatch" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
          val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)
          val me = Node0
          val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              otherNodes = Node1And2,
              myId = me,
              cryptoProvider = cryptoProvider,
              consensus = fakeCellModule(consensusCell),
              p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
              disseminationProtocolState = disseminationProtocolState,
            )
          val membership = availability.getActiveMembership

          availability.receive(
            LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch))
          )

          verify(cryptoProvider).signHash(
            AvailabilityAck
              .hashFor(ABatchId, anEpochNumber, me, metrics, testPsid, synchronizerProtocolVersion),
            operationId = "availability-sign-local-batchId",
          )

          availability.receive(
            LocalDissemination.LocalBatchesStoredSigned(
              Seq(
                LocalBatchStoredSigned(
                  Traced(ABatchId),
                  ABatch,
                  membership,
                  Some(TestSignatures.noSignature),
                )
              )
            )
          )

          disseminationProtocolState.disseminationInProgressView should be(empty)
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None

          disseminationProtocolState.disseminationCompleteView should not be empty
          consensusCell.get() should contain(ABatchProposalNode0VoteNodes0To2InTopology)
          availability.receive(Availability.Consensus.Ordered(Seq(ABatchId)))
          disseminationProtocolState.disseminationProgress should be(empty)

          p2pNetworkOutCell.get() shouldBe None
          val remoteBatch = RemoteDissemination.RemoteBatch
            .create(ABatchId, ABatch, Node0)
          verify(cryptoProvider).signMessage(
            remoteBatch,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )

          context.runPipedMessagesAndReceiveOnModule(availability)

          p2pNetworkOutCell.get() should contain(
            P2PNetworkOut.Multicast(
              P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
                remoteBatch.fakeSign
              ),
              Set(Node1, Node2),
            )
          )
        }
    }

  "it receives Dissemination.LocalBatchStored (from local store), " +
    "there are consensus requests and " +
    "F > 0 (so, there must also be other nodes)" should {

      "update dissemination progress and " +
        "broadcast Dissemination.RemoteBatch" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
          val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)
          val me = Node0
          val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availability =
            createAndStartAvailability[ProgrammableUnitTestEnv](
              otherNodes = Node1To3,
              myId = me,
              cryptoProvider = cryptoProvider,
              p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
              disseminationProtocolState = disseminationProtocolState,
            )
          val membership = availability.getActiveMembership
          availability.receive(
            LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch))
          )

          verify(cryptoProvider).signHash(
            AvailabilityAck
              .hashFor(ABatchId, anEpochNumber, me, metrics, testPsid, synchronizerProtocolVersion),
            operationId = "availability-sign-local-batchId",
          )

          availability.receive(
            LocalDissemination.LocalBatchesStoredSigned(
              Seq(
                LocalBatchStoredSigned(
                  Traced(ABatchId),
                  ABatch,
                  membership,
                  Some(TestSignatures.noSignature),
                )
              )
            )
          )

          val updated = ABatchDisseminationProgressNode0To3WithNode0Vote._2
          val t = Instant.now
          withFixedTimestamp(t, disseminationProtocolState.disseminationProgress) should
            contain only ABatchDisseminationProgressNode0To3WithNode0Vote._1 -> updated
              .copy(sentToLast = Node1To3.map(TimestampedSend(_, t)))
          disseminationProtocolState.disseminationCompleteView should be(empty)
          disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
          p2pNetworkOutCell.get() shouldBe None
          val remoteBatch = RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, Node0)
          verify(cryptoProvider).signMessage(
            remoteBatch,
            AuthenticatedMessageType.BftSignedAvailabilityMessage,
          )

          context.runPipedMessagesAndReceiveOnModule(availability)

          p2pNetworkOutCell.get() should contain(
            P2PNetworkOut.Multicast(
              P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
                remoteBatch.fakeSign
              ),
              Node1To3,
            )
          )
        }
    }

  "it receives Dissemination.RemoteBatch (from node)" should {

    "store in the local store" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
        )
      availability.receive(
        RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, from = Node1)
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verify(availabilityStore, times(1)).addBatch(ABatchId, ABatch)
    }

    "not store if it is the wrong batchId" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
        )

      loggerFactory.assertLogs(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(WrongBatchId, ABatch, from = Node1)
        ),
        log => {
          log.level shouldBe Level.WARN
          log.message should include("doesn't match computed batch ID")
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if too many requests in a batch" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
          maxRequestsInBatch = 0,
        )

      loggerFactory.assertLogs(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, from = Node1)
        ),
        log => {
          log.level shouldBe Level.WARN
          log.message should include regex
            """Batch BatchId\([^)]+\) from 'node1' contains more requests \(1\) than allowed \(0\), skipping"""
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if batch contains requests with invalid tags" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
        )

      loggerFactory.assertLogs(
        availability.receive(
          RemoteDissemination.RemoteBatch
            .create(ABatchIdWithInvalidTags, ABatchWithInvalidTags, from = Node1)
        ),
        log => {
          log.level shouldBe Level.WARN
          val validTags = OrderingRequest.ValidTags.mkString(", ")
          log.message should include regex
            """Batch BatchId\([^)]+\) from 'node1' contains requests with invalid tags, """ +
            s"valid tags are: \\($validTags\\); skipping"
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if any single request is too large" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
          maxRequestPayloadBytes = 0,
        )

      loggerFactory.assertLogs(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(ANonEmptyBatchId, ANonEmptyBatch, from = Node1)
        ),
        log => {
          log.level shouldBe Level.WARN
          log.message should include regex (
            """Batch BatchId\([^)]+\) from 'node1' contains one or more batches that exceed the maximum allowed request size bytes \(0\), skipping"""
          )
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if batch is expired or too far in the future" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      val initialEpochNumber = EpochNumber(OrderingRequestBatch.BatchValidityDurationEpochs + 1L)
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
          initialEpochNumber = initialEpochNumber,
        )

      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, from = Node1)
        ),
        log => {
          log.level shouldBe Level.INFO
          log.message should include regex
            """Batch BatchId\([^)]+\) from 'node1' contains an expired batch at epoch number 0 which is 500 epochs or more older than last known epoch 501, skipping"""
        },
      )

      val tooFarInTheFutureBatch = OrderingRequestBatch.create(
        Seq(anOrderingRequest),
        EpochNumber(initialEpochNumber + OrderingRequestBatch.BatchValidityDurationEpochs * 2),
      )

      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        availability.receive(
          RemoteDissemination.RemoteBatch
            .create(
              BatchId.from(tooFarInTheFutureBatch, logger),
              tooFarInTheFutureBatch,
              from = Node1,
            )
        ),
        log => {
          log.level shouldBe Level.INFO
          log.message should include regex
            """Batch BatchId\([^)]+\) from 'node1' contains a batch whose epoch number 1501 is too far in the future compared to last known epoch 501, skipping"""
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if batch epoch number is below the bootstrap epoch number" in {
      val disseminationProtocolState = new DisseminationProtocolState()

      val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
      // Close to genesis, so a negative epoch number would pass the expiry check
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          availabilityStore = availabilityStore,
          disseminationProtocolState = disseminationProtocolState,
          initialEpochNumber = EpochNumber.First,
        )

      val negativeEpochBatch = OrderingRequestBatch.create(Seq(anOrderingRequest), EpochNumber(-2L))

      loggerFactory.assertLogs(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(
            BatchId.from(negativeEpochBatch, logger),
            negativeEpochBatch,
            from = Node1,
          )
        ),
        log => {
          log.level shouldBe Level.WARN
          log.message should include regex
            """Batch BatchId\([^)]+\) from 'node1' has epoch number -2 below the bootstrap epoch number -1, skipping"""
        },
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verifyZeroInteractions(availabilityStore)
    }

    "not store if there is no dissemination quota available for node" in {
      implicit val ctx: ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()

      val disseminationProtocolState = new DisseminationProtocolState()
      val disseminationQuotas = disseminationProtocolState.disseminationQuotas
      val disseminationQuotaSize = 1

      val secondBatch =
        OrderingRequestBatch.create(
          Seq(anOrderingRequest, anOrderingRequest),
          anEpochNumber,
        )
      val secondBatchId = BatchId.from(secondBatch, logger)

      val availability =
        createAndStartAvailability[ProgrammableUnitTestEnv](
          disseminationProtocolState = disseminationProtocolState,
          maxNonOrderedBatchesPerNode = disseminationQuotaSize.toShort,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          consensus = fakeIgnoringModule,
          output = fakeIgnoringModule,
        )

      def canAcceptBatch(batchId: BatchId) =
        disseminationQuotas.canAcceptForNode(Node1, batchId, disseminationQuotaSize)

      // initially we can take a batch
      canAcceptBatch(ABatchId) shouldBe true
      availability.receive(
        RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, from = Node1)
      )
      canAcceptBatch(secondBatchId) shouldBe true
      ctx.runPipedMessagesThenVerifyAndReceiveOnModule(availability) { message =>
        message shouldBe Availability.LocalDissemination.RemoteBatchStored(
          ABatchId,
          anEpochNumber,
          Node1,
          addedToStore = true,
        )
      }

      // then after processing and storing the remote batch, we count it towards the quota
      // so we can no longer take a batch. Note that we use a different batch id to check now,
      // because the initial batch id will be accepted since we always accept a batch that has been accepted before
      canAcceptBatch(secondBatchId) shouldBe false
      // receiving a new batch after the quota is full gives a warning and the batch is rejected
      loggerFactory.assertLogs(rule = SuppressionRule.LevelAndAbove(Level.INFO))(
        availability.receive(
          RemoteDissemination.RemoteBatch.create(secondBatchId, secondBatch, from = Node1)
        ),
        log => {
          log.level shouldBe Level.INFO
          log.message shouldBe (
            s"Batch $secondBatchId from 'node1' cannot be taken because we have reached the limit of 1 unordered and unexpired batches from this node that we can hold on to, skipping"
          )
        },
      )

      // request from output module to fetch block data for batch id does not yet free spot in quota
      val block = OutputModuleTest.anOrderedBlockForOutput(batchIds = Seq(ABatchId))
      availability.receive(
        Availability.LocalOutputFetch.FetchBlockData(block)
      )
      canAcceptBatch(secondBatchId) shouldBe false

      // once the batch data is retrieved (and ready to send to output module), the spot becomes available
      val request = new OrderedBlockBatchesRequest(block, traceContext)
      availability.receive(
        Availability.LocalOutputFetch.FetchedBlockDataFromStorage(
          request,
          AvailabilityStore.AllBatches(Seq(ABatchId -> ABatch)),
        )
      )
      canAcceptBatch(secondBatchId) shouldBe true

      // so now we can take another batch, which will then fill up the quota again
      availability.receive(
        Availability.LocalDissemination.RemoteBatchStored(
          secondBatchId,
          anEpochNumber,
          Node1,
          addedToStore = true,
        )
      )
      canAcceptBatch(AnotherBatchId) shouldBe false

      // we can also free up a spot when a batch in the quota expires
      val expiringEpochNumber =
        EpochNumber(anEpochNumber + OrderingRequestBatch.BatchValidityDurationEpochs)
      availability.receive(
        Availability.Consensus
          .CreateProposal(
            BlockNumber.First,
            expiringEpochNumber,
            MembershipNode0,
            failingCryptoProvider,
          )
      )
      canAcceptBatch(AnotherBatchId) shouldBe true
    }

    "not count a batchId against the dissemination quota if it is a duplicate store request" in {
      implicit val ctx: ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()

      val disseminationProtocolState = new DisseminationProtocolState()
      val disseminationQuotas = disseminationProtocolState.disseminationQuotas
      val disseminationQuotaSize = 1

      val outputFetchProtocolState = new MainOutputFetchProtocolState()
      outputFetchProtocolState.localOutputMissingBatches.addOne(
        ABatchId -> AMissingBatchStatusNode1And2Acks
      )

      val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
        disseminationProtocolState = disseminationProtocolState,
        outputFetchProtocolState = outputFetchProtocolState,
        maxNonOrderedBatchesPerNode = disseminationQuotaSize.toShort,
        cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
      )

      def canAcceptBatch(batchId: BatchId) =
        disseminationQuotas.canAcceptForNode(Node1, batchId, disseminationQuotaSize)

      // initially we can take a batch
      canAcceptBatch(ABatchId) shouldBe true

      // simulate availability fetching (and storing) data from a peer before receiving the
      // corresponding RemoteBatch from the original peer
      availability.receive(
        RemoteOutputFetch.RemoteBatchDataFetched.create(Node0, ABatchId, ABatch)
      )
      // The batch ID is validated off the actor thread first, and only then stored
      ctx.runPipedMessagesThenVerifyAndReceiveOnModule(availability) { message =>
        message shouldBe a[Availability.LocalOutputFetch.LocalFetchedBatchValidated]
      }
      ctx.runPipedMessagesThenVerifyAndReceiveOnModule(availability) { message =>
        message shouldBe Availability.LocalOutputFetch.FetchedBatchStored(ABatchId)
      }
      // since this batch is already ordered, availability does not count the (now)
      // stored batch against the dissemination quota
      canAcceptBatch(ABatchId) shouldBe true

      // now, simulate receiving the RemoteBatch from the original peer
      availability.receive(
        RemoteDissemination.RemoteBatch.create(ABatchId, ABatch, from = Node1)
      )
      ctx.runPipedMessagesThenVerifyAndReceiveOnModule(availability) { message =>
        message shouldBe Availability.LocalDissemination.RemoteBatchStored(
          ABatchId,
          anEpochNumber,
          Node1,
          addedToStore = false,
        )
      }
      // since the RemoteBatch was already stored (from the FetchedBatchStored), the
      // second attempt to store RemoteBatch does not end up affecting the DB, thus
      // the addedToStore = false. In this case, availability does not count the
      // batch against the dissemination quota (and can still receive other batches).
      canAcceptBatch(ABatchId) shouldBe true
    }

    "evict batches that are being tracked of after some epochs" in {
      implicit val ctx: ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext()
      val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])
      val disseminationProtocolState = new DisseminationProtocolState()

      val availability =
        createAndStartAvailability[ProgrammableUnitTestEnv](
          disseminationProtocolState = disseminationProtocolState,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          availabilityStore = availabilityStore,
          consensus = fakeIgnoringModule,
          initialEpochNumber = Bootstrap.BootstrapEpochNumber,
        )

      availability.receive(
        Availability.LocalDissemination.RemoteBatchStored(
          ABatchId,
          anEpochNumber,
          Node1,
          addedToStore = true,
        )
      )

      // just expiring an epoch is not enough to evict its batches
      val expiringEpochNumber =
        EpochNumber(anEpochNumber + OrderingRequestBatch.BatchValidityDurationEpochs)
      availability.receive(
        Availability.Consensus
          .CreateProposal(
            BlockNumber.First,
            expiringEpochNumber,
            MembershipNode0,
            failingCryptoProvider,
          )
      )
      verifyZeroInteractions(availabilityStore)

      // an extra window of batch validity has to go by for an epoch have its batches evicted
      val evictionEpochNumber =
        EpochNumber(anEpochNumber + 2 * OrderingRequestBatch.BatchValidityDurationEpochs)
      availability.receive(
        Availability.Consensus
          .CreateProposal(
            BlockNumber(1),
            evictionEpochNumber,
            MembershipNode0,
            failingCryptoProvider,
          )
      )

      // the batch got evicted
      verify(availabilityStore).gc(Map(anEpochNumber -> Set(ABatchId)))
    }
  }

  "it receives Dissemination.RemoteBatchStored (from local store)" should {

    "just acknowledge the originating node" in {
      val disseminationProtocolState = new DisseminationProtocolState()
      val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
      when(cryptoProvider.psid).thenReturn(testPsid)

      val myId = Node0
      val availability =
        createAndStartAvailability[IgnoringUnitTestEnv](
          myId = myId,
          disseminationProtocolState = disseminationProtocolState,
          cryptoProvider = cryptoProvider,
        )
      availability.receive(
        LocalDissemination.RemoteBatchStored(
          ABatchId,
          anEpochNumber,
          from = Node1,
          addedToStore = true,
        )
      )

      disseminationProtocolState.disseminationProgress should be(empty)
      disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      verify(cryptoProvider).signHash(
        AvailabilityAck
          .hashFor(ABatchId, anEpochNumber, myId, metrics, testPsid, synchronizerProtocolVersion),
        operationId = "availability-sign-remote-batchId",
      )
    }
  }

  "it receives Dissemination.RemoteBatchStoredSigned" should {

    "just acknowledge the originating node" in {
      val disseminationProtocolState = new DisseminationProtocolState()
      val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

      implicit val context
          : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext
      val availability =
        createAndStartAvailability[ProgrammableUnitTestEnv](
          p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
          disseminationProtocolState = disseminationProtocolState,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )
      val signature = TestSignatures.noSignature
      availability.receive(
        LocalDissemination.RemoteBatchStoredSigned(ABatchId, from = Node1, signature)
      )

      p2pNetworkOutCell.get() shouldBe None

      context.runPipedMessagesAndReceiveOnModule(availability)

      p2pNetworkOutCell.get() should contain(
        P2PNetworkOut.Multicast(
          P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
            RemoteDissemination.RemoteBatchAcknowledged
              .create(ABatchId, Node0, signature)
              .fakeSign
          ),
          Set(Node1),
        )
      )
    }
  }

  "it receives one Dissemination.RemoteBatchAcknowledged (from node) but " +
    "the batch is not being disseminated [anymore]" should {

      "do nothing" in {
        val disseminationProtocolState = new DisseminationProtocolState()

        val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
        when(cryptoProvider.psid).thenReturn(testPsid)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        val msg = remoteBatchAcknowledged(idx = 1)
        availability.receive(msg)

        disseminationProtocolState.disseminationProgress should be(empty)
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
        verifyZeroInteractions(cryptoProvider)
      }
    }

  "F == 0 (i.e., proof of availability is complete), " +
    "it receives one Dissemination.RemoteBatchAcknowledged from node, " +
    "the batch is being disseminated, " +
    "there are no consensus requests" should {

      "ignore the ACK" in {
        val disseminationProtocolState = new DisseminationProtocolState()

        disseminationProtocolState.disseminationProgress.addOne(
          ABatchDisseminationProgressNode0And1WithNode0Vote
        )
        val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
        when(cryptoProvider.psid).thenReturn(testPsid)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            otherNodes = Set(Node1),
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        val msg = remoteBatchAcknowledged(idx = 1)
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
          LocalDissemination.RemoteBatchAcknowledgeVerified(msg.batchId, msg.from, msg.signature)
        )

        disseminationProtocolState.disseminationInProgressView should be(empty)
        locally {
          import BatchReadyForOrderingNode0And1Votes._2.*
          disseminationProtocolState.disseminationCompleteView.map(_._2).toSeq should matchPattern {
            case Seq(
                  DisseminationStatus.Complete(
                    _,
                    `tracedProofOfAvailability`,
                    `epochNumber`,
                    _,
                    `stats`,
                    _,
                    _,
                    _,
                    _,
                    _,
                  )
                ) =>
          }
        }
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      }
    }

  "F > 0, " +
    "it receives `>= quorum-1` Dissemination.RemoteBatchAcknowledged from node " +
    "(i.e., proof of availability is complete), " +
    "the batch is being disseminated and " +
    "there are no consensus requests" should {

      "reset dissemination progress and " +
        "mark the batch ready for ordering" in {
          val disseminationProtocolState = new DisseminationProtocolState()

          disseminationProtocolState.disseminationProgress.addOne(
            ABatchDisseminationProgressNode0To3WithNode0Vote
          )
          val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
          when(cryptoProvider.psid).thenReturn(testPsid)
          val availability =
            createAndStartAvailability[IgnoringUnitTestEnv](
              otherNodes = Node1To3,
              cryptoProvider = cryptoProvider,
              disseminationProtocolState = disseminationProtocolState,
            )
          QuorumAcksForNode0To3.tail.foreach { quorumAck =>
            availability.receive(quorumAck)
            verify(cryptoProvider).verifySignature(
              AvailabilityAck.hashFor(
                quorumAck.batchId,
                anEpochNumber,
                quorumAck.from,
                metrics,
                testPsid,
                synchronizerProtocolVersion,
              ),
              quorumAck.from,
              quorumAck.signature,
              operationId = "availability-signature-verify-ack",
            )
          }

          QuorumAcksForNode0To3.tail.foreach { quorumAck =>
            availability.receive(
              LocalDissemination.RemoteBatchAcknowledgeVerified(
                quorumAck.batchId,
                quorumAck.from,
                quorumAck.signature,
              )
            )
          }

          disseminationProtocolState.disseminationInProgressView should be(empty)
          locally {
            import BatchReadyForOrdering4NodesQuorumVotes._2.*
            disseminationProtocolState.disseminationCompleteView
              .map(_._2)
              .toSeq should matchPattern {
              case Seq(
                    DisseminationStatus.Complete(
                      _,
                      `tracedProofOfAvailability`,
                      `epochNumber`,
                      _,
                      `stats`,
                      _,
                      _,
                      _,
                      _,
                      _,
                    )
                  ) =>
            }
          }
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
        }
    }

  "F > 0, " +
    "it receives `< quorum-1` Dissemination.RemoteBatchAcknowledged from nodes " +
    "(i.e., proof of availability is incomplete), " +
    "the batch is being disseminated, " +
    "there are no consensus requests" should {

      "just update dissemination progress" in {
        val disseminationProtocolState = new DisseminationProtocolState()

        disseminationProtocolState.disseminationProgress.addOne(
          ABatchDisseminationProgressNode0To6WithNode0Vote._1 -> ABatchDisseminationProgressNode0To6WithNode0Vote._2
        )
        val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
        when(cryptoProvider.psid).thenReturn(testPsid)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            otherNodes = Node1To6,
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        val node1Ack = remoteBatchAcknowledged(idx = 1)
        availability.receive(node1Ack)

        verify(cryptoProvider).verifySignature(
          AvailabilityAck.hashFor(
            node1Ack.batchId,
            anEpochNumber,
            node1Ack.from,
            metrics,
            testPsid,
            synchronizerProtocolVersion,
          ),
          node1Ack.from,
          node1Ack.signature,
          operationId = "availability-signature-verify-ack",
        )

        availability.receive(
          LocalDissemination.RemoteBatchAcknowledgeVerified(
            node1Ack.batchId,
            node1Ack.from,
            node1Ack.signature,
          )
        )

        val newAcks =
          ABatchDisseminationProgressNode0To6WithNode0Vote._2.acks + AvailabilityAck(
            node1Ack.from,
            node1Ack.signature,
          )
        disseminationProtocolState.disseminationProgress should
          contain only ABatchDisseminationProgressNode0To6WithNode0Vote._1 -> ABatchDisseminationProgressNode0To6WithNode0Vote._2
            .copy(
              acks = newAcks,
              previousAcks =
                Some(newAcks), // Receiving acks cause a review in the most recent topology
            )
        disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None
      }
    }

  "F == 0 (i.e., proof of availability is complete), " +
    "it receives Dissemination.RemoteBatchAcknowledged from node, " +
    "the batch is being disseminated and " +
    "there are consensus requests" should {

      "reset dissemination progress and " +
        "send proposal to local consensus" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          disseminationProtocolState.disseminationProgress.addOne(
            ABatchDisseminationProgressNode0And1WithNode0Vote
          )
          disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
          val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
          when(cryptoProvider.psid).thenReturn(testPsid)
          val availability =
            createAndStartAvailability[IgnoringUnitTestEnv](
              otherNodes = Set(Node1),
              cryptoProvider = cryptoProvider,
              consensus = fakeCellModule(consensusCell),
              disseminationProtocolState = disseminationProtocolState,
            )
          val msg = remoteBatchAcknowledged(idx = 1)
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
            LocalDissemination.RemoteBatchAcknowledgeVerified(msg.batchId, msg.from, msg.signature)
          )

          consensusCell.get() should contain(ABatchProposalNode0And1Votes)
          disseminationProtocolState.disseminationProgress should not be empty
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None

          availability.receive(Availability.Consensus.Ordered(Seq(ABatchId)))
          disseminationProtocolState.disseminationProgress should be(empty)
        }
    }

  "F > 0, " +
    "it receives `>= quorum-1` Dissemination.RemoteBatchAcknowledged from nodes " +
    "(i.e., proof of availability is complete), " +
    "the batch is being disseminated, " +
    "there are consensus requests" should {

      "reset dissemination progress and " +
        "send proposal to local consensus" in {
          val disseminationProtocolState = new DisseminationProtocolState()
          disseminationProtocolState.disseminationProgress.addOne(
            ABatchDisseminationProgressNode0To3WithNode0Vote
          )
          disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
          val consensusCell = new AtomicReference[Option[Consensus.ProtocolMessage]](None)
          val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
          when(cryptoProvider.psid).thenReturn(testPsid)
          val availability =
            createAndStartAvailability[IgnoringUnitTestEnv](
              otherNodes = Node1To3,
              cryptoProvider = cryptoProvider,
              consensus = fakeCellModule(consensusCell),
              disseminationProtocolState = disseminationProtocolState,
            )
          QuorumAcksForNode0To3.tail.foreach { quorumAck =>
            availability.receive(quorumAck)

            verify(cryptoProvider).verifySignature(
              AvailabilityAck.hashFor(
                quorumAck.batchId,
                anEpochNumber,
                quorumAck.from,
                metrics,
                testPsid,
                synchronizerProtocolVersion,
              ),
              quorumAck.from,
              quorumAck.signature,
              operationId = "availability-signature-verify-ack",
            )

            availability.receive(
              LocalDissemination.RemoteBatchAcknowledgeVerified(
                quorumAck.batchId,
                quorumAck.from,
                quorumAck.signature,
              )
            )
          }

          consensusCell.get() should contain(ABatchProposal4NodesQuorumVotes)
          disseminationProtocolState.disseminationProgress should not be empty
          disseminationProtocolState.nextToBeProvidedToConsensus.maxBatchesPerProposal shouldBe None

          availability.receive(Availability.Consensus.Ordered(Seq(ABatchId)))
          disseminationProtocolState.disseminationProgress should be(empty)
        }
    }

  "F > 0, " +
    "it receives `< quorum-1` Dissemination.RemoteBatchAcknowledged from nodes " +
    "(i.e., proof of availability is incomplete), " +
    "the batch is being disseminated, " +
    "there are consensus requests" should {

      "just update dissemination progress" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        disseminationProtocolState.disseminationProgress.addOne(
          ABatchDisseminationProgressNode0To6WithNode0Vote._1 -> ABatchDisseminationProgressNode0To6WithNode0Vote._2
        )
        disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
        val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
        when(cryptoProvider.psid).thenReturn(testPsid)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            otherNodes = Node1To6,
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )
        val node1Ack = remoteBatchAcknowledged(idx = 1)
        availability.receive(node1Ack)

        verify(cryptoProvider).verifySignature(
          AvailabilityAck.hashFor(
            node1Ack.batchId,
            anEpochNumber,
            node1Ack.from,
            metrics,
            testPsid,
            synchronizerProtocolVersion,
          ),
          node1Ack.from,
          node1Ack.signature,
          operationId = "availability-signature-verify-ack",
        )

        availability.receive(
          LocalDissemination.RemoteBatchAcknowledgeVerified(
            node1Ack.batchId,
            node1Ack.from,
            node1Ack.signature,
          )
        )

        val newAcks = ABatchDisseminationProgressNode0To6WithNode0Vote._2.acks + AvailabilityAck(
          node1Ack.from,
          node1Ack.signature,
        )
        disseminationProtocolState.disseminationProgress should
          contain only ABatchDisseminationProgressNode0To6WithNode0Vote._1 -> ABatchDisseminationProgressNode0To6WithNode0Vote._2
            .copy(
              acks = newAcks,
              previousAcks =
                Some(newAcks), // Receiving acks cause a review in the most recent topology
            )
        disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
      }
    }

  "F > 0, " +
    "it receives `< quorum-1` Dissemination.RemoteBatchAcknowledged (w/ duplicates) from nodes " +
    "(i.e., proof of availability is incomplete), " +
    "the batch is being disseminated, " +
    "there are consensus requests" should {

      "update dissemination progress and ignore duplicates" in {
        val disseminationProtocolState = new DisseminationProtocolState()
        val disseminationProgress =
          ABatchDisseminationProgressNode0To6WithNode0Vote._1 -> ABatchDisseminationProgressNode0To6WithNode0Vote._2
        disseminationProtocolState.disseminationProgress.addOne(
          disseminationProgress
        )
        disseminationProtocolState.nextToBeProvidedToConsensus = ANextToBeProvidedToConsensus
        val cryptoProvider = mock[CryptoProvider[IgnoringUnitTestEnv]]
        when(cryptoProvider.psid).thenReturn(testPsid)
        val availability =
          createAndStartAvailability[IgnoringUnitTestEnv](
            otherNodes = Node1To6,
            cryptoProvider = cryptoProvider,
            disseminationProtocolState = disseminationProtocolState,
          )

        disseminationProtocolState.disseminationProgress should contain only disseminationProgress

        // First time receiving node1Ack: verified by the cryptoProvider and
        // added to the in-memory AvailabilityAck set
        val node1Ack = remoteBatchAcknowledged(idx = 1)
        availability.receive(node1Ack)

        verify(cryptoProvider, times(1)).verifySignature(
          AvailabilityAck.hashFor(
            node1Ack.batchId,
            anEpochNumber,
            node1Ack.from,
            metrics,
            testPsid,
            synchronizerProtocolVersion,
          ),
          node1Ack.from,
          node1Ack.signature,
          operationId = "availability-signature-verify-ack",
        )

        availability.receive(
          LocalDissemination.RemoteBatchAcknowledgeVerified(
            node1Ack.batchId,
            node1Ack.from,
            node1Ack.signature,
          )
        )

        val acks =
          disseminationProgress._2.acks + AvailabilityAck(
            node1Ack.from,
            node1Ack.signature,
          )
        val expectedDisseminationProgress =
          disseminationProgress._1 ->
            disseminationProgress._2
              // Verifying an inbound ack advances progress, which re-syncs `sentTo` with the acks received
              .copy(
                acks = acks,
                previousAcks = Some(acks),
              )
        disseminationProtocolState.disseminationProgress should contain only expectedDisseminationProgress
        disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus

        // Second time receiving node1Ack: deduplicated before cryptoProvider.verify
        availability.receive(node1Ack)

        if (synchronizerProtocolVersion > com.digitalasset.canton.version.ProtocolVersion.v37)
          verify(cryptoProvider).psid
        verifyNoMoreInteractions(cryptoProvider)
        disseminationProtocolState.disseminationProgress should contain only expectedDisseminationProgress
        disseminationProtocolState.nextToBeProvidedToConsensus shouldBe ANextToBeProvidedToConsensus
      }
    }
}
