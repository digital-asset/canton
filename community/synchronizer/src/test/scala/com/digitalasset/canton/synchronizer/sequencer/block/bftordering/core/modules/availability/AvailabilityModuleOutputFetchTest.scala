// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability

import com.digitalasset.canton.ProtocolVersionChecksAnyWordSpec
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultOutputFetchHowManyRecipients
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.AvailabilityModule.FetchBatchesSingleWorkflowId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore.BatchIdAndEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PNetworkInModule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  FakePipeToSelfCellUnitTestContext,
  FakePipeToSelfCellUnitTestEnv,
  IgnoringUnitTestEnv,
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  OrderedBlock,
  OrderedBlockForOutput,
  OrderingMode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  CompleteBlockData,
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.LocalDissemination.LocalBatchStoredSigned
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.{
  LocalOutputFetch,
  RemoteOutputFetch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  fakeCellModule,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.DurationInt

class AvailabilityModuleOutputFetchTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with AvailabilityModuleTestUtils
    with ProtocolVersionChecksAnyWordSpec {

  "The availability module" when {

    "fetching a legacy committed batch from a remote node" should {
      "parse the network response, verify its ID, persist it and deliver it to output" onlyRunWithOrLessThan ProtocolVersion.v38 in {
        val pv = testedProtocolVersion
        val batch = OrderingRequestBatch.create(
          Seq(
            Traced(OrderingRequest(BlockFormat.SendTag, "legacy\u0000id", ByteString.EMPTY))(
              TraceContext.empty
            )
          ),
          anEpochNumber,
        )(pv)
        val batchId = BatchId.from(batch, logger)(pv, TraceContext.empty)
        val proof = ProofOfAvailability(batchId, Seq(Node1Ack), anEpochNumber)
        val block = OrderedBlockForOutput(
          OrderedBlock(ABlockMetadata, Seq(proof), CanonicalCommitSet(Set.empty)),
          ViewNumber.First,
          isLastInEpoch = false,
          orderingMode = OrderingMode.Consensus,
          originalLeader = Node1,
        )
        val storage = TrieMap.empty[BatchId, OrderingRequestBatch]
        val store = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv](storage))
        val output = new AtomicReference[Option[Output.Message[ProgrammableUnitTestEnv]]](None)
        val received =
          new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
        val state = new MainOutputFetchProtocolState()
        val context =
          new ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]]
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          otherNodes = Set(Node1),
          outputFetchProtocolState = state,
          availabilityStore = store,
          output = fakeCellModule(output),
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )(pv, context)
        availability.receive(LocalOutputFetch.FetchBlockData(block))(context, traceContext)
        context.runPipedMessagesUntilNoMorePiped(availability)
        state.localOutputMissingBatches.keySet should contain(batchId)

        val response = RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, batchId, batch)(pv)
        val wire = response.fakeSign.toProtoV30
        val message = v30.BftOrderingMessage(
          traceContext = "",
          body = Some(
            v30.BftOrderingMessageBody(
              v30.BftOrderingMessageBody.Message.AvailabilityMessage(wire)
            )
          ),
          sentBy = Node1,
          sentAt = None,
        )
        val decoded = v30.BftOrderingMessage.parseFrom(message.toByteArray)
        val network = new P2PNetworkInModule[ProgrammableUnitTestEnv](
          metrics,
          ProtocolVersionValidation.PV(pv),
          BftOrdererLimitsView.default,
          availability = fakeCellModule(received),
          mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]],
          loggerFactory,
          timeouts,
        )
        val networkContext = new ProgrammableUnitTestContext[v30.BftOrderingMessage]
        network.receive(decoded)(networkContext, traceContext)
        availability.receive(received.get().value)(context, traceContext)
        context.runPipedMessagesUntilNoMorePiped(availability)

        verify(store).addBatch(eqTo(batchId), any[OrderingRequestBatch])(any[TraceContext])
        storage.get(batchId).value.requests.loneElement.value.messageId shouldBe "legacy\u0000id"
        state.localOutputMissingBatches shouldBe empty
        output.get() shouldBe Some(
          Output.BlockDataFetched(CompleteBlockData(block, Seq(batchId -> batch)))
        )

        val rejected =
          new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
        val upgradedNetwork = new P2PNetworkInModule[ProgrammableUnitTestEnv](
          metrics,
          ProtocolVersionValidation.PV(ProtocolVersion.almostDev),
          BftOrdererLimitsView.default,
          fakeCellModule(rejected),
          mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]],
          loggerFactory,
          timeouts,
        )
        assertWarns(
          upgradedNetwork.receive(decoded)(networkContext, traceContext),
          entry => entry.message should include("OrderingRequest.messageId"),
        )
        rejected.get() shouldBe None
      }
    }

    "it receives OutputFetch.FetchBatchDataFromNodes (from local store) and " +
      "it is already fetching it" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          outputFetchProtocolState.localOutputMissingBatches.addOne(
            ABatchId -> AMissingBatchStatusNode1And2Acks
          )
          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(
            LocalOutputFetch.FetchBatchDataFromNodes(
              ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
              OrderingMode.Consensus,
            )
          )

          outputFetchProtocolState.localOutputMissingBatches should contain only ABatchId -> AMissingBatchStatusNode1And2Acks
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.FetchBatchDataFromNodes (from local store) and " +
      "it is not already fetching it" should {

        "update the fetch progress, " +
          "set a fetch timeout and " +
          "send OutputFetch.FetchRemoteBatchData to the currently attempted node" in {
            val outputFetchProtocolState = new MainOutputFetchProtocolState()
            val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              outputFetchProtocolState = outputFetchProtocolState,
              cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
              p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
              jitterConstructor = (_, _) => jitterStream,
            )
            availability.receive(
              LocalOutputFetch.FetchBatchDataFromNodes(
                ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
                OrderingMode.Consensus,
              )
            )

            outputFetchProtocolState.localOutputMissingBatches should contain only ABatchId -> AMissingBatchStatusNode1And2Acks
            outputFetchProtocolState.incomingBatchRequests should be(empty)
            p2pNetworkOutCell.get() shouldBe None
            context.runPipedMessagesAndReceiveOnModule(availability)

            p2pNetworkOutCell.get() should matchPattern {
              case Some(
                    P2PNetworkOut.SendToRandomAuthenticated(
                      P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(signedMessage),
                      Seq(`Node1`, `Node2`), // firstChoiceRecipientsPool
                      None, // secondChoiceRecipientsPool
                      Some(`FetchBatchesSingleWorkflowId`),
                      Seq(), // nodeThatFailed
                      Some(_), // onRecipientDecision
                      howManyRecipients,
                    )
                  )
                  if howManyRecipients == DefaultOutputFetchHowManyRecipients &&
                    signedMessage == RemoteOutputFetch.FetchRemoteBatchData
                      .create(ABatchId, anEpochNumber, Node0)
                      .fakeSign =>
            }

            p2pNetworkOutCell
              .get()
              .getOrElse(fail("failed to get P2PNetworkOut message"))
              .asInstanceOf[P2PNetworkOut.SendToRandomAuthenticated]
              .onRecipientsDecision
              .foreach(_(Seq(Node1, Node2)))

            context.delayedMessages should matchPattern {
              case Seq(
                    LocalOutputFetch.FetchRemoteBatchDataTimeout(
                      Seq(`Node1`, `Node2`),
                      `ABatchId`,
                      `anEpochNumber`,
                      _,
                    )
                  ) =>
            }
          }
      }

    "it receives OutputFetch.FetchRemoteBatchData (from node) and " +
      "there is an incoming request for the batch already" should {

        "just record the new requesting node" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          outputFetchProtocolState.incomingBatchRequests.addOne(ABatchId -> Set(Node1))
          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node2)
          )

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should contain only ABatchId -> Set(
            Node1,
            Node2,
          )
        }
      }

    "it receives OutputFetch.FetchRemoteBatchData (from node) and " +
      "there is no incoming request for the batch" should {

        "record the first requesting node and " +
          "fetch batch from local store" in {
            val outputFetchProtocolState = new MainOutputFetchProtocolState()

            val availabilityStore = spy(new FakeAvailabilityStore[IgnoringUnitTestEnv])
            val availability = createAndStartAvailability[IgnoringUnitTestEnv](
              outputFetchProtocolState = outputFetchProtocolState,
              availabilityStore = availabilityStore,
            )
            availability.receive(
              RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
            )

            outputFetchProtocolState.localOutputMissingBatches should be(empty)
            outputFetchProtocolState.incomingBatchRequests should contain only ABatchId -> Set(
              Node1
            )
            verify(availabilityStore).fetchBatches(
              Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
            )
          }

        "suppress recently served duplicate requests for the same requester and batch" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availabilityStore = spy(
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap(ABatchId -> ABatch)
            )
          )
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch = 1.day,
          )

          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          verify(availabilityStore, times(1)).fetchBatches(
            Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
          )
        }

        "still serve different batches from the same requester" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availabilityStore = spy(
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap(ABatchId -> ABatch, AnotherBatchId -> ABatch)
            )
          )
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch = 1.day,
          )
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(AnotherBatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          verify(availabilityStore).fetchBatches(
            Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
          )
          verify(availabilityStore).fetchBatches(
            Seq(BatchIdAndEpochNumber(AnotherBatchId, anEpochNumber))
          )
        }

        "resume serving after suppression window expires" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availabilityStore = spy(
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](TrieMap(ABatchId -> ABatch))
          )
          var simulatedTimeForRateLimiting = 0L
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            otherNodes = Set(Node1),
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch = 1.second,
            rateLimiterNanoTime = () => simulatedTimeForRateLimiting,
          )

          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          simulatedTimeForRateLimiting += 999.millis.toNanos
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )

          simulatedTimeForRateLimiting += 1.millis.toNanos
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )

          verify(availabilityStore, times(2)).fetchBatches(
            Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
          )
        }

        "clean up stale served entries at the 256-request boundary while keeping fresh ones" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          var simulatedTimeForRateLimiting = 0L
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availabilityStore = spy(
            new FakeAvailabilityStore[ProgrammableUnitTestEnv](
              TrieMap(
                ABatchId -> ABatch,
                AnotherBatchId -> ABatch,
              )
            )
          )
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            otherNodes = Set(Node1),
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch = 1.second,
            rateLimiterNanoTime = () => simulatedTimeForRateLimiting,
          )

          // stale entry candidate
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)
          val timeOfStaleEntry = simulatedTimeForRateLimiting
          availability.getOutputFetchRecentlyServedRequests should contain(
            (Node1, ABatchId) -> timeOfStaleEntry
          )

          simulatedTimeForRateLimiting += 2.seconds.toNanos

          // fresh entry candidate
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(AnotherBatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          // Two requests above already incremented the cleanup counter,
          // so 254 more requests trigger cleanup at request #256.
          (0 until 254).foreach { i =>
            availability.receive(
              RemoteOutputFetch.FetchRemoteBatchData.create(
                BatchId.createForTesting(s"dummy-$i"),
                anEpochNumber,
                Node1,
              )
            )
            context.runPipedMessagesAndReceiveOnModule(availability)
          }

          availability.getOutputFetchRecentlyServedRequests should not contain key(
            (Node1, ABatchId)
          )
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)
          availability.getOutputFetchRecentlyServedRequests should contain(
            (Node1, ABatchId) -> simulatedTimeForRateLimiting
          )
          availability.receive(
            RemoteOutputFetch.FetchRemoteBatchData.create(AnotherBatchId, anEpochNumber, Node1)
          )
          context.runPipedMessagesAndReceiveOnModule(availability)

          verify(availabilityStore, times(2)).fetchBatches(
            Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
          )
          verify(availabilityStore, times(1)).fetchBatches(
            Seq(BatchIdAndEpochNumber(AnotherBatchId, anEpochNumber))
          )
        }
      }

    "it receives OutputFetch.AttemptedBatchDataLoad (from local store) and " +
      "the batch was not found" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, None))

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.AttemptedBatchDataLoad and " +
      "the batch was found and " +
      "there is no incoming request for the batch" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(
            LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, Some(ABatch))
          )

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.AttemptedBatchDataLoad and " +
      "the batch is found and " +
      "there is an incoming request for the batch" should {

        "send OutputFetch.RemoteBatchDataFetched to all requesting node and " +
          "remove the batch from incoming requests" in {
            val outputFetchProtocolState = new MainOutputFetchProtocolState()
            val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            outputFetchProtocolState.incomingBatchRequests.addOne(ABatchId -> Set(Node1))
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              outputFetchProtocolState = outputFetchProtocolState,
              p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
              cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            )
            availability.receive(
              LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, Some(ABatch))
            )

            outputFetchProtocolState.localOutputMissingBatches should be(empty)
            outputFetchProtocolState.incomingBatchRequests should be(empty)

            p2pNetworkOutCell.get() shouldBe None

            context.runPipedMessagesAndReceiveOnModule(availability)
            p2pNetworkOutCell.get() should contain(
              P2PNetworkOut.Multicast(
                P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
                  RemoteOutputFetch.RemoteBatchDataFetched
                    .create(Node0, ABatchId, ABatch)
                    .fakeSign
                ),
                Set(Node1),
              )
            )
          }
      }

    "it receives OutputFetch.AttemptedBatchDataLoad and " +
      "the batch is NOT found and " +
      "there is an incoming request for the batch" should {

        "just remove the batch from incoming requests" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          outputFetchProtocolState.incomingBatchRequests.addOne(ABatchId -> Set(Node1))
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )
          availability.receive(
            LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, None)
          )

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)

          p2pNetworkOutCell.get() shouldBe None

          context.runPipedMessagesAndReceiveOnModule(availability)
          p2pNetworkOutCell.get() shouldBe None
        }
      }

    "it receives OutputFetch.RemoteBatchDataFetched and " +
      "the batch is not missing" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(
            RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, ABatchId, ABatch)
          )

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.RemoteBatchDataFetched and " +
      "the batch is missing" should {

        "just store the batch in the local store" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])

          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          outputFetchProtocolState.localOutputMissingBatches.addOne(
            ABatchId -> AMissingBatchStatusNode1And2Acks
          )
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )
          availability.receive(
            RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, ABatchId, ABatch)
          )
          // The batch ID is validated off the actor thread first; delivering the validation result
          //  triggers the store. The batch stays pending until the subsequent FetchedBatchStored.
          context.runPipedMessagesAndReceiveOnModule(availability)

          outputFetchProtocolState.localOutputMissingBatches should
            contain only ABatchId -> AMissingBatchStatusNode1And2Acks
          outputFetchProtocolState.incomingBatchRequests should be(empty)
          verify(availabilityStore).addBatch(ABatchId, ABatch)
        }
      }

    "it receives OutputFetch.RemoteBatchDataFetched and " +
      "the batch is missing" should {

        "track the batch as being validated until validation completes" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])

          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          outputFetchProtocolState.localOutputMissingBatches.addOne(
            ABatchId -> AMissingBatchStatusNode1And2Acks
          )
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            availabilityStore = availabilityStore,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
          )
          availability.receive(
            RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, ABatchId, ABatch)
          )
          // While the (potentially expensive) hashing runs off the actor thread, the batch is
          //  tracked as being validated so that a fetch timeout doesn't start a duplicate download.
          outputFetchProtocolState.pendingRemoteBatchIdsToValidate should contain(ABatchId)

          // Delivering the validation result clears the validation phase and moves the batch to
          //  the pending-store phase.
          context.runPipedMessagesAndReceiveOnModule(availability)
          outputFetchProtocolState.pendingRemoteBatchIdsToValidate should not contain ABatchId
          outputFetchProtocolState.pendingRemoteBatchIdsToStore should contain(ABatchId)
          verify(availabilityStore).addBatch(ABatchId, ABatch)
        }
      }

    "it receives OutputFetch.RemoteBatchDataFetched and " +
      "the batch is missing but already being validated or stored" should {

        "ignore it without re-validating or re-storing it" in {
          forAll(
            Table[String, MainOutputFetchProtocolState => Unit](
              ("in-flight phase", "mark the batch as in-flight"),
              ("being validated", _.pendingRemoteBatchIdsToValidate.add(ABatchId).discard),
              ("being stored", _.pendingRemoteBatchIdsToStore.add(ABatchId).discard),
            )
          ) { (_, markInFlight) =>
            val outputFetchProtocolState = new MainOutputFetchProtocolState()
            val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])

            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            outputFetchProtocolState.localOutputMissingBatches.addOne(
              ABatchId -> AMissingBatchStatusNode1And2Acks
            )
            markInFlight(outputFetchProtocolState)
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              outputFetchProtocolState = outputFetchProtocolState,
              availabilityStore = availabilityStore,
              cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            )
            assertLogs(
              availability.receive(
                RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, ABatchId, ABatch)
              ),
              log => {
                log.level shouldBe Level.DEBUG
                log.message should include("it is already being validated or stored, ignoring")
              },
            )
            // Nothing is validated off the actor thread and the store is never touched.
            context.runPipedMessages() shouldBe empty
            verifyZeroInteractions(availabilityStore)
          }
        }
      }

    "it receives OutputFetch.FetchedBatchStored and " +
      "the batch is not missing" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(LocalOutputFetch.FetchedBatchStored(ABatchId))

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.FetchedBatchStored but the batchId doesn't match" should {

      "not store the batch" in {
        val outputFetchProtocolState = new MainOutputFetchProtocolState()
        val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])

        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val otherBatchId = WrongBatchId
        outputFetchProtocolState.localOutputMissingBatches.addOne(
          otherBatchId -> AMissingBatchStatusNode1And2Acks
        )
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          outputFetchProtocolState = outputFetchProtocolState,
          availabilityStore = availabilityStore,
          cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
        )
        availability.receive(
          RemoteOutputFetch.RemoteBatchDataFetched.create(Node1, otherBatchId, ABatch)
        )
        // While the (potentially expensive) hashing runs off the actor thread, the batch is
        //  tracked as being validated.
        outputFetchProtocolState.pendingRemoteBatchIdsToValidate should contain(otherBatchId)
        assertWarns(
          // The batch ID validation happens off the actor thread, so the warning is emitted when
          //  the validation result is processed
          context.runPipedMessagesUntilNoMorePiped(availability),
          log => log.message should include("doesn't match computed batch ID"),
        )

        // The invalid result clears the in-flight validation phase (without moving the batch to the
        //  pending-store phase), so a pending fetch timeout can resume retrying.
        outputFetchProtocolState.pendingRemoteBatchIdsToValidate should be(empty)
        outputFetchProtocolState.pendingRemoteBatchIdsToStore should be(empty)
        outputFetchProtocolState.localOutputMissingBatches should contain only otherBatchId -> AMissingBatchStatusNode1And2Acks
        outputFetchProtocolState.incomingBatchRequests should be(empty)
        verifyZeroInteractions(availabilityStore)
      }
    }

    "it receives OutputFetch.FetchedBatchStored and " +
      "the batch is missing" should {

        "just remove it from missing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          outputFetchProtocolState.localOutputMissingBatches.addOne(
            ABatchId -> AMissingBatchStatusNode1And2Acks
          )
          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(LocalOutputFetch.FetchedBatchStored(ABatchId))

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.FetchRemoteBatchDataTimeout and " +
      "the batch is not missing" should {

        "do nothing" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()

          val availability = createAndStartAvailability[IgnoringUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState
          )
          availability.receive(
            LocalOutputFetch.FetchRemoteBatchDataTimeout(
              Seq(Node1),
              ABatchId,
              anEpochNumber,
              1.second,
            )
          )

          outputFetchProtocolState.localOutputMissingBatches should be(empty)
          outputFetchProtocolState.incomingBatchRequests should be(empty)
        }
      }

    "it receives OutputFetch.FetchRemoteBatchDataTimeout, " +
      "the batch is missing" should {

        "update the fetch progress with the remaining nodes, " +
          "update the missing batches, " +
          "set a fetch timeout and " +
          "send OutputFetch.FetchRemoteBatchData" in {
            val outputFetchProtocolState = new MainOutputFetchProtocolState()
            val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

            outputFetchProtocolState.localOutputMissingBatches.addOne(
              ABatchId -> AMissingBatchStatusNode1Ack
            )
            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              otherNodes = Set(Node1, Node3),
              outputFetchProtocolState = outputFetchProtocolState,
              cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
              p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
            )
            availability.receive(
              LocalOutputFetch.FetchRemoteBatchDataTimeout(
                Seq(Node1),
                ABatchId,
                anEpochNumber,
                1.second,
              )
            )

            outputFetchProtocolState.localOutputMissingBatches should
              contain only ABatchId -> AMissingBatchStatusNode1Ack.copy(numberOfAttempts = 2)
            outputFetchProtocolState.incomingBatchRequests should be(empty)
            p2pNetworkOutCell.get() shouldBe None
            context.runPipedMessagesAndReceiveOnModule(availability)

            p2pNetworkOutCell.get() should matchPattern {
              case Some(
                    P2PNetworkOut.SendToRandomAuthenticated(
                      signedMessage,
                      Seq(`Node1`), // firstChoiceRecipientsPool
                      Some(Seq(`Node3`)), // secondChoiceRecipientsPool
                      Some(`FetchBatchesSingleWorkflowId`),
                      Seq(`Node1`), // nodeThatFailed
                      Some(_), // onRecipientDecision
                      howManyRecipients,
                    )
                  )
                  if howManyRecipients == DefaultOutputFetchHowManyRecipients &&
                    signedMessage == P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
                      RemoteOutputFetch.FetchRemoteBatchData
                        .create(ABatchId, anEpochNumber, Node0)
                        .fakeSign
                    ) =>
            }

            p2pNetworkOutCell
              .get()
              .getOrElse(fail("failed to get P2PNetworkOut message"))
              .asInstanceOf[P2PNetworkOut.SendToRandomAuthenticated]
              .onRecipientsDecision
              .foreach(_(Seq(Node3)))

            context.delayedMessages should matchPattern {
              case Seq(
                    LocalOutputFetch.FetchRemoteBatchDataTimeout(
                      Seq(`Node3`),
                      `ABatchId`,
                      `anEpochNumber`,
                      _,
                    )
                  ) =>
            }
          }
      }

    "it receives OutputFetch.FetchRemoteBatchDataTimeout, " +
      "the batch is missing but is being validated" should {

        "not retry the fetch but reschedule the timeout" in {
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          val p2pNetworkOutCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)

          outputFetchProtocolState.localOutputMissingBatches.addOne(
            ABatchId -> AMissingBatchStatusNode1And2Acks
          )
          // A response is already being (re)hashed and validated off the actor thread.
          outputFetchProtocolState.pendingRemoteBatchIdsToValidate.add(ABatchId)
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
            outputFetchProtocolState = outputFetchProtocolState,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            p2pNetworkOut = fakeCellModule(p2pNetworkOutCell),
          )
          assertLogs(
            availability.receive(
              LocalOutputFetch.FetchRemoteBatchDataTimeout(
                Seq(Node1),
                ABatchId,
                anEpochNumber,
                1.second,
              )
            ),
            log => {
              log.level shouldBe Level.INFO
              log.message should include("it is being validated; rescheduling timeout")
            },
          )

          // No retry download is started while validation is still in flight, and the missing
          //  batch status is left untouched (no extra attempt).
          context.runPipedMessagesAndReceiveOnModule(availability)
          p2pNetworkOutCell.get() shouldBe None
          outputFetchProtocolState.localOutputMissingBatches should
            contain only ABatchId -> AMissingBatchStatusNode1And2Acks

          // Instead, the timeout is rescheduled to keep a single retry chain alive.
          context.delayedMessages should matchPattern {
            case Seq(
                  LocalOutputFetch.FetchRemoteBatchDataTimeout(
                    Seq(`Node1`),
                    `ABatchId`,
                    `anEpochNumber`,
                    _,
                  )
                ) =>
          }
        }
      }

    "it receives " +
      "Dissemination.StoreLocalBatch, " +
      "Dissemination.StoreRemoteBatch " +
      "and OutputFetch.StoreFetchedBatch" should {

        type Msg = Availability.Message[ProgrammableUnitTestEnv]

        "store the batch" in {
          forAll(
            Table[Msg, Msg](
              ("message", "reply"),
              (
                Availability.LocalDissemination.LocalBatchCreated(Seq(anOrderingRequest)),
                Availability.LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch)),
              ),
              (
                Availability.RemoteDissemination.RemoteBatch.create(
                  ABatchId,
                  ABatch,
                  Node0,
                ),
                Availability.LocalDissemination
                  .RemoteBatchStored(ABatchId, anEpochNumber, Node0, addedToStore = true),
              ),
              (
                Availability.RemoteOutputFetch.RemoteBatchDataFetched.create(
                  Node0,
                  ABatchId,
                  ABatch,
                ),
                Availability.LocalOutputFetch.FetchedBatchStored(ABatchId),
              ),
            )
          ) { (message, reply) =>
            val outputFetchProtocolState = new MainOutputFetchProtocolState()
            outputFetchProtocolState.localOutputMissingBatches.addOne(
              ABatchId -> MissingBatchStatus(
                ABatchId,
                ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
                numberOfAttempts = 1,
                jitterStream = jitterStream,
                orderingMode = OrderingMode.Consensus,
                firstTimeWeMadeRequest = Map.empty,
              )
            )
            val storage = TrieMap[BatchId, OrderingRequestBatch]()
            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              outputFetchProtocolState = outputFetchProtocolState,
              availabilityStore = new FakeAvailabilityStore[ProgrammableUnitTestEnv](storage),
            )

            availability.receive(message)

            storage shouldBe empty
            // Fetched batches are validated off the actor thread first, so drain the intermediate
            //  validation step before the batch is actually stored
            val replies = context.runPipedMessages() match {
              case Seq(validated: Availability.LocalOutputFetch.LocalFetchedBatchValidated) =>
                availability.receive(validated)
                context.runPipedMessages()
              case otherReplies => otherReplies
            }
            replies shouldBe Seq(reply)
            storage should contain only (ABatchId -> ABatch)
          }
        }

        "LocalBatchStored and RemoteBatchStored should be signed" in {
          forAll(
            Table[Msg, Msg, String](
              ("message", "reply", "crypto operation ID"),
              (
                Availability.LocalDissemination.LocalBatchesStored(Seq(Traced(ABatchId) -> ABatch)),
                Availability.LocalDissemination
                  .LocalBatchesStoredSigned(
                    Seq(
                      LocalBatchStoredSigned(
                        Traced(ABatchId),
                        ABatch,
                        MembershipNode0,
                        Some(TestSignatures.noSignature),
                      )
                    )
                  ),
                "availability-sign-local-batchId",
              ),
              (
                Availability.LocalDissemination
                  .RemoteBatchStored(ABatchId, anEpochNumber, Node0, addedToStore = true),
                Availability.LocalDissemination
                  .RemoteBatchStoredSigned(ABatchId, Node0, TestSignatures.noSignature),
                "availability-sign-remote-batchId",
              ),
            )
          ) { case (message, reply, cryptoOperationId) =>
            implicit val context
                : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext
            val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)
            val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
              cryptoProvider = cryptoProvider
            )

            availability.receive(message)

            context.runPipedMessages() shouldBe Seq(reply)
            verify(cryptoProvider).signHash(
              AvailabilityAck.hashFor(
                ABatchId,
                anEpochNumber,
                Node0,
                metrics,
                testPsid,
                synchronizerProtocolVersion,
              ),
              cryptoOperationId,
            )
          }
        }

        "after having stored a remote batch, " +
          "update the pending requests and fetch it " +
          "when it's the only one missing" in {
            forAll(
              Table[Msg](
                "message",
                Availability.LocalDissemination
                  .RemoteBatchStored(ABatchId, anEpochNumber, Node0, addedToStore = true),
                Availability.LocalOutputFetch.FetchedBatchStored(ABatchId),
              )
            ) { message =>
              val singleBatchMissingRequest = new OrderedBlockBatchesRequest(
                AnOrderedBlockForOutput,
                traceContext,
              )

              val outputFetchProtocolState = new MainOutputFetchProtocolState()
              outputFetchProtocolState.pendingBatchesRequests.addOne(singleBatchMissingRequest)
              outputFetchProtocolState.localOutputMissingBatches.addOne(
                ABatchId -> MissingBatchStatus(
                  ABatchId,
                  ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
                  numberOfAttempts = 1,
                  jitterStream = jitterStream,
                  orderingMode = OrderingMode.Consensus,
                  firstTimeWeMadeRequest = Map.empty,
                )
              )
              implicit val context
                  : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
                new ProgrammableUnitTestContext

              val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv]())
              val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
                availabilityStore = availabilityStore,
                outputFetchProtocolState = outputFetchProtocolState,
                cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
              )
              val result = mock[AvailabilityStore.FetchBatchesResult]
              when(
                availabilityStore.fetchBatches(Seq(BatchIdAndEpochNumber(ABatchId, anEpochNumber)))
              ) thenReturn (() => result)

              availability.receive(message)

              outputFetchProtocolState.pendingBatchesRequests shouldBe empty
              singleBatchMissingRequest.missingBatches shouldBe empty
              context.runPipedMessages() should contain(
                LocalOutputFetch.FetchedBlockDataFromStorage(singleBatchMissingRequest, result)
              )
            }
          }

        "after having stored a remote batch, " +
          "update the pending requests and " +
          "don't fetch it when batches are still missing" in {
            forAll(
              Table[Msg](
                "message",
                Availability.LocalDissemination
                  .RemoteBatchStored(ABatchId, anEpochNumber, Node0, addedToStore = true),
                Availability.LocalOutputFetch.FetchedBatchStored(ABatchId),
              )
            ) { message =>
              val multipleBatchMissingRequest = new OrderedBlockBatchesRequest(
                AnotherOrderedBlockForOutput,
                traceContext,
              )

              val outputFetchProtocolState = new MainOutputFetchProtocolState()
              outputFetchProtocolState.pendingBatchesRequests.addOne(multipleBatchMissingRequest)
              outputFetchProtocolState.localOutputMissingBatches.addOne(
                ABatchId -> MissingBatchStatus(
                  ABatchId,
                  ProofOfAvailabilityNode1And2AcksNode1And2InTopology,
                  numberOfAttempts = 1,
                  jitterStream = jitterStream,
                  orderingMode = OrderingMode.Consensus,
                  firstTimeWeMadeRequest = Map.empty,
                )
              )
              implicit val context
                  : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
                new ProgrammableUnitTestContext

              val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv]())
              val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
                availabilityStore = availabilityStore,
                outputFetchProtocolState = outputFetchProtocolState,
                cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
              )

              availability.receive(message)

              outputFetchProtocolState.pendingBatchesRequests.size should be(1)
              outputFetchProtocolState
                .pendingBatchesRequests(0)
                .missingBatches should contain only AnotherBatchId
              context.runPipedMessages()
              multipleBatchMissingRequest.missingBatches.toSet shouldBe Set(AnotherBatchId)
              verifyZeroInteractions(availabilityStore)
            }
          }
      }

    "it receives OutputFetch.FetchedBlockDataFromStorage and there are no missing batches" should {

      "send to output" in {
        val storage = TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
        val availabilityStore =
          spy(new FakeAvailabilityStore[FakePipeToSelfCellUnitTestEnv](storage))
        val cellContextFake =
          new AtomicReference[
            Option[() => Option[Availability.Message[FakePipeToSelfCellUnitTestEnv]]]
          ](None)
        val expectedOutputCell =
          new AtomicReference[Option[Output.Message[FakePipeToSelfCellUnitTestEnv]]](None)
        implicit val context: FakePipeToSelfCellUnitTestContext[
          Availability.Message[FakePipeToSelfCellUnitTestEnv]
        ] =
          FakePipeToSelfCellUnitTestContext(cellContextFake)
        val availability = createAndStartAvailability(
          availabilityStore = availabilityStore,
          output = fakeCellModule(expectedOutputCell),
        )
        val request =
          new OrderedBlockBatchesRequest(AnOrderedBlockForOutput, traceContext)

        availability.receive(
          Availability.LocalOutputFetch.FetchedBlockDataFromStorage(
            request,
            AvailabilityStore.AllBatches(Seq(ABatchId -> ABatch)),
          )
        )

        expectedOutputCell.get() shouldBe Some(
          Output.BlockDataFetched(ACompleteBlock)
        )
      }
    }

    "it receives OutputFetch.FetchedBlockDataFromStorage and there are missing batches" should {

      "record the missing batches and ask other nodes for missing data" in {
        forAll(
          Table[OrderingMode, Seq[BftNodeId], Option[Seq[BftNodeId]]](
            ("orderingMode mode", "first choice recipients pool", "second choice recipients pool"),
            (OrderingMode.Consensus, Seq(Node1, Node2), Some(Seq(Node3))),
            // Ignore nodes from the PoA, use the current topology
            (OrderingMode.StateTransfer, Seq(Node3), None),
          )
        ) { (orderingMode, firstChoiceRecipientsPool, secondChoiceRecipientsPool) =>
          val outputFetchProtocolState = new MainOutputFetchProtocolState()
          val expectedMessageCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)
          val cellNetwork = fakeCellModule(expectedMessageCell)
          val availabilityStore = spy(new FakeAvailabilityStore[ProgrammableUnitTestEnv])
          implicit val context
              : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext
          val availability = createAndStartAvailability(
            otherNodes = Set(Node3),
            availabilityStore = availabilityStore,
            outputFetchProtocolState = outputFetchProtocolState,
            cryptoProvider = ProgrammableUnitTestEnv.noSignatureCryptoProvider,
            p2pNetworkOut = cellNetwork,
          )

          val request = new OrderedBlockBatchesRequest(
            OrderedBlockForOutput(
              OrderedBlock(
                ABlockMetadata,
                Seq(ProofOfAvailabilityNode1And2AcksNode1And2InTopology),
                CanonicalCommitSet(Set.empty),
              ),
              ViewNumber.First,
              isLastInEpoch = false, // Irrelevant for availability
              originalLeader = Node0,
              orderingMode = orderingMode,
            ),
            traceContext,
          )
          outputFetchProtocolState.pendingBatchesRequests.addOne(request)

          availability.receive(
            Availability.LocalOutputFetch
              .FetchedBlockDataFromStorage(
                request,
                AvailabilityStore.MissingBatches(
                  Set(BatchIdAndEpochNumber(ABatchId, anEpochNumber))
                ),
              )
          )

          outputFetchProtocolState.pendingBatchesRequests.size should be(1)
          outputFetchProtocolState
            .pendingBatchesRequests(0)
            .missingBatches should contain only ABatchId

          expectedMessageCell.get() shouldBe None

          context.runPipedMessagesAndReceiveOnModule(availability)

          expectedMessageCell.get() should matchPattern {
            case Some(
                  P2PNetworkOut.SendToRandomAuthenticated(
                    signedMessage,
                    `firstChoiceRecipientsPool`,
                    `secondChoiceRecipientsPool`,
                    Some(`FetchBatchesSingleWorkflowId`),
                    Seq(), // nodeThatFailed
                    Some(_), // onRecipientDecision
                    howManyRecipients,
                  )
                )
                if howManyRecipients == DefaultOutputFetchHowManyRecipients &&
                  signedMessage == P2PNetworkOut.BftOrderingNetworkMessage.AvailabilityMessage(
                    Availability.RemoteOutputFetch.FetchRemoteBatchData
                      .create(ABatchId, anEpochNumber, from = Node0)
                      .fakeSign
                  ) =>
          }
        }
      }
    }

    "it receives OutputFetch.FetchedBlockDataFromStorage and there are missing batches that are pending storage" should {
      "not ask other nodes for missing batches" in {
        implicit val context
            : ProgrammableUnitTestContext[Availability.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext
        val outputFetchProtocolState = new MainOutputFetchProtocolState()
        val expectedMessageCell = new AtomicReference[Option[P2PNetworkOut.Message]](None)
        val cellNetwork = fakeCellModule(expectedMessageCell)
        val availability = createAndStartAvailability[ProgrammableUnitTestEnv](
          outputFetchProtocolState = outputFetchProtocolState,
          p2pNetworkOut = cellNetwork,
        )
        outputFetchProtocolState.pendingRemoteBatchIdsToStore.add(ABatchId)
        val singleBatchMissingRequest = new OrderedBlockBatchesRequest(
          AnOrderedBlockForOutput,
          traceContext,
        )
        assertLogs(
          availability.receive(
            Availability.LocalOutputFetch.FetchedBlockDataFromStorage(
              singleBatchMissingRequest,
              AvailabilityStore.MissingBatches(Set(BatchIdAndEpochNumber(ABatchId, anEpochNumber))),
            )
          ),
          log => {
            log.level shouldBe Level.DEBUG
            log.message should include(
              s"Missing batches ${List(ABatchId)} are actually in the process of being stored"
            )
          },
        )
        context.runPipedMessagesAndReceiveOnModule(availability)
        expectedMessageCell.get() shouldBe None
      }
    }

    "it receives OutputFetch.LoadBatchData and the batch is present" should {

      "reply to local availability with the batch" in {
        val storage = TrieMap[BatchId, OrderingRequestBatch](ABatchId -> ABatch)
        val cellContextFake =
          new AtomicReference[
            Option[() => Option[Availability.Message[FakePipeToSelfCellUnitTestEnv]]]
          ](None)
        val availabilityStore =
          spy(new FakeAvailabilityStore[FakePipeToSelfCellUnitTestEnv](storage))
        implicit val context: FakePipeToSelfCellUnitTestContext[
          Availability.Message[FakePipeToSelfCellUnitTestEnv]
        ] =
          FakePipeToSelfCellUnitTestContext(cellContextFake)
        val availability = createAndStartAvailability(
          availabilityStore = availabilityStore
        )

        availability.receive(
          Availability.RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node0)
        )

        cellContextFake.get() shouldBe defined
        cellContextFake.get().foreach { f =>
          f() shouldBe Some(
            Availability.LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, Some(ABatch))
          )
        }
      }
    }

    "it receives OutputFetch.LoadBatchData and the batch is missing" should {

      "reply to local availability without the batch" in {
        val cellContextFake =
          new AtomicReference[
            Option[() => Option[Availability.Message[FakePipeToSelfCellUnitTestEnv]]]
          ](None)
        val availabilityStore = spy(new FakeAvailabilityStore[FakePipeToSelfCellUnitTestEnv])
        implicit val context: FakePipeToSelfCellUnitTestContext[
          Availability.Message[FakePipeToSelfCellUnitTestEnv]
        ] =
          FakePipeToSelfCellUnitTestContext(cellContextFake)
        val availability = createAndStartAvailability(
          availabilityStore = availabilityStore
        )

        availability.receive(
          Availability.RemoteOutputFetch.FetchRemoteBatchData.create(ABatchId, anEpochNumber, Node0)
        )

        cellContextFake.get() shouldBe defined
        cellContextFake.get().foreach { f =>
          f() shouldBe
            Some(Availability.LocalOutputFetch.AttemptedBatchDataLoadForNode(ABatchId, None))
        }
      }
    }
  }
}
