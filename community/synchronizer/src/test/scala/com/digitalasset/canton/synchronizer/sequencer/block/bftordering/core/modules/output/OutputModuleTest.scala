// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output

import com.daml.metrics.api.opentelemetry.OpenTelemetryMetricsFactory
import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashOps, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.TracedLogger
import com.digitalasset.canton.protocol.{BftOrdererLimitsView, SynchronizerLimits}
import com.digitalasset.canton.sequencer.admin.v30
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.block.BlockFormat.OrderedRequest
import com.digitalasset.canton.synchronizer.metrics.{
  BftOrderingMetrics,
  SequencerHistograms,
  SequencerMetrics,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  DefaultEpochLength,
  DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.{
  OrderingTopologyProvider,
  TopologyActivationTime,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.memory.GenericInMemoryEpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.{
  Bootstrap,
  EpochStoreReader,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.OutputModule.BlocksRecoveredFromConsensusMessages.LoadPoint
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.OutputModule.{
  DefaultRequestInspector,
  FixedResultRequestInspector,
  RequestInspector,
  StartupState,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.OutputMetadataStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.OutputMetadataStore.{
  OutputBlockMetadata,
  OutputEpochMetadata,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.memory.GenericInMemoryOutputMetadataStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.leaders.{
  BlacklistLeaderSelectionPolicyState,
  LeaderSelectionInitializer,
  LeaderSelectionPolicy,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.time.BftTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.time.BftTime.MinimumBlockTimeGranularity
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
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
  OrderedBlock,
  OrderedBlockForOutput,
  OrderingMode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology.NodeTopologyInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  OrderingTopology,
  OrderingTopologyForTesting,
  SequencingParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  CompleteBlockData,
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.Commit
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Output.{
  TopologyFetched,
  UpdateLeaderSelection,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  BlockSubscription,
  EmptyBlockSubscription,
  ModuleRef,
}
import com.digitalasset.canton.tracing.{NoReportingTracerProvider, TraceContext, Traced}
import com.digitalasset.canton.util.{MaxBytesToDecompress, SingleUseCell}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{BaseTest, HasActorSystem, HasExecutionContext, LfTimestamp}
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.{Span, SpanBuilder, Tracer}
import io.opentelemetry.context.Context
import org.apache.pekko.stream.scaladsl.Sink
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito.clearInvocations
import org.scalatest.wordspec.AsyncWordSpecLike

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.jdk.DurationConverters.*
import scala.util.Try

class OutputModuleTest
    extends AsyncWordSpecLike
    with BftSequencerBaseTest
    with HasActorSystem
    with HasExecutionContext {

  import OutputModuleTest.*
  implicit val pv: ProtocolVersion = testedProtocolVersion

  "OutputModule" should {
    val initialBlock = anOrderedBlockForOutput(batchIds = Seq(BatchId.createForTesting("batchId")))

    "output a parsed batch whose ordering latency exceeds the timer range" in {
      val inventory = new HistogramInventory
      val histograms = new SequencerHistograms(MetricName(getClass.getSimpleName))(inventory)
      val metrics = new SequencerMetrics(
        histograms,
        new OpenTelemetryMetricsFactory(
          OpenTelemetry.noop().getMeter(getClass.getSimpleName),
          inventory.registered().map(_.name.toString).toSet,
          onlyLogMissingHistograms = None,
        ),
      ).bftOrdering
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)
      val subscription = mock[BlockSubscription]
      val output = createOutputModule[ProgrammableUnitTestEnv](metrics = metrics)(subscription)
      val originalBlock = completeBlockData(BlockNumber.First, aTimestamp)
      val blockData = originalBlock.copy(
        batches = originalBlock.batches.map { case (_, batch) =>
          val protoBatch = batch.toProtoV30
          val parsedBatch = OrderingRequestBatch
            .fromProtoV30(
              ProtocolVersionValidation.PV(testedProtocolVersion),
              BftOrdererLimitsView.default,
              protoBatch.withOrderingRequests(
                protoBatch.orderingRequests.map(
                  _.withOrderingStartInstant(Timestamp(seconds = -62135596800L, nanos = 0))
                )
              ),
            )
            .value
          BatchId.from(parsedBatch, logger) -> parsedBatch
        }
      )

      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(blockData))
      context.runPipedMessages().foreach(output.receive)

      verify(subscription).receiveBlock(any[BlockFormat.Block])(
        any[TraceContext],
        any[MetricsContext],
      )
      succeed
    }

    "log deserialization failures at the appropriate level" when {
      def inspect(
          payload: ByteString,
          requestInspector: RequestInspector =
            new DefaultRequestInspector(doNotWarnOnEmptyPayloads = true),
      ): Boolean =
        requestInspector.mayChangeOrderingTopology(
          OrderingRequest(BlockFormat.SendTag, messageId = "", payload),
          BlockMetadata(EpochNumber.First, BlockNumber.First),
          requestNumber = 0,
          defaultMaxBytesToDecompress,
          testedSynchronizerLimits,
          logger,
          TraceContext.empty,
          new SymbolicPureCrypto(),
          stricterDetectionOfRequestsPotentiallyChangingOrderingTopology = false,
        )

      "the payload is empty and the inspector does not warn on empty payloads" in {
        assertWarns {
          inspect(ByteString.EMPTY) shouldBe false
          // no warns
        }
      }

      "the payload is empty and the inspector uses production defaults" in {
        assertWarns(
          inspect(ByteString.EMPTY, new DefaultRequestInspector) shouldBe false,
          _.warningMessage should include("failed to deserialize"),
        )
      }

      "a non-empty payload is malformed" in {
        assertWarns(
          inspect(ByteString.copyFromUtf8("invalid")) shouldBe false,
          _.warningMessage should include("failed to deserialize"),
        )
      }
    }

    "not inspect acknowledgements when checking for topology changes" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)
      val output =
        createOutputModule[ProgrammableUnitTestEnv](
          requestInspector = new AccumulatingRequestInspector
        )()
      val acknowledgementBatch = OrderingRequestBatch.create(
        Seq(
          Traced(
            OrderingRequest(
              BlockFormat.AcknowledgeTag,
              messageId = "ack",
              ByteString.EMPTY,
            )
          )
        ),
        EpochNumber.First,
      )
      val blockData = completeBlockData(BlockNumber.First, aTimestamp).copy(
        batches = Seq(
          BatchId.from(acknowledgementBatch, logger)(implicitly, TraceContext.empty) ->
            acknowledgementBatch
        )
      )

      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(blockData))

      // The inspector returns true on its first call,
      //  so false here confirms the acknowledgement was not inspected.
      output.currentEpochCouldAlterOrderingTopology shouldBe false
      succeed
    }

    "fetch block from availability" when {
      "a block hasn't been provided yet and is not being fetched" in {
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()

        val store = createOutputMetadataStore[IgnoringUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[IgnoringUnitTestEnv]]]
        val output =
          createOutputModule[IgnoringUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()

        output.receive(Output.Start)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(availabilityRef, times(1)).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(initialBlock))
        )(any[TraceContext], any[MetricsContext])
        succeed
      }
    }

    "complete block without fetching" when {
      "block has no batches (empty block)" in {
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()
        val store = createOutputMetadataStore[IgnoringUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[IgnoringUnitTestEnv]]]
        val output = createOutputModule[IgnoringUnitTestEnv](
          store = store,
          availabilityRef = availabilityRef,
        )()

        output.receive(Output.Start)

        val emptyBlock = anOrderedBlockForOutput(batchIds = Seq.empty)
        output.receive(Output.BlockOrdered(emptyBlock))

        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(emptyBlock))
        )(any[TraceContext], any[MetricsContext])

        succeed
      }
    }

    "do nothing" when {
      "a block hasn't been provided yet but is already being fetched" in {
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()

        val store = createOutputMetadataStore[IgnoringUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[IgnoringUnitTestEnv]]]
        val output =
          createOutputModule[IgnoringUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()

        output.receive(Output.Start)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(availabilityRef, times(1)).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(initialBlock))
        )(any[TraceContext], any[MetricsContext])

        clearInvocations(availabilityRef)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(initialBlock))
        )(any[TraceContext], any[MetricsContext])
        succeed
      }

      "a block has already been provided" in {
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()

        val store = createOutputMetadataStore[IgnoringUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[IgnoringUnitTestEnv]]]
        val output =
          createOutputModule[IgnoringUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()

        output.receive(Output.Start)
        output.receive(Output.BlockOrdered(initialBlock))
        output.receiveInternal(Output.BlockDataFetched(CompleteBlockData(initialBlock, Seq.empty)))

        clearInvocations(availabilityRef)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(initialBlock))
        )(any[TraceContext], any[MetricsContext])
        succeed
      }
    }

    "store ordered block" in {
      val cell =
        new AtomicReference[Option[() => Option[Output.Message[FakePipeToSelfCellUnitTestEnv]]]](
          None
        )
      implicit val context
          : FakePipeToSelfCellUnitTestContext[Output.Message[FakePipeToSelfCellUnitTestEnv]] =
        FakePipeToSelfCellUnitTestContext(cell)

      val store = createOutputMetadataStore[FakePipeToSelfCellUnitTestEnv]
      val output = createOutputModule[FakePipeToSelfCellUnitTestEnv](store = store)()

      val completeBlockData = CompleteBlockData(initialBlock, batches = Seq.empty)

      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(completeBlockData))
      cell.get().getOrElse(fail("BlockDataStored not received")).apply() // store block

      val blocks =
        store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(
          traceContext
        )()
      blocks.size shouldBe 1
      assertBlock(
        blocks.head,
        expectedBlockNumber = BlockNumber.First,
        expectedTimestamp = aTimestamp,
      )
    }

    "store 2 blocks out of order" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
      val output =
        createOutputModule[ProgrammableUnitTestEnv](store = store)()

      val outOfOrderBlockData =
        CompleteBlockData(
          anOrderedBlockForOutput(blockNumber = secondBlockNumber),
          batches = Seq.empty,
        )
      val initialBlockData = CompleteBlockData(initialBlock, batches = Seq.empty)

      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(outOfOrderBlockData))
      context.sizeOfPipedMessages shouldBe 0

      val emptyBlocks =
        store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(
          traceContext
        )()
      output.receive(Output.BlockDataFetched(initialBlockData))
      context.sizeOfPipedMessages shouldBe 2
      context.runPipedMessagesAndReceiveOnModule(output) // store blocks

      val blocks =
        store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(
          traceContext
        )()

      emptyBlocks should be(empty)
      blocks.size shouldBe 2

      assertBlock(
        blocks.head,
        expectedBlockNumber = BlockNumber.First,
        expectedTimestamp = aTimestamp,
      )
      assertBlock(
        blocks(1),
        expectedBlockNumber = secondBlockNumber,
        expectedTimestamp = aTimestamp.add(MinimumBlockTimeGranularity.toJava),
      )
    }

    "restart with a non-zero initial block number" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
      val output =
        createOutputModule[ProgrammableUnitTestEnv](store = store)()
      val completeInitialBlock = CompleteBlockData(initialBlock, batches = Seq.empty)

      // To test that the epoch metadata store is correctly loaded on restart
      store
        .insertEpochIfMissing(
          OutputEpochMetadata(EpochNumber.First, couldAlterOrderingTopology = true)
        )
        .apply()

      // Start the output module with an empty store and simulate the arrival of block data and store it.
      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(completeInitialBlock))
      context.runPipedMessagesAndReceiveOnModule(output) // store block

      // Restart the output module with a non-zero initial block number.
      val availabilityCell =
        new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
      val orderedBlocksReader = mock[EpochStoreReader[ProgrammableUnitTestEnv]]
      when(
        orderedBlocksReader.loadOrderedBlocks(
          initialEpochNumber = EpochNumber.First,
          DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
        )(
          traceContext
        )
      ).thenReturn(() => Seq(initialBlock))
      when(
        orderedBlocksReader.loadEpochInfo(EpochNumber.First)(traceContext)
      ).thenReturn(() => None)
      when(
        orderedBlocksReader.lastEpochWithCompletedBlock(EpochNumber.First)(traceContext)
      ).thenReturn(() => Some(EpochNumber.First))
      val outputAfterRestart =
        createOutputModule[ProgrammableUnitTestEnv](
          initialHeight = secondBlockNumber,
          availabilityRef = fakeCellModule(availabilityCell),
          store = store,
          epochStoreReader = orderedBlocksReader,
        )()
      outputAfterRestart.receive(Output.Start)

      // The output module should rehydrate the pending topology changes flag
      outputAfterRestart.currentEpochCouldAlterOrderingTopology shouldBe true

      // The output module should re-process the last stored block and fetch its data from availability.
      context.selfMessages should contain only Output.BlockOrdered(initialBlock)
      context.selfMessages.foreach(outputAfterRestart.receive)
      availabilityCell.get().getOrElse(fail("Availability not requested for block data")) shouldBe
        Availability.LocalOutputFetch.FetchBlockData(initialBlock)

      // Simulate the arrival of the next block's data and store it (idempotent).
      outputAfterRestart.receive(Output.BlockDataFetched(completeInitialBlock))
      val nextBlockData =
        CompleteBlockData(
          anOrderedBlockForOutput(blockNumber = secondBlockNumber),
          batches = Seq.empty,
        )
      outputAfterRestart.receive(Output.BlockDataFetched(nextBlockData))
      context.runPipedMessagesAndReceiveOnModule(output) // store block

      // The store should contain both blocks.
      val blocks =
        store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(
          traceContext
        )()
      blocks.size shouldBe 2
      assertBlock(
        blocks.head,
        expectedBlockNumber = BlockNumber.First,
        expectedTimestamp = aTimestamp,
      )
      assertBlock(
        blocks(1),
        expectedBlockNumber = secondBlockNumber,
        expectedTimestamp = aTimestamp.add(MinimumBlockTimeGranularity.toJava),
      )
    }

    "recover from the correct block" in {
      Table(
        "Last stored completed block number" -> "Initial block number to provide",
        None -> BlockNumber.First,
        None -> secondBlockNumber,
        Some(BlockNumber.First) -> BlockNumber.First,
        Some(secondBlockNumber) -> BlockNumber.First,
        Some(BlockNumber.First) -> secondBlockNumber,
        Some(secondBlockNumber) -> secondBlockNumber,
      ).forEvery {
        case (
              lastStoredCompletedBlock: Option[BlockNumber],
              initialBlockNumberToProvide,
            ) =>
          implicit val context
              : ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
            new ProgrammableUnitTestContext(resolveAwaits = true)

          // Expected computation logic for block number to recover from
          val recoverFromBlockNumber = {
            val lastAcknowledgedBlockNumber =
              if (initialBlockNumberToProvide == BlockNumber.First) None
              else Some(BlockNumber(initialBlockNumberToProvide - 1))
            Seq(
              lastAcknowledgedBlockNumber.getOrElse(BlockNumber.First),
              lastStoredCompletedBlock.getOrElse(BlockNumber.First),
            ).min
          }

          val store = mock[OutputMetadataStore[ProgrammableUnitTestEnv]]
          when(store.getLowerBound()(traceContext)).thenReturn(() => None)
          when(store.getEpoch(EpochNumber.First)(traceContext)).thenReturn(() =>
            Some(OutputEpochMetadata(EpochNumber.First, couldAlterOrderingTopology = true))
          )
          when(store.getLastNonSequentialBlockMetadataStored(traceContext)).thenReturn(() =>
            lastStoredCompletedBlock.map { blockNumber =>
              OutputBlockMetadata(
                epochNumber = secondEpochNumber,
                blockNumber = blockNumber,
                blockBftTime = aTimestamp,
              )
            }
          )
          when(store.getBlock(recoverFromBlockNumber)(traceContext)).thenReturn(() =>
            Some(
              OutputBlockMetadata(
                epochNumber = secondEpochNumber,
                blockNumber = recoverFromBlockNumber,
                blockBftTime = aTimestamp,
              )
            )
          )
          val lastStoredBlock =
            lastStoredCompletedBlock.map(blockNumber =>
              anOrderedBlockForOutput(blockNumber = blockNumber)
            )
          // The output module will recover from the recovery block, if any, to rebuilt its volatile state.
          val orderedBlocksReader = mock[EpochStoreReader[ProgrammableUnitTestEnv]]
          when(
            orderedBlocksReader.loadOrderedBlocks(
              EpochNumber.First,
              DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
            )(traceContext)
          ).thenReturn(() => Seq(lastStoredBlock).flatten)
          when(
            orderedBlocksReader.loadEpochInfo(secondEpochNumber)(traceContext)
          ).thenReturn(() => None)
          when(
            orderedBlocksReader.lastEpochWithCompletedBlock(EpochNumber.First)(traceContext)
          ).thenReturn(() => Some(EpochNumber.First))
          // The previous block's BFT time will be rehydrated for BFT time computation.
          val previousStoredBlockNumber = BlockNumber(recoverFromBlockNumber - 1)
          val previousStoredBlockBftTime = aTimestamp.minusSeconds(1)
          when(store.getBlock(previousStoredBlockNumber)(traceContext)).thenReturn(() =>
            Option.when(recoverFromBlockNumber > 0)(
              OutputBlockMetadata(
                secondEpochNumber,
                previousStoredBlockNumber,
                previousStoredBlockBftTime,
              )
            )
          )
          val availabilityCell =
            new AtomicReference[Option[Availability.Message[ProgrammableUnitTestEnv]]](None)
          val output = createOutputModule[ProgrammableUnitTestEnv](
            initialHeight = initialBlockNumberToProvide,
            availabilityRef = fakeCellModule(availabilityCell),
            store = store,
            epochStoreReader = orderedBlocksReader,
          )()
          output.receive(Output.Start)

          verify(store, times(1)).getLastNonSequentialBlockMetadataStored(traceContext)
          verify(orderedBlocksReader, times(1))
            .loadOrderedBlocks(
              initialEpochNumber = EpochNumber.First,
              DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
            )(
              traceContext
            )
          context.selfMessages should contain theSameElementsInOrderAs
            lastStoredBlock.toList.map(Output.BlockOrdered.apply)
          output.previousStoredBlock.getBlockNumberAndBftTime should be(
            if (recoverFromBlockNumber > 0) {
              Some(
                (
                  previousStoredBlockNumber,
                  previousStoredBlockBftTime,
                )
              )
            } else {
              None
            }
          )
          output.currentEpochCouldAlterOrderingTopology shouldBe true
      }
    }

    "recover correctly from the first epoch" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val store = mock[OutputMetadataStore[ProgrammableUnitTestEnv]]
      when(store.getLowerBound()(traceContext)).thenReturn(() => None)
      val lastStoredCompletedBlock = secondBlockNumber
      when(store.getEpoch(EpochNumber.First)(traceContext)).thenReturn(() =>
        Some(OutputEpochMetadata(EpochNumber.First, couldAlterOrderingTopology = false))
      )
      when(store.getLastNonSequentialBlockMetadataStored(traceContext)).thenReturn(() =>
        Some(
          OutputBlockMetadata(
            epochNumber = EpochNumber.First,
            blockNumber = lastStoredCompletedBlock,
            blockBftTime = aTimestamp,
          )
        )
      )
      val expectedRecoverFromBlockNumber = BlockNumber.First

      // See how `recoverFromBlockNumberThatCouldBeInMiddleOfEpoch` is defined
      when(store.getBlock(BlockNumber.First)(traceContext)).thenReturn(() =>
        Some(
          OutputBlockMetadata(
            epochNumber = EpochNumber.First,
            blockNumber = expectedRecoverFromBlockNumber,
            blockBftTime = aTimestamp,
          )
        )
      )

      val recoverBlock =
        anOrderedBlockForOutput(
          epochNumber = EpochNumber.First,
          blockNumber = expectedRecoverFromBlockNumber,
          lastInEpoch = false,
        )
      val lastStoredBlock =
        anOrderedBlockForOutput(
          epochNumber = EpochNumber.First,
          blockNumber = lastStoredCompletedBlock,
          lastInEpoch = true,
        )
      val nextEpochOrderedBlock =
        anOrderedBlockForOutput(
          epochNumber = secondEpochNumber,
          blockNumber = thirdBlockNumber,
          lastInEpoch = false,
        )

      // The output module will recover from the recovery block, if any, to rebuilt its volatile state.
      //  However, consensus has ordered beyond the recovery epoch, and output will re-process all blocks
      //  from the recovery one.
      val orderedBlocksReader = mock[EpochStoreReader[ProgrammableUnitTestEnv]]
      when(
        orderedBlocksReader.loadOrderedBlocks(
          EpochNumber.First,
          DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
        )(traceContext)
      ).thenReturn(() => Seq(recoverBlock, lastStoredBlock, nextEpochOrderedBlock))

      // Output is recovering from a block in the first epoch, so it's expected to load the first epoch's info.
      when(
        orderedBlocksReader.loadEpochInfo(EpochNumber.First)(traceContext)
      ).thenReturn(() =>
        Some(
          EpochInfo(
            number = EpochNumber.First,
            startBlockNumber = BlockNumber.First,
            length = EpochLength(2),
            topologyActivationTime = TopologyActivationTime(aTimestamp),
          )
        )
      )
      when(
        orderedBlocksReader.lastEpochWithCompletedBlock(EpochNumber.First)(traceContext)
      ).thenReturn(() => Some(secondEpochNumber))

      val orderingTopologyProvider = mock[OrderingTopologyProvider[ProgrammableUnitTestEnv]]
      when(
        orderingTopologyProvider.getOrderingTopologyAt(
          Some(TopologyActivationTime(aTimestamp)),
          checkPendingChanges = false,
        )(traceContext)
      ).thenReturn(() => None) // We care about the call, not the result

      // The previous block's BFT time will be rehydrated for BFT time computation.
      val previousStoredBlockNumber = BlockNumber(expectedRecoverFromBlockNumber - 1)
      when(store.getBlock(previousStoredBlockNumber)(traceContext)).thenReturn(() => None)

      val output =
        createOutputModule[ProgrammableUnitTestEnv](
          initialHeight =
            lastStoredCompletedBlock, // Sequencer starts at a later epoch than we complete from
          initialEpochWeHaveLeaderSelectionStateFor =
            secondEpochNumber, // To trigger the topology load
          availabilityRef = fakeIgnoringModule,
          store = store,
          epochStoreReader = orderedBlocksReader,
          orderingTopologyProvider = orderingTopologyProvider,
        )()

      output.receive(Output.Start)

      verify(orderedBlocksReader, times(2)).loadEpochInfo(EpochNumber.First)(traceContext)
      verify(orderingTopologyProvider).getOrderingTopologyAt(
        Some(TopologyActivationTime(aTimestamp)),
        // We don't call `awaitMaxTimestamp` for the first epoch because we don't need it
        //  and it could even deadlock (see module for details).
        checkPendingChanges = false,
      )(traceContext)

      succeed
    }

    "recover correctly from a non-0 epoch" in {

      Table(
        ("last completed block (consensus)", "expected next load point"),
        (thirdEpochNumber, None),
        (EpochNumber(10), None), // last epoch where we only need one load
        (
          EpochNumber(11),
          Some(LoadPoint(EpochNumber(6), EpochNumber(11))),
        ), // Boundary, it will make sure to load last one
      ).forEvery { case (lastCompletedBlockConsensus, expectedLoadPoint) =>
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val store = mock[OutputMetadataStore[ProgrammableUnitTestEnv]]
        when(store.getLowerBound()(traceContext)).thenReturn(() => None)
        val lastStoredCompletedBlock = fourthBlockNumber
        when(store.getEpoch(secondEpochNumber)(traceContext)).thenReturn(() =>
          Some(OutputEpochMetadata(secondEpochNumber, couldAlterOrderingTopology = true))
        )
        when(store.getLastNonSequentialBlockMetadataStored(traceContext)).thenReturn(() =>
          Some(
            OutputBlockMetadata(
              epochNumber = secondEpochNumber,
              blockNumber = lastStoredCompletedBlock,
              blockBftTime = aTimestamp,
            )
          )
        )
        val expectedRecoverFromBlockNumber = thirdBlockNumber

        // See how `recoverFromBlockNumberThatCouldBeInMiddleOfEpoch` is defined
        when(store.getBlock(thirdBlockNumber)(traceContext)).thenReturn(() =>
          Some(
            OutputBlockMetadata(
              epochNumber = secondEpochNumber,
              blockNumber = expectedRecoverFromBlockNumber,
              blockBftTime = aTimestamp,
            )
          )
        )

        val recoverBlock =
          anOrderedBlockForOutput(
            epochNumber = secondEpochNumber,
            blockNumber = expectedRecoverFromBlockNumber,
            lastInEpoch = false,
          )
        val lastStoredBlock =
          anOrderedBlockForOutput(
            epochNumber = secondEpochNumber,
            blockNumber = lastStoredCompletedBlock,
            lastInEpoch = true,
          )
        val nextEpochOrderedBlock =
          anOrderedBlockForOutput(
            epochNumber = thirdEpochNumber,
            blockNumber = fifthBlockNumber,
            lastInEpoch = false,
          )

        // The output module will recover from the recovery block, if any, to rebuilt its volatile state.
        //  However, consensus has ordered beyond the recovery epoch, and output will re-process all blocks
        //  from the recovery one.
        val orderedBlocksReader = mock[EpochStoreReader[ProgrammableUnitTestEnv]]
        when(
          orderedBlocksReader.loadOrderedBlocks(
            secondEpochNumber,
            DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
          )(traceContext)
        ).thenReturn(() => Seq(recoverBlock, lastStoredBlock, nextEpochOrderedBlock))
        when(
          orderedBlocksReader.lastEpochWithCompletedBlock(secondEpochNumber)(traceContext)
        ).thenReturn(() => Some(lastCompletedBlockConsensus))

        // Output is recovering from a block in the second epoch, so it's expected to load the second epoch's info.
        when(
          orderedBlocksReader.loadEpochInfo(secondEpochNumber)(traceContext)
        ).thenReturn(() =>
          Some(
            EpochInfo(
              number = secondEpochNumber,
              startBlockNumber = thirdBlockNumber,
              length = EpochLength(2),
              topologyActivationTime = TopologyActivationTime(aTimestamp),
            )
          )
        )

        val orderingTopologyProvider = mock[OrderingTopologyProvider[ProgrammableUnitTestEnv]]
        when(
          orderingTopologyProvider.getOrderingTopologyAt(
            Some(TopologyActivationTime(aTimestamp)),
            checkPendingChanges = false,
          )(traceContext)
        ).thenReturn(() => None) // We care about the call, not the result

        // The previous block's BFT time will be rehydrated for BFT time computation.
        val previousStoredBlockNumber = BlockNumber(expectedRecoverFromBlockNumber - 1)
        val previousStoredBlockBftTime = aTimestamp.minusSeconds(1)
        when(store.getBlock(previousStoredBlockNumber)(traceContext)).thenReturn(() =>
          Option.when(expectedRecoverFromBlockNumber > 0)(
            OutputBlockMetadata(
              secondEpochNumber,
              previousStoredBlockNumber,
              previousStoredBlockBftTime,
            )
          )
        )

        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            initialHeight =
              lastStoredCompletedBlock, // Sequencer starts at a later epoch than we complete from
            initialEpochWeHaveLeaderSelectionStateFor =
              thirdEpochNumber, // To trigger the topology load
            blacklistLeaderSelectionPolicyState = Some(
              BlacklistLeaderSelectionPolicyState.create(
                thirdEpochNumber,
                fifthBlockNumber,
                Map.empty,
              )(testedProtocolVersion)
            ),
            availabilityRef = fakeIgnoringModule,
            store = store,
            epochStoreReader = orderedBlocksReader,
            orderingTopologyProvider = orderingTopologyProvider,
          )()

        output.receive(Output.Start)

        verify(orderedBlocksReader, times(2)).loadEpochInfo(secondEpochNumber)(traceContext)
        verify(orderingTopologyProvider).getOrderingTopologyAt(
          Some(TopologyActivationTime(aTimestamp)),
          checkPendingChanges = false,
        )(traceContext)
        output.blocksRecoveredFromConsensus.nextLoadPoint shouldBe expectedLoadPoint

        succeed
      }
    }

    "uses the correct leader selection policy when restarting from older epoch" in {
      val sequencerBlockIsAt = BlockNumber(101L)
      val sequencerEpochIsAt = EpochNumber(10L)
      val sequencerFirstBlockOfEpoch = BlockNumber(75L)
      val sequencerTimestampOfEpoch = CantonTimestamp(LfTimestamp(10000L))
      val outputBlockIsAt = BlockNumber(200L)
      val outputEpochIsAt = EpochNumber(20L)

      val previousBlockNumber = BlockNumber(sequencerFirstBlockOfEpoch - 1)
      val previousTimestamp = CantonTimestamp(LfTimestamp(9000L))

      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)
      val store = mock[OutputMetadataStore[ProgrammableUnitTestEnv]]
      when(store.getLowerBound()(traceContext)).thenReturn(() => None)
      val epochStoreReader = mock[EpochStoreReader[ProgrammableUnitTestEnv]]
      val orderingTopologyProvider = mock[OrderingTopologyProvider[ProgrammableUnitTestEnv]]
      val leaderSelectionInitializer = mock[LeaderSelectionInitializer[ProgrammableUnitTestEnv]]

      val outputEpochBlacklistState = BlacklistLeaderSelectionPolicyState.create(
        outputEpochIsAt,
        outputBlockIsAt,
        Map.empty,
      )(testedProtocolVersion)
      val sequencerEpochBlacklistState = BlacklistLeaderSelectionPolicyState.create(
        sequencerEpochIsAt,
        sequencerFirstBlockOfEpoch,
        Map.empty,
      )(testedProtocolVersion)
      val oldCryptoProvider = mock[CryptoProvider[ProgrammableUnitTestEnv]]
      val outputEpochPolicy = mock[LeaderSelectionPolicy[ProgrammableUnitTestEnv]]
      val sequencerEpochPolicy = mock[LeaderSelectionPolicy[ProgrammableUnitTestEnv]]

      when(store.getLastNonSequentialBlockMetadataStored(traceContext)).thenReturn(() =>
        Some(
          OutputBlockMetadata(
            outputEpochIsAt,
            outputBlockIsAt,
            aTimestamp,
          )
        )
      )
      when(store.getBlock(BlockNumber(sequencerBlockIsAt - 1))(traceContext)).thenReturn(() =>
        Some(
          OutputBlockMetadata(
            sequencerEpochIsAt,
            sequencerBlockIsAt,
            aTimestamp,
          )
        )
      )
      when(epochStoreReader.loadEpochInfo(sequencerEpochIsAt)).thenReturn(() =>
        Some(
          EpochInfo(
            sequencerEpochIsAt,
            sequencerFirstBlockOfEpoch,
            EpochLength(10), // arbitrary
            TopologyActivationTime(sequencerTimestampOfEpoch),
          )
        )
      )
      when(
        epochStoreReader.loadOrderedBlocks(
          sequencerEpochIsAt,
          DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
        )
      ).thenReturn(() =>
        Seq(
          anOrderedBlockForOutput(sequencerEpochIsAt, sequencerBlockIsAt)
        )
      )
      when(epochStoreReader.lastEpochWithCompletedBlock(sequencerEpochIsAt)).thenReturn(() =>
        Some(outputEpochIsAt)
      )
      when(store.getBlock(previousBlockNumber))
        .thenReturn(() =>
          Some(
            OutputBlockMetadata(
              EpochNumber(sequencerEpochIsAt - 1),
              previousBlockNumber,
              previousTimestamp,
            )
          )
        )
      when(store.getBlock(sequencerFirstBlockOfEpoch))
        .thenReturn(() =>
          Some(
            OutputBlockMetadata(
              sequencerEpochIsAt,
              sequencerFirstBlockOfEpoch,
              sequencerTimestampOfEpoch,
            )
          )
        )
      when(store.getEpoch(sequencerEpochIsAt)).thenReturn(() =>
        Some(
          OutputEpochMetadata(
            sequencerEpochIsAt,
            couldAlterOrderingTopology = true,
          )
        )
      )
      when(
        orderingTopologyProvider.getOrderingTopologyAt(
          Some(TopologyActivationTime(sequencerTimestampOfEpoch)),
          checkPendingChanges = false,
        )(traceContext)
      ).thenReturn(() => Some(defaultTestMembership.orderingTopology -> oldCryptoProvider))
      when(store.getLeaderSelectionPolicyState(sequencerEpochIsAt)).thenReturn(() =>
        Some(sequencerEpochBlacklistState)
      )
      val adjustedQueriedOrderingTopology = defaultTestMembership.orderingTopology
        .copy(areTherePendingCantonTopologyChanges = Some(true))
      when(
        leaderSelectionInitializer.leaderSelectionPolicy(
          sequencerEpochBlacklistState,
          adjustedQueriedOrderingTopology,
        )
      )
        .thenReturn(sequencerEpochPolicy)
      when(
        leaderSelectionInitializer.leaderSelectionPolicy(
          outputEpochBlacklistState,
          defaultTestMembership.orderingTopology,
        )
      )
        .thenReturn(outputEpochPolicy)
      when(outputEpochPolicy.firstBlockWeNeedToAdd).thenReturn(Some(outputBlockIsAt))
      // Leaders and blacklisted nodes are used to emit metrics, so we need to mock them.
      when(
        sequencerEpochPolicy.getLeaders(adjustedQueriedOrderingTopology, sequencerEpochIsAt)
      ).thenReturn(Seq(BftNodeId("node1")))
      when(
        sequencerEpochPolicy.getBlacklistedNodes(
          adjustedQueriedOrderingTopology,
          sequencerEpochIsAt,
        )
      ).thenReturn(Seq.empty)

      val output = createOutputModule(
        initialHeight = sequencerBlockIsAt,
        initialEpochWeHaveLeaderSelectionStateFor = outputEpochIsAt,
        initialMembership = defaultTestMembership,
        blacklistLeaderSelectionPolicyState = Some(outputEpochBlacklistState),
        orderingTopologyProvider = orderingTopologyProvider,
        store = store,
        epochStoreReader = epochStoreReader,
        leaderSelectionInitializer = Some(leaderSelectionInitializer),
      )()

      output.receive(Output.Start)

      output.previousStoredBlock.getBlockNumberAndBftTime shouldBe Some(
        previousBlockNumber -> previousTimestamp
      )
      output.previousStoredBlock.getInitialBlockNumberAndBftTime shouldBe Some(
        sequencerFirstBlockOfEpoch -> sequencerTimestampOfEpoch
      )
      output.leaderSelectionPolicy shouldBe sequencerEpochPolicy
    }

    "allow subscription from the initial block" in {
      val cell =
        new AtomicReference[Option[() => Option[Output.Message[FakePipeToSelfCellUnitTestEnv]]]](
          None
        )
      implicit val context
          : FakePipeToSelfCellUnitTestContext[Output.Message[FakePipeToSelfCellUnitTestEnv]] =
        FakePipeToSelfCellUnitTestContext(cell)

      val store = createOutputMetadataStore[FakePipeToSelfCellUnitTestEnv]
      val blockSubscription =
        new PekkoBlockSubscription[FakePipeToSelfCellUnitTestEnv](
          initialHeight = BlockNumber.First,
          () => fakeModuleExpectingSilence,
          timeouts,
          loggerFactory,
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
        )(fail(_))
      val output =
        createOutputModule[FakePipeToSelfCellUnitTestEnv](store = store)(
          blockSubscription
        )

      val initialBlockData =
        CompleteBlockData(
          initialBlock,
          batches = Seq(
            OrderingRequestBatch.create(
              Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
              EpochNumber.First,
            )
          ).map(x => BatchId.from(x, logger)(implicitly, TraceContext.empty) -> x),
        )
      val nextBlockData =
        CompleteBlockData(
          anOrderedBlockForOutput(blockNumber = secondBlockNumber),
          batches = Seq.empty,
        )
      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(initialBlockData))
      output.receive(
        cell
          .get()
          .getOrElse(fail("BlockDataStored not received"))()
          .getOrElse(fail("Callback didn't send message"))
      )
      output.receive(Output.BlockDataFetched(nextBlockData))
      output.receive(
        cell
          .get()
          .getOrElse(fail("BlockDataStored not received"))()
          .getOrElse(fail("Callback didn't send message"))
      )

      blockSubscription.subscription().take(2).runWith(Sink.seq).map { blocks =>
        blocks.size shouldBe 2
        val initialBlock = blocks.head.value
        initialBlock.blockHeight shouldBe BlockNumber.First
        initialBlock.requests.size shouldBe 1
        initialBlock.requests.head shouldBe Traced(
          OrderedRequest(aTimestamp.toMicros, aTag, ByteString.EMPTY, BftNodeId("node1"))
        )
        val nextBlock = blocks(1)
        nextBlock.value.blockHeight shouldBe secondBlockNumber
        nextBlock.value.requests should be(empty)
      }
    }

    "allow subscription from a non-0 height" in {
      val cell =
        new AtomicReference[Option[() => Option[Output.Message[FakePipeToSelfCellUnitTestEnv]]]](
          None
        )
      implicit val context
          : FakePipeToSelfCellUnitTestContext[Output.Message[FakePipeToSelfCellUnitTestEnv]] =
        FakePipeToSelfCellUnitTestContext(cell)

      val store = createOutputMetadataStore[FakePipeToSelfCellUnitTestEnv]

      val blockSubscription =
        new PekkoBlockSubscription[FakePipeToSelfCellUnitTestEnv](
          secondBlockNumber,
          () => fakeModuleExpectingSilence,
          timeouts,
          loggerFactory,
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
        )(fail(_))
      val output = createOutputModule[FakePipeToSelfCellUnitTestEnv](
        store = store,
        initialHeight = secondBlockNumber,
      )(blockSubscription)

      val initialBlockData = CompleteBlockData(initialBlock, batches = Seq.empty)
      val nextBlockData =
        CompleteBlockData(
          anOrderedBlockForOutput(blockNumber = secondBlockNumber),
          batches = Seq.empty,
        )
      output.receive(Output.Start)
      output.receive(Output.BlockDataFetched(initialBlockData))
      cell.get().getOrElse(fail("BlockDataStored not received")).apply() // store block
      output.receive(Output.BlockDataFetched(nextBlockData))
      output.receive(
        cell
          .get()
          .getOrElse(fail("BlockDataStored not received"))()
          .getOrElse(fail("didn't send message"))
      )

      blockSubscription.subscription().runWith(Sink.head).map { block =>
        block.value.blockHeight shouldBe secondBlockNumber
        block.value.requests should be(empty)
      }
    }

    "not send a block upstream if the number is lower than the initial height" in {
      implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
        IgnoringUnitTestContext()

      val store = createOutputMetadataStore[IgnoringUnitTestEnv]

      val initialHeight = BlockNumber(2L)
      val blockSubscription =
        new PekkoBlockSubscription[IgnoringUnitTestEnv](
          initialHeight,
          () => fakeModuleExpectingSilence,
          timeouts,
          loggerFactory,
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
        )(
          fail(_)
        )
      val output = createOutputModule[IgnoringUnitTestEnv](
        store = store,
        initialHeight = initialHeight,
      )(blockSubscription)
      output.receive(Output.Start)

      val blocks =
        (secondBlockNumber to initialHeight)
          .map(blockNumber =>
            anOrderedBlockForOutput(
              blockNumber = blockNumber,
              commitTimestamp = CantonTimestamp.MinValue, /* irrelevant for the test */
            )
          )
          .map(CompleteBlockData(_, batches = Seq.empty))
      blocks.foreach(blockData =>
        output.receive(
          Output.BlockDataStored(
            blockData,
            blockData.orderedBlockForOutput.orderedBlock.metadata.blockNumber,
            CantonTimestamp.MinValue, // irrelevant for the test case
            epochCouldAlterOrderingTopology = false, // irrelevant for the test case
          )
        )
      )

      blockSubscription.subscription().runWith(Sink.head).map { block =>
        block.value.blockHeight shouldBe initialHeight
        block.value.requests should be(empty)
      }
    }

    "set the potential topology change flag to `true`, " +
      "request to tick the topology, " +
      "fetch a new topology, " +
      "if not in the middle of state transfer send the topology to consensus and " +
      "set up the new topology including the potential topology changes flag if pending changes are reported" when {

        "at least one block in the just completed epoch has requests to all members of synchronizer" in {
          val topologyActivationTime = TopologyActivationTime(anotherTimestamp.immediateSuccessor)

          Table(
            ("Pending Canton topology changes", "block mode"),
            (
              false,
              OrderingMode.Consensus,
            ),
            (
              true,
              OrderingMode.Consensus,
            ),
            (
              false,
              OrderingMode.StateTransfer,
            ),
            (
              true,
              OrderingMode.StateTransfer,
            ),
          ).forEvery { case (pendingChanges, blockMode) =>
            val store = spy(createOutputMetadataStore[ProgrammableUnitTestEnv])
            val topologyProviderMock = mock[OrderingTopologyProvider[ProgrammableUnitTestEnv]]
            val consensusRef = mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]]
            val newMembership =
              Membership(
                BftNodeId("node1"),
                OrderingTopologyForTesting(
                  nodes = Set(BftNodeId("node1")),
                  Option(SequencingParameters.Default),
                  topologyActivationTime,
                  areTherePendingCantonTopologyChanges = Some(pendingChanges),
                ),
                leaders = Seq(BftNodeId("node1")),
                blacklistedNodes = Seq.empty,
              )
            val newCryptoProvider = failingCryptoProvider[ProgrammableUnitTestEnv]
            when(
              topologyProviderMock.getOrderingTopologyAt(
                Some(topologyActivationTime),
                checkPendingChanges = true,
              )
            )
              .thenReturn(() => Some((newMembership.orderingTopology, newCryptoProvider)))
            val subscriptionBlocks = mutable.Queue.empty[Traced[BlockFormat.Block]]
            implicit val context
                : ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
              new ProgrammableUnitTestContext(resolveAwaits = true)
            val output = createOutputModule[ProgrammableUnitTestEnv](
              store = store,
              consensusRef = consensusRef,
              orderingTopologyProvider = topologyProviderMock,
              requestInspector = new AccumulatingRequestInspector,
            )(blockSubscription = new EnqueueingBlockSubscription(subscriptionBlocks))

            val blockData1 = // lastInEpoch = false, isRequestToAllMembersOfSynchronizer = true
              completeBlockData(
                BlockNumber.First,
                commitTimestamp = aTimestamp,
                orderingMode = blockMode,
              )
            val blockData2 = // lastInEpoch = true, isRequestToAllMembersOfSynchronizer = false
              completeBlockData(
                BlockNumber(BlockNumber.First + 1L),
                commitTimestamp = anotherTimestamp,
                lastInEpoch = true,
                orderingMode = blockMode,
              )

            output.receive(Output.Start)
            output.receive(Output.BlockDataFetched(blockData1))

            val piped1 = context.runPipedMessages()
            piped1 should contain only Output.BlockDataStored(
              blockData1.copy(orderedBlockForOutput =
                blockData1.orderedBlockForOutput.copy(originalLeader = BftNodeId("node1"))
              ),
              BlockNumber.First,
              aTimestamp,
              epochCouldAlterOrderingTopology = true,
            )
            piped1.foreach(output.receive) // Store first block's metadata

            output.currentEpochCouldAlterOrderingTopology shouldBe true

            output.receive(Output.BlockDataFetched(blockData2))

            val piped2 = context.runPipedMessages()
            piped2 should contain only Output.BlockDataStored(
              blockData2.copy(orderedBlockForOutput =
                blockData2.orderedBlockForOutput.copy(originalLeader = BftNodeId("node1"))
              ),
              BlockNumber(1L),
              anotherTimestamp,
              epochCouldAlterOrderingTopology = true,
            )
            piped2.foreach(output.receive) // Store last block's metadata

            // The epoch metadata should be stored only once, i.e.,
            //  only for the first block after epochCouldAlterOrderingTopology is set
            verify(store, times(1)).insertEpochIfMissing(
              OutputEpochMetadata(EpochNumber.First, couldAlterOrderingTopology = true)
            )

            context.runPipedMessagesThenVerifyAndReceiveOnModule(output) {
              _ shouldBe Output.UpdateLeaderSelection(
                Output.TopologyFetched(
                  EpochNumber(1L),
                  newMembership.orderingTopology,
                  newCryptoProvider,
                )
              )
            }
            val piped3 = context.runPipedMessages()
            piped3 should contain only
              Output.TopologyFetched(
                EpochNumber(1L),
                newMembership.orderingTopology,
                newCryptoProvider,
              )

            // All blocks have now been output to the subscription
            subscriptionBlocks should have size 2
            val block1 = subscriptionBlocks.dequeue().value
            block1.blockHeight shouldBe BlockNumber.First
            block1.tickTopologyAtMicrosFromEpoch shouldBe None
            val block2 = subscriptionBlocks.dequeue().value
            block2.blockHeight shouldBe BlockNumber(1)
            // We should tick even during state transfer if the epoch has potential sequencer topology changes
            block2.tickTopologyAtMicrosFromEpoch shouldBe Some(anotherTimestamp.toMicros)

            verify(topologyProviderMock, times(1))
              .getOrderingTopologyAt(Some(topologyActivationTime), checkPendingChanges = true)
            // Update the last block if needed and set up the new topology
            piped3.foreach(output.receive)

            if (pendingChanges) { // Then the last block will be updated
              val piped4 = context.runPipedMessages()
              piped4 should matchPattern {
                case Seq(
                      Output.MetadataStoredForNewEpoch(
                        1L, // Epoch number
                        `newMembership`,
                        _, // A fake crypto provider instance
                      )
                    ) =>
              }
              piped4.foreach(output.receive)
            }

            // The topology alteration flag should be set if needed
            output.currentEpochCouldAlterOrderingTopology shouldBe pendingChanges

            if (output.currentEpochCouldAlterOrderingTopology) {
              // Store epoch metadata
              val piped5 = context.runPipedMessages()
              piped5 should be(empty)
            }

            verify(consensusRef, times(1)).asyncSend(
              Consensus.NewEpochMembership(
                secondEpochNumber,
                MembershipForTesting(BftNodeId("node1"), newMembership.orderingTopology),
                any[CryptoProvider[ProgrammableUnitTestEnv]],
              )
            )(any[TraceContext], any[MetricsContext])

            succeed
          }
        }
      }

    "not process a block from a future epoch" when {
      "receiving multiple state-transferred blocks" in {
        val subscriptionBlocks = mutable.Queue.empty[Traced[BlockFormat.Block]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](requestInspector =
            new FixedResultRequestInspector(true)
          )(
            blockSubscription = new EnqueueingBlockSubscription(subscriptionBlocks)
          )
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val blockData1 =
          completeBlockData(
            BlockNumber.First,
            aTimestamp,
            lastInEpoch = false, // Do not complete the epoch!
            EpochNumber.First,
            orderingMode = OrderingMode.StateTransfer,
          )
        val blockNumber2 = BlockNumber(BlockNumber.First + 1L)
        val blockData2 =
          completeBlockData(
            blockNumber2,
            anotherTimestamp,
            epochNumber = EpochNumber(EpochNumber.First + 1L),
            orderingMode = OrderingMode.StateTransfer,
          )

        output.receive(Output.Start)
        // We insert blocks out of order to ensure that processing fetched blocks doesn't cross epoch
        //  boundaries even when multiple blocks from multiple epochs are next in the peano queue.
        output.receive(Output.BlockDataFetched(blockData2))
        output.receive(Output.BlockDataFetched(blockData1))

        val piped1 = context.runPipedMessages()

        // Only the block in the first epoch will be polled from the completed blocks queue.
        //  Its leader is normalized to the position-derived segment leader (node1 for block 0).
        piped1 should contain only
          Output.BlockDataStored(
            blockData1.copy(orderedBlockForOutput =
              blockData1.orderedBlockForOutput.copy(originalLeader = BftNodeId("node1"))
            ),
            BlockNumber.First,
            aTimestamp,
            epochCouldAlterOrderingTopology = true,
          )
        piped1.foreach(output.receive) // Store blocks' metadata

        // Only the first block has now been output to the subscription after its metadata has been stored
        context.runPipedMessages() shouldBe empty
        subscriptionBlocks should have size 1

        // The topology alteration flag should not be reset
        output.currentEpochCouldAlterOrderingTopology shouldBe true
      }
    }

    "not insert epoch metadata again" when {
      "the cache about epoch metadata says it's been inserted already" in {
        val store = spy(createOutputMetadataStore[ProgrammableUnitTestEnv])
        val output = createOutputModule[ProgrammableUnitTestEnv](
          store = store,
          requestInspector = new FixedResultRequestInspector(true),
        )()
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val blockData1 =
          completeBlockData(
            BlockNumber.First,
            aTimestamp,
            lastInEpoch = false,
            EpochNumber.First,
          )
        val blockNumber2 = BlockNumber(BlockNumber.First + 1L)
        val blockData2 =
          completeBlockData(
            blockNumber2,
            anotherTimestamp,
            epochNumber = EpochNumber.First,
          )

        output.receive(Output.Start)

        output.receive(Output.BlockDataFetched(blockData1))
        // Store the epoch and block metadata
        context.runPipedMessagesUntilNoMorePiped(output)

        // The cache should say that the epoch metadata has been stored
        output.epochsWithMetadataStoredCache should contain only EpochNumber.First

        output.receive(Output.BlockDataFetched(blockData2))
        // Store the block metadata only
        context.runPipedMessagesUntilNoMorePiped(output)

        // Epoch metadata should have been inserted only once
        verify(store, times(1)).insertEpochIfMissing(
          OutputEpochMetadata(EpochNumber.First, couldAlterOrderingTopology = true)
        )
        // The cache should still say that the epoch metadata has been stored
        output.epochsWithMetadataStoredCache should contain only EpochNumber.First
      }
    }

    "cache correctly that epoch metadata has been stored, but only for the last 2 epochs" when {
      "processing block insertions out of order across > 2 epochs" in {
        val output =
          createOutputModule[ProgrammableUnitTestEnv](consensusRef = fakeIgnoringModule)()
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        output.receive(Output.Start)

        output.maybeNewEpochTopologyMessagePeanoQueue.putIfAbsent(
          new PeanoQueue(EpochNumber.First)(fail(_))
        )

        val blockData1 =
          completeBlockData(
            BlockNumber.First,
            aTimestamp,
            epochNumber = EpochNumber.First,
          )
        val blockDataStored1 =
          Output.BlockDataStored(
            blockData1,
            BlockNumber.First,
            aTimestamp,
            epochCouldAlterOrderingTopology = true,
          )
        val blockNumber2 = BlockNumber(BlockNumber.First + 1L)
        val epochNumber2 = EpochNumber(EpochNumber.First + 1L)
        val blockData2 =
          completeBlockData(
            blockNumber2,
            anotherTimestamp,
            epochNumber = epochNumber2,
          )
        val blockDataStored2 =
          Output.BlockDataStored(
            blockData2,
            blockNumber2,
            anotherTimestamp,
            epochCouldAlterOrderingTopology = true,
          )
        val blockNumber3 = BlockNumber(BlockNumber.First + 2L)
        val epochNumber3 = EpochNumber(EpochNumber.First + 2L)
        val blockData3 =
          completeBlockData(
            blockNumber3,
            yetAnotherTimestamp,
            epochNumber = epochNumber3,
          )
        val blockDataStored3 =
          Output.BlockDataStored(
            blockData3,
            blockNumber3,
            yetAnotherTimestamp,
            epochCouldAlterOrderingTopology = true,
          )

        val anOrderingTopology =
          OrderingTopologyForTesting(Set(BftNodeId("node1"))) // Irrelevant for this test
        val aCryptoProvider = failingCryptoProvider[ProgrammableUnitTestEnv]

        output.epochsWithMetadataStoredCache shouldBe empty

        // Receive-blocks in different epochs out of order
        output.receive(blockDataStored3)
        output.receive(blockDataStored2)

        output.epochsWithMetadataStoredCache should contain theSameElementsAs Seq(
          epochNumber2,
          epochNumber3,
        )

        output.receive(blockDataStored1)

        output.epochsWithMetadataStoredCache should contain theSameElementsAs Seq(
          EpochNumber.First,
          epochNumber2,
          epochNumber3,
        )

        // Switch to the third epoch and reduce the cache
        output.receive(
          UpdateLeaderSelection(
            TopologyFetched(EpochNumber.First, anOrderingTopology, aCryptoProvider)
          )
        )
        context.runPipedMessagesUntilNoMorePiped(output)
        output.receive(
          UpdateLeaderSelection(TopologyFetched(epochNumber2, anOrderingTopology, aCryptoProvider))
        )
        context.runPipedMessagesUntilNoMorePiped(output)
        output.receive(
          UpdateLeaderSelection(TopologyFetched(epochNumber3, anOrderingTopology, aCryptoProvider))
        )
        context.runPipedMessagesUntilNoMorePiped(output)

        output.epochsWithMetadataStoredCache should contain theSameElementsAs Seq(
          epochNumber2,
          epochNumber3,
        )

      }
    }

    "not try to issue a new topology but still send a topology to consensus" when {
      "no block in the epoch has requests to all members of synchronizer" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val topologyProviderSpy =
          spy(new FakeOrderingTopologyProvider[ProgrammableUnitTestEnv])
        val consensusRef = mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]]
        val output = createOutputModule[ProgrammableUnitTestEnv](
          orderingTopologyProvider = topologyProviderSpy,
          consensusRef = consensusRef,
          requestInspector = new FixedResultRequestInspector(false),
        )()

        val blockData =
          completeBlockData(BlockNumber.First, commitTimestamp = aTimestamp, lastInEpoch = true)

        output.receive(Output.Start)
        output.receive(Output.BlockDataFetched(blockData))
        output.currentEpochCouldAlterOrderingTopology shouldBe false

        context.runPipedMessagesThenVerifyAndReceiveOnModule(output) { msg =>
          msg shouldBe Output.BlockDataStored(
            blockData.copy(orderedBlockForOutput =
              blockData.orderedBlockForOutput.copy(originalLeader = BftNodeId("node1"))
            ),
            BlockNumber.First,
            aTimestamp,
            epochCouldAlterOrderingTopology = false,
          )
        }

        context.runPipedMessages() shouldBe Seq.empty

        verify(topologyProviderSpy, never).getOrderingTopologyAt(
          any[Option[TopologyActivationTime]],
          checkPendingChanges = any[Boolean],
        )(
          any[TraceContext]
        )
        verify(consensusRef, times(1)).asyncSend(
          Consensus.NewEpochMembership(
            secondEpochNumber,
            MembershipForTesting(BftNodeId("node1")),
            any[CryptoProvider[ProgrammableUnitTestEnv]],
          )
        )(any[TraceContext], any[MetricsContext])
        succeed
      }
    }

    "not send topology to consensus" when {
      "the orderer is paused" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val topologyProviderSpy =
          spy(new FakeOrderingTopologyProvider[ProgrammableUnitTestEnv])
        val consensusRef = mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]]
        val blockSubscription = new EmptyBlockSubscription()
        val output = createOutputModule[ProgrammableUnitTestEnv](
          orderingTopologyProvider = topologyProviderSpy,
          consensusRef = consensusRef,
          requestInspector = new FixedResultRequestInspector(false),
        )(blockSubscription)

        val blockData =
          completeBlockData(BlockNumber.First, commitTimestamp = aTimestamp, lastInEpoch = true)

        output.receive(Output.Start)
        blockSubscription.setSequencerCoreIsSlow(slow = true, 2000)
        output.receive(Output.BlockDataFetched(blockData))

        context.runPipedMessagesUntilNoMorePiped(output)

        verifyZeroInteractions(consensusRef)

        blockSubscription.setSequencerCoreIsSlow(slow = false, 0)
        output.receive(Output.ProcessNewEpochTopologyMessagesIfPossible)

        verify(consensusRef, times(1)).asyncSend(
          Consensus.NewEpochMembership(
            secondEpochNumber,
            MembershipForTesting(BftNodeId("node1")),
            any[CryptoProvider[ProgrammableUnitTestEnv]],
          )
        )(any[TraceContext], any[MetricsContext])
        succeed
      }
    }

    "get sequencer snapshot additional info" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
      val epochStore = createEpochStore[ProgrammableUnitTestEnv]
      val sequencerNodeRef = mock[ModuleRef[SequencerNode.SnapshotMessage]]
      val node1 = BftNodeId("node1")
      val node2 = BftNodeId("node2")
      val node1ActivationTime = TopologyActivationTime(aTimestamp.minusMillis(2))
      val node2ActivationTime = TopologyActivationTime(aTimestamp)
      val topologyActivationTime =
        TopologyActivationTime(aTimestamp.plusMillis(2))
      val previousTopologyActivationTime =
        TopologyActivationTime(topologyActivationTime.value.minusSeconds(1L))
      val membership = Membership(
        node1,
        OrderingTopology(
          nodesTopologyInfo = Map(
            node1 -> nodeTopologyInfo(),
            node2 -> nodeTopologyInfo(),
            BftNodeId("node from the future") -> nodeTopologyInfo(),
          ),
          DefaultEpochLength,
          SequencingParameters.Default,
          defaultMaxBytesToDecompress.limit, // irrelevant for this test
          topologyActivationTime,
          areTherePendingCantonTopologyChanges = Some(false),
        ),
        leaders = Seq(node1, node2),
        blacklistedNodes = Seq.empty,
      )
      val firstKnownAt = Map(
        node1 -> node1ActivationTime,
        node2 -> node2ActivationTime,
        BftNodeId("node from the future") -> TopologyActivationTime(aTimestamp.plusMillis(1)),
      )

      def bftTimeForBlockInFirstEpoch(blockNumber: Long) =
        node2ActivationTime.value.minusSeconds(1).plusMillis(blockNumber)

      // Store the "previous epoch"
      epochStore
        .startEpoch(
          EpochInfo(
            EpochNumber.First,
            BlockNumber.First,
            DefaultEpochLength,
            previousTopologyActivationTime,
          )
        )
        .apply()
      epochStore.completeEpoch(EpochNumber.First).apply()
      // Store the "current epoch"
      epochStore
        .startEpoch(
          EpochInfo(
            EpochNumber(1L),
            BlockNumber(DefaultEpochLength),
            DefaultEpochLength,
            topologyActivationTime,
          )
        )
        .apply()
      store
        .insertEpochIfMissing(
          OutputEpochMetadata(EpochNumber(1L), couldAlterOrderingTopology = true)
        )
        .apply()

      val output =
        createOutputModule[ProgrammableUnitTestEnv](
          initialMembership = membership,
          store = store,
          epochStoreReader = epochStore,
          orderingTopologyProvider = new FakeOrderingTopologyProvider(Some(firstKnownAt)),
          consensusRef = mock[ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]]],
        )()
      output.receive(Output.Start)

      // Store "previous epoch" blocks
      for (blockNumber <- BlockNumber.First until DefaultEpochLength) {
        output.receive(
          Output.BlockDataFetched(
            CompleteBlockData(
              anOrderedBlockForOutput(
                blockNumber = blockNumber,
                commitTimestamp = bftTimeForBlockInFirstEpoch(blockNumber),
              ),
              batches = Seq.empty,
            )
          )
        )
        context.runPipedMessages() // store block
      }

      // Progress to the next epoch
      output.maybeNewEpochTopologyMessagePeanoQueue.putIfAbsent(
        new PeanoQueue(EpochNumber(1L))(fail(_))
      )
      output.receive(
        UpdateLeaderSelection(
          Output.TopologyFetched(
            EpochNumber(1L),
            membership.orderingTopology,
            failingCryptoProvider,
          )
        )
      )
      context.runPipedMessagesUntilNoMorePiped(output)

      // Store the first block in the "current epoch"
      output.receive(
        Output.BlockDataFetched(
          CompleteBlockData(
            anOrderedBlockForOutput(
              epochNumber = 1L,
              blockNumber = DefaultEpochLength,
              commitTimestamp = node2ActivationTime.value,
            ),
            batches = Seq.empty,
          )
        )
      )
      context.runPipedMessages() // store block

      output.receive(
        Output.SequencerSnapshotMessage
          .GetAdditionalInfo(timestamp = node2ActivationTime.value, sequencerNodeRef)
      )

      context.runPipedMessagesUntilNoMorePiped(output)

      verify(sequencerNodeRef, times(1)).asyncSend(
        eqTo(
          SequencerNode.SnapshotMessage.AdditionalInfo(
            v30.BftSequencerSnapshotAdditionalInfo(
              Map(
                node1 ->
                  v30.BftSequencerSnapshotAdditionalInfo
                    .SequencerActiveAt(
                      timestamp = node1ActivationTime.value.toMicros,
                      startEpochNumber = Some(EpochNumber.First),
                      firstBlockNumberInStartEpoch = Some(BlockNumber.First),
                      startEpochTopologyQueryTimestamp =
                        Some(previousTopologyActivationTime.value.toMicros),
                      startEpochCouldAlterOrderingTopology = None,
                      previousBftTime = None,
                      previousEpochTopologyQueryTimestamp = None,
                      leaderSelectionPolicyState = None,
                    ),
                node2 ->
                  v30.BftSequencerSnapshotAdditionalInfo
                    .SequencerActiveAt(
                      timestamp = node2ActivationTime.value.toMicros,
                      startEpochNumber = Some(EpochNumber(1L)),
                      firstBlockNumberInStartEpoch = Some(BlockNumber(DefaultEpochLength)),
                      startEpochTopologyQueryTimestamp =
                        Some(topologyActivationTime.value.toMicros),
                      startEpochCouldAlterOrderingTopology = Some(true),
                      previousBftTime = Some(
                        bftTimeForBlockInFirstEpoch(BlockNumber(DefaultEpochLength - 1L)).toMicros
                      ),
                      previousEpochTopologyQueryTimestamp =
                        Some(previousTopologyActivationTime.value.toMicros),
                      leaderSelectionPolicyState = store
                        .getLeaderSelectionPolicyState(EpochNumber(1))(traceContext)()
                        .map(_.toByteString),
                    ),
              )
            )
          )
        )
      )(any[TraceContext], any[MetricsContext])
      succeed
    }

    "early block fetching" should {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)
      val batch =
        OrderingRequestBatch.create(
          Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
          EpochNumber.First,
        )
      val batchId = BatchId.from(batch, logger)(implicitly, TraceContext.empty)
      val orderedBlockForOutput = anOrderedBlockForOutput(batchIds = Seq(batchId))
      val orderingBlock = OrderingBlock(orderedBlockForOutput.orderedBlock.batchRefs)
      val blockNumber = orderedBlockForOutput.orderedBlock.metadata.blockNumber
      val originalLeader = BftNodeId("original-leader")

      val blockConsensusStarted = Output.BlockConsensusStarted(
        blockNumber,
        originalLeader,
        orderingBlock,
      )

      "complete block that is ordered after an early fetch" in {
        val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()
        output.receive(Output.Start)
        output.receive(blockConsensusStarted)
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock)
          )
        )(any[TraceContext], any[MetricsContext])
        output.receive(Output.EarlyBlockDataFetched(blockNumber, Seq(batchId -> batch)))
        output.receive(Output.BlockOrdered(orderedBlockForOutput))
        // regular fetch is never called because the block was already fetched early
        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedBlockForOutput))
        )(any[TraceContext], any[MetricsContext])

        context.runPipedMessagesAndReceiveOnModule(output)
        val blocks =
          store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(traceContext)()
        blocks.size shouldBe 1
        assertBlock(
          blocks.head,
          expectedBlockNumber = blockNumber,
          expectedTimestamp = aTimestamp,
        )
        succeed
      }

      "complete block whose early fetch completes after it is ordered" in {
        val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()
        output.receive(Output.Start)
        output.receive(blockConsensusStarted)
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock)
          )
        )(any[TraceContext], any[MetricsContext])

        output.receive(Output.BlockOrdered(orderedBlockForOutput))
        // regular fetch is never called because early fetch is in progress and will complete the block
        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedBlockForOutput))
        )(any[TraceContext], any[MetricsContext])
        // when early fetch completes, the block is completed and stored
        output.receive(Output.EarlyBlockDataFetched(blockNumber, Seq(batchId -> batch)))

        context.runPipedMessagesAndReceiveOnModule(output)
        val blocks =
          store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(traceContext)()
        blocks.size shouldBe 1
        assertBlock(
          blocks.head,
          expectedBlockNumber = blockNumber,
          expectedTimestamp = aTimestamp,
        )
        succeed
      }

      "an empty block completes immediately and ignores early fetched batches" in {
        val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()
        output.receive(Output.Start)
        output.receive(blockConsensusStarted)
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock)
          )
        )(any[TraceContext], any[MetricsContext])

        // an empty ordered block just completes the block because a view change occurred and the original early fetched batches didn't get used
        val orderedEmptyBlockForOutput = anOrderedBlockForOutput(batchIds = Seq.empty)
        output.receive(Output.BlockOrdered(orderedEmptyBlockForOutput))

        // regular fetch is never called because the empty block simply completes now
        verify(availabilityRef, never).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedEmptyBlockForOutput))
        )(any[TraceContext], any[MetricsContext])

        context.runPipedMessagesAndReceiveOnModule(output)
        val blocks =
          store.getBlockFromInclusive(initialBlockNumber = BlockNumber.First)(traceContext)()
        blocks.size shouldBe 1
        assertBlock(
          blocks.head,
          expectedBlockNumber = blockNumber,
          expectedTimestamp = aTimestamp,
        )

        // when early fetch completes, it is just ignored
        output.receive(Output.EarlyBlockDataFetched(blockNumber, Seq(batchId -> batch)))

        succeed
      }

      "multiple BlockConsensusStarted messages for the same block only trigger one early fetch" in {
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](availabilityRef = availabilityRef)()
        output.receive(Output.Start)
        output.receive(blockConsensusStarted)

        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock)
          )
        )(any[TraceContext], any[MetricsContext])

        output.receive(blockConsensusStarted)

        // no extra calls
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock)
          )
        )(any[TraceContext], any[MetricsContext])

        succeed
      }

      "restart fetching if early fetch is for the wrong batches" in {
        val batch2 = OrderingRequestBatch.create(
          Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.copyFromUtf8("batch2")))),
          EpochNumber.First,
        )
        val batchId2 = BatchId.from(batch2, logger)(implicitly, TraceContext.empty)
        batchId should not equal batchId2

        // two different blocks (because order matter)
        val orderedBlockForOutput1 = anOrderedBlockForOutput(batchIds = Seq(batchId, batchId2))
        val orderedBlockForOutput2 = anOrderedBlockForOutput(batchIds = Seq(batchId2, batchId))

        val store = createOutputMetadataStore[ProgrammableUnitTestEnv]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            store = store,
            availabilityRef = availabilityRef,
          )()
        output.receive(Output.Start)
        val orderingBlock1 =
          OrderingBlock(orderedBlockForOutput1.orderedBlock.batchRefs)
        val blockConsensusStarted1 = Output.BlockConsensusStarted(
          blockNumber,
          originalLeader,
          orderingBlock1,
        )
        output.receive(blockConsensusStarted1)
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(
            Availability.LocalOutputFetch
              .EarlyFetchBlockData(blockNumber, originalLeader, orderingBlock1)
          )
        )(any[TraceContext], any[MetricsContext])

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          // The block completes but with different content (order matter)
          output.receive(Output.BlockOrdered(orderedBlockForOutput2)),
          logEntries =>
            logEntries.loneElement.warningMessage should include(
              "Received early fetched data for block 0 after block was ordered, but the batch IDs do not match"
            ),
        )
        // fetch again but with correct batch IDs
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedBlockForOutput2))
        )(any[TraceContext], any[MetricsContext])

        val canonicalFetch = output.blocksBeingFetched(blockNumber)
        canonicalFetch.batchIds shouldBe Seq(batchId2, batchId)

        output.receive(Output.BlockOrdered(orderedBlockForOutput2))
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedBlockForOutput2))
        )(any[TraceContext], any[MetricsContext])
        output.orderedBlocksWaitingEarlyFetch.get(blockNumber) shouldBe Some(
          orderedBlockForOutput2
        )

        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          output.receive(
            Output.EarlyBlockDataFetched(blockNumber, Seq(batchId -> batch, batchId2 -> batch2))
          ),
          logEntries =>
            logEntries.loneElement.warningMessage should include(
              "Received early fetched data for block 0 after block was ordered, but the batch IDs do not match"
            ),
        )
        output.blocksBeingFetched.get(blockNumber) shouldBe Some(canonicalFetch)
        output.orderedBlocksWaitingEarlyFetch.get(blockNumber) shouldBe Some(
          orderedBlockForOutput2
        )
        verify(availabilityRef, times(1)).asyncSend(
          eqTo(Availability.LocalOutputFetch.FetchBlockData(orderedBlockForOutput2))
        )(any[TraceContext], any[MetricsContext])

        succeed
      }
    }

    "not create multiple spans for same block" when {
      "they come after each other" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val description = "BftOrderer.Output"
        val tracer: Tracer = mock[Tracer]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            availabilityRef = availabilityRef,
            tracer = tracer,
          )()

        when(tracer.spanBuilder(description))
          .thenReturn(NoReportingTracerProvider.tracer.spanBuilder(description))

        output.receive(Output.Start)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(tracer).spanBuilder(any[String])

        output.receive(Output.BlockOrdered(initialBlock))
        verifyNoMoreInteractions(tracer)

        succeed
      }

      "one is stored before the duplicate appears" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)

        val description = "BftOrderer.Output"
        val tracer: Tracer = mock[Tracer]
        val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            availabilityRef = availabilityRef,
            tracer = tracer,
          )()

        when(tracer.spanBuilder(description))
          .thenReturn(NoReportingTracerProvider.tracer.spanBuilder(description))

        output.receive(Output.Start)
        output.receive(Output.BlockOrdered(initialBlock))

        verify(tracer).spanBuilder(any[String])

        val completeBlockData = CompleteBlockData(
          initialBlock,
          batches = initialBlock.orderedBlock.batchRefs.map(poa =>
            poa.batchId -> OrderingRequestBatch.create(
              Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
              EpochNumber.First,
            )
          ),
        )
        output.receive(Output.BlockDataFetched(completeBlockData))
        context.runPipedMessagesAndReceiveOnModule(output)

        output.receive(Output.BlockOrdered(initialBlock))
        verifyNoMoreInteractions(tracer)

        succeed
      }
    }

    "end the span when a recovery-replayed block at or below the acknowledged height is stored" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val description = "BftOrderer.Output"
      val tracer: Tracer = mock[Tracer]
      val spanBuilder: SpanBuilder = mock[SpanBuilder]
      val span: Span = mock[Span]
      val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
      // With an initial height of 1, the acknowledged height is block 0, so replaying block 0
      //  (which carries a batch and thus a span) exercises the recovery path where the block
      //  number is not strictly greater than the acknowledged height. The old code only ended
      //  the span for blocks above the acknowledged height, leaking the span (and its map entry)
      //  on this path.
      val output =
        createOutputModule[ProgrammableUnitTestEnv](
          initialHeight = 1L,
          availabilityRef = availabilityRef,
          tracer = tracer,
        )()

      when(tracer.spanBuilder(description)).thenReturn(spanBuilder)
      when(spanBuilder.setParent(any[Context])).thenReturn(spanBuilder)
      when(spanBuilder.startSpan()).thenReturn(span)
      when(span.setAttribute(anyString, anyLong)).thenReturn(span)
      when(span.storeInContext(any[Context])).thenReturn(Context.root())

      output.receive(Output.Start)
      output.receive(Output.BlockOrdered(initialBlock))

      verify(tracer).spanBuilder(description)
      verify(span, never).end()

      val completeBlockData = CompleteBlockData(
        initialBlock,
        batches = initialBlock.orderedBlock.batchRefs.map(poa =>
          poa.batchId -> OrderingRequestBatch.create(
            Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
            EpochNumber.First,
          )
        ),
      )
      output.receive(Output.BlockDataFetched(completeBlockData))
      context.runPipedMessagesUntilNoMorePiped(output)

      // The span must be ended exactly once when the block is stored, even though the block is at
      //  the acknowledged height and hence not provided to the sequencer runtime.
      verify(span).end()

      succeed
    }

    "sweep stale entries from the fetch-related block-keyed maps on the periodic check" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val availabilityRef = mock[ModuleRef[Availability.Message[ProgrammableUnitTestEnv]]]
      val output =
        createOutputModule[ProgrammableUnitTestEnv](availabilityRef = availabilityRef)()

      output.receive(Output.Start)

      val batch =
        OrderingRequestBatch.create(
          Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
          EpochNumber.First,
        )
      val batchId = BatchId.from(batch, logger)(implicitly, TraceContext.empty)

      // Watermark: blocks at or below this are stale (their normal removal already happened before
      //  `previousStoredBlock` advanced), blocks above it are still legitimately in flight.
      val staleWatermark = 100L

      def consensusStartedFor(
          blockNumber: Long,
          batches: Seq[ProofOfAvailability] = Seq.empty,
      ): Output.BlockConsensusStarted =
        Output.BlockConsensusStarted(
          BlockNumber(blockNumber),
          BftNodeId("leader"),
          OrderingBlock(batches),
        )

      // Create abandoned early-fetch state via the regular message paths, so that follow-up
      //  messages that would normally remove these entries never arrive:
      //  - `earlyFetchedBatchesForBlock`: batches fetched early for a block that is never ordered.
      //  - `blocksBeingFetched`: a consensus-started block whose fetch never completes.
      //  - `orderedBlocksWaitingEarlyFetch`: a block ordered while its early fetch is in progress,
      //    whose early fetch never completes.
      // One stale entry (at or below the watermark) and one fresh entry (above it) per map.
      output.receive(Output.EarlyBlockDataFetched(BlockNumber(10L), Seq(batchId -> batch)))
      output.receive(Output.EarlyBlockDataFetched(BlockNumber(110L), Seq(batchId -> batch)))

      output.receive(consensusStartedFor(20L))
      output.receive(consensusStartedFor(120L))

      output.receive(
        consensusStartedFor(
          30L,
          batches = Seq(ProofOfAvailability(batchId, Seq.empty, EpochNumber.First)),
        )
      )
      output.receive(
        Output.BlockOrdered(anOrderedBlockForOutput(blockNumber = 30L, batchIds = Seq(batchId)))
      )
      output.receive(
        consensusStartedFor(
          130L,
          batches = Seq(ProofOfAvailability(batchId, Seq.empty, EpochNumber.First)),
        )
      )
      output.receive(
        Output.BlockOrdered(anOrderedBlockForOutput(blockNumber = 130L, batchIds = Seq(batchId)))
      )

      output.earlyFetchedBatchesForBlock.keySet should contain allOf (BlockNumber(10L), BlockNumber(
        110L
      ))
      output.blocksBeingFetched.keySet should contain allOf (BlockNumber(20L), BlockNumber(120L))
      output.orderedBlocksWaitingEarlyFetch.keySet should contain allOf (BlockNumber(
        30L
      ), BlockNumber(130L))

      // Advance the last processed block past the stale entries, then trigger the periodic check
      //  (which runs even when no epoch transition occurs).
      output.previousStoredBlock.update(BlockNumber(staleWatermark), aTimestamp)
      output.receive(Output.ProcessNewEpochTopologyMessagesIfPossible)

      output.earlyFetchedBatchesForBlock.keySet should contain only BlockNumber(110L)
      // Blocks 30 and 130 also remain tracked as being fetched, since the ordered-waiting-early-fetch
      //  path does not clear `blocksBeingFetched`; only the stale ones (20 and 30) are swept.
      output.blocksBeingFetched.keySet should contain only (BlockNumber(120L), BlockNumber(130L))
      output.orderedBlocksWaitingEarlyFetch.keySet should contain only BlockNumber(130L)

      succeed
    }
  }

  "adjust time for a state-transferred block based on the previous BFT time" in {
    val cell =
      new AtomicReference[Option[() => Option[Output.Message[FakePipeToSelfCellUnitTestEnv]]]](None)
    implicit val context
        : FakePipeToSelfCellUnitTestContext[Output.Message[FakePipeToSelfCellUnitTestEnv]] =
      FakePipeToSelfCellUnitTestContext(cell)

    val blockNumber = BlockNumber(2L)
    val availabilityRef = mock[ModuleRef[Availability.Message[FakePipeToSelfCellUnitTestEnv]]]
    val store = createOutputMetadataStore[FakePipeToSelfCellUnitTestEnv]
    val previousBftTimeForOnboarding = Some(aTimestamp)
    val output =
      createOutputModule[FakePipeToSelfCellUnitTestEnv](
        initialHeight = blockNumber,
        availabilityRef = availabilityRef,
        store = store,
        previousBftTimeForOnboarding = previousBftTimeForOnboarding,
      )()

    // Needs to be earlier than the previous block BFT time so that we test monotonicity adjustment.
    val newBlockCommitTime = aTimestamp.minusSeconds(1)
    val block = anOrderedBlockForOutput(
      blockNumber = blockNumber,
      commitTimestamp = newBlockCommitTime,
      batchIds = Seq(BatchId.createForTesting("batchId")),
    )
    output.receive(Output.Start)
    output.receive(Output.BlockOrdered(block))

    verify(availabilityRef, times(1)).asyncSend(
      eqTo(Availability.LocalOutputFetch.FetchBlockData(block))
    )(any[TraceContext], any[MetricsContext])
    val completeBlockData = CompleteBlockData(block, batches = Seq.empty)
    output.receive(Output.BlockDataFetched(completeBlockData))
    cell.get().getOrElse(fail("BlockDataStored not received")).apply() // store block

    val blocks = store.getBlockFromInclusive(initialBlockNumber = blockNumber)(traceContext)()
    blocks.size shouldBe 1
    assertBlock(
      blocks.head,
      expectedBlockNumber = blockNumber,
      expectedTimestamp = aTimestamp.plus(BftTime.MinimumBlockTimeGranularity.toJava),
    )
    succeed
  }

  "set that there are pending topology changes based on onboarding state" in {
    val output =
      createOutputModule[FakePipeToSelfCellUnitTestEnv](
        areTherePendingTopologyChangesInOnboardingEpoch = true
      )()

    output.currentEpochCouldAlterOrderingTopology shouldBe true
  }

  "receiving a 'GetOrderingTopology' message" should {
    "return the ordering topology" in {
      implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext(resolveAwaits = true)

      val output = createOutputModule[ProgrammableUnitTestEnv]()()
      output.receive(Output.Start)

      val callbackCell = new SingleUseCell[Output.Admin.GetOrderingTopologyResponse]
      def callback(response: Output.Admin.GetOrderingTopologyResponse): Unit =
        callbackCell.putIfAbsent(response)

      output.receive(Output.Admin.GetOrderingTopology(callback))

      callbackCell.get shouldBe
        Some(
          Output.Admin.GetOrderingTopologyResponse(
            Bootstrap.BootstrapEpochNumber,
            defaultTestMembership.orderingTopology.nodes,
            defaultTestMembership.leaders,
            defaultTestMembership.blacklistedNodes,
            defaultTestMembership.orderingTopology.sequencingParameters,
          )
        )
    }

    "attribute output Peano queue interleaving wait to the leaders of the delaying holes" when {

      // The leader attribution is derived by the leader-selection policy from each block's position in the epoch,
      //  not from the block's carried `originalLeader` field. With this 3-node membership the (rotation-free, epoch
      //  0) segment assignment is purely positional: block N is owned by leaders[N % 3], i.e. leaderA owns slots
      //  0, 3, ..., leaderB owns 1, 4, ..., and leaderC owns 2, 5, ...
      val leaderA = BftNodeId("node1")
      val leaderB = BftNodeId("node2")
      val leaderC = BftNodeId("node3")
      def interleavingMembership: Membership =
        MembershipForTesting(leaderA, Set(leaderB, leaderC))

      def blockFromLeader(
          blockNumber: Long,
          leader: BftNodeId,
          epochNumber: Long = EpochNumber.First,
      ): CompleteBlockData =
        CompleteBlockData(
          anOrderedBlockForOutput(
            epochNumber = epochNumber,
            blockNumber = blockNumber,
            originalLeader = leader,
          ),
          batches = Seq.empty,
        )

      "blocks wait behind holes that are filled in ascending order by distinct leaders" in {
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = true)
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()
        val output = createOutputModule[IgnoringUnitTestEnv](
          initialMembership = interleavingMembership,
          metrics = metrics,
        )()
        output.interleavingWaitTracker.now = () => clock.get()

        output.receive(Output.Start) // anchors the open interval at t = 0

        clock.set(Instant.EPOCH.plusSeconds(1))
        // Block 2 (ordered by a third leader C) arrives first and is buffered behind the missing holes 0 and 1.
        output.receive(Output.BlockDataFetched(blockFromLeader(2L, leaderC)))

        clock.set(Instant.EPOCH.plusSeconds(5))
        // Hole 0 (ordered by leader A) is filled; only block 0 is extracted, block 1 is still missing.
        output.receive(Output.BlockDataFetched(blockFromLeader(0L, leaderA)))

        clock.set(Instant.EPOCH.plusSeconds(9))
        // Hole 1 (ordered by leader B) is filled; blocks 1 and 2 are extracted.
        output.receive(Output.BlockDataFetched(blockFromLeader(1L, leaderB)))

        // Block 2 waited 8s total: 4s behind leader A's hole (block 0) and 4s behind leader B's hole (block 1).
        //  Blocks 0 and 1 filled the holes themselves, so they carry no interleaving wait.
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe Map(
          leaderA -> Seq(4000L),
          leaderB -> Seq(4000L),
        )
        // The per-block total is recorded once for every extracted block: the head-filling blocks 0 and 1 emit a
        //  zero total (so the total series counts the same population as the output-stage duration) and block 2
        //  emits the sum over its delaying leaders (4s + 4s). Extraction order is block 0, then blocks 1 and 2.
        interleavingTotalWaitSamplesMillis(metricsFactory) shouldBe Seq(0L, 0L, 8000L)
      }

      "blocks arrive fully in order and carry no interleaving wait even as the clock advances" in {
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = true)
        // An auto-advancing clock: every read returns the current instant and then advances by 1s, so the `now`
        //  sampled while attributing a block's wait is strictly later than any instant sampled when the block
        //  arrived. A block that fills the current queue head has no lower hole below it and never waited behind
        //  one, so it must carry no interleaving wait despite this gap; a regression that tracks head-filling
        //  blocks would spuriously attribute the inter-sample delta to each block's own leader.
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()
        val output = createOutputModule[IgnoringUnitTestEnv](
          initialMembership = interleavingMembership,
          metrics = metrics,
        )()
        output.interleavingWaitTracker.now = () => clock.getAndUpdate(_.plusSeconds(1))

        output.receive(Output.Start)

        // Blocks 0, 1 and 2 (leaders A, B and C) each arrive in order, immediately filling the queue head and
        //  being extracted right away, without ever being buffered behind a missing lower block.
        output.receive(Output.BlockDataFetched(blockFromLeader(0L, leaderA)))
        output.receive(Output.BlockDataFetched(blockFromLeader(1L, leaderB)))
        output.receive(Output.BlockDataFetched(blockFromLeader(2L, leaderC)))

        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe empty
        // Every extracted block still records one per-block total, all zero here since no block waited, so the
        //  total series counts the same per-block population as the output-stage duration.
        interleavingTotalWaitSamplesMillis(metricsFactory) shouldBe Seq(0L, 0L, 0L)
      }

      "blocks wait behind holes that are filled out of order" in {
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = true)
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()
        val output = createOutputModule[IgnoringUnitTestEnv](
          initialMembership = interleavingMembership,
          metrics = metrics,
        )()
        output.interleavingWaitTracker.now = () => clock.get()

        output.receive(Output.Start) // anchors the open interval at t = 0

        clock.set(Instant.EPOCH.plusSeconds(1))
        // Block 2 (leader C) arrives first, buffered behind the missing holes 0 and 1.
        output.receive(Output.BlockDataFetched(blockFromLeader(2L, leaderC)))

        clock.set(Instant.EPOCH.plusSeconds(4))
        // Hole 1 (leader B) is filled before hole 0: the queue head is still 0, so nothing is extracted and block 1
        //  never becomes a head hole that delays anyone.
        output.receive(Output.BlockDataFetched(blockFromLeader(1L, leaderB)))

        clock.set(Instant.EPOCH.plusSeconds(8))
        // Hole 0 (leader A) is finally filled, becoming the only head hole throughout; blocks 0, 1 and 2 are all
        //  extracted at once.
        output.receive(Output.BlockDataFetched(blockFromLeader(0L, leaderA)))

        // Both waiting blocks are attributed entirely to leader A, whose hole (block 0) was the queue head the
        //  whole time; leader B is never credited because its block filled before it was ever the head.
        //  Block 1 (leader B) waited 4s (t=4..8) and block 2 (leader C) waited 7s (t=1..8) behind hole 0.
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe Map(
          leaderA -> Seq(4000L, 7000L)
        )
        // Every extracted block records one per-block total, in extraction order (blocks 0, 1, 2): head-filling
        //  block 0 emits a zero total, then block 1 = 4s and block 2 = 7s (each has a single delaying leader here).
        interleavingTotalWaitSamplesMillis(metricsFactory) shouldBe Seq(0L, 4000L, 7000L)
      }

      "a block is present at the queue head but held back by the epoch gate" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = true)
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            initialMembership = interleavingMembership,
            metrics = metrics,
            consensusRef = fakeIgnoringModule,
          )()
        output.interleavingWaitTracker.now = () => clock.get()

        output.receive(Output.Start)

        // Process an epoch-0 block first so that the "currently processing" epoch is pinned to 0.
        output.receive(
          Output.BlockDataFetched(blockFromLeader(BlockNumber.First, leaderA, EpochNumber.First))
        )
        context.runPipedMessagesUntilNoMorePiped(output)

        // An epoch-1 block now arrives as the actual queue head, but it is held back by the epoch gate (not by a
        //  missing lower-numbered hole), so nothing is extracted yet.
        clock.set(Instant.EPOCH.plusSeconds(1))
        output.receive(
          Output.BlockDataFetched(blockFromLeader(1L, leaderB, EpochNumber.First + 1L))
        )
        context.runPipedMessages() shouldBe empty
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe empty

        // Release epoch 1 after a long delay: the gated block is now drained via the epoch-release path, so its
        //  wait is topology wait and must not be attributed to any leader as interleaving wait.
        clock.set(Instant.EPOCH.plusSeconds(100))
        val newEpochQueue =
          new PeanoQueue[EpochNumber, Consensus.NewEpochMembership[ProgrammableUnitTestEnv]](
            EpochNumber(1L)
          )(fail(_))
        output.maybeNewEpochTopologyMessagePeanoQueue.putIfAbsent(newEpochQueue)
        newEpochQueue.insert(
          EpochNumber(1L),
          Consensus.NewEpochMembership(
            EpochNumber(1L),
            defaultTestMembership,
            failingCryptoProvider,
          ),
        )
        output.receive(Output.ProcessNewEpochTopologyMessagesIfPossible)

        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe empty
      }

      "a head hole is filled while epoch-gated, behind an already-buffered higher block" in {
        implicit val context: ProgrammableUnitTestContext[Output.Message[ProgrammableUnitTestEnv]] =
          new ProgrammableUnitTestContext(resolveAwaits = true)
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = true)
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        val output =
          createOutputModule[ProgrammableUnitTestEnv](
            initialMembership = interleavingMembership,
            metrics = metrics,
            consensusRef = fakeIgnoringModule,
          )()
        output.interleavingWaitTracker.now = () => clock.get()

        output.receive(Output.Start) // anchors the open interval at t = 0

        // Process an epoch-0 block first so that the "currently processing" epoch is pinned to 0.
        output.receive(
          Output.BlockDataFetched(blockFromLeader(BlockNumber.First, leaderA, EpochNumber.First))
        )
        context.runPipedMessagesUntilNoMorePiped(output)

        // A higher epoch-1 block (block 2, leader C) arrives first and is buffered behind the missing head hole
        //  (block 1).
        clock.set(Instant.EPOCH.plusSeconds(3))
        output.receive(
          Output.BlockDataFetched(blockFromLeader(2L, leaderC, EpochNumber.First + 1L))
        )

        // The head hole (block 1, leader B) is now filled, but extraction is still held back by the epoch gate.
        //  The head was empty for 7s (interleaving wait behind leader B's hole); this interval must be closed and
        //  credited to leader B now, even though nothing is extracted yet.
        clock.set(Instant.EPOCH.plusSeconds(7))
        output.receive(
          Output.BlockDataFetched(blockFromLeader(1L, leaderB, EpochNumber.First + 1L))
        )
        context.runPipedMessages() shouldBe empty
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe empty

        // Release epoch 1 after a long delay: blocks 1 and 2 are drained. The "head present but epoch-gated"
        //  interval (7s..100s) is topology wait, credited to nobody. Block 2's 4s wait for the head hole to be
        //  filled (3s..7s), however, is interleaving wait and must be attributed to leader B.
        clock.set(Instant.EPOCH.plusSeconds(100))
        val newEpochQueue =
          new PeanoQueue[EpochNumber, Consensus.NewEpochMembership[ProgrammableUnitTestEnv]](
            EpochNumber(1L)
          )(fail(_))
        output.maybeNewEpochTopologyMessagePeanoQueue.putIfAbsent(newEpochQueue)
        newEpochQueue.insert(
          EpochNumber(1L),
          Consensus.NewEpochMembership(
            EpochNumber(1L),
            defaultTestMembership,
            failingCryptoProvider,
          ),
        )
        output.receive(Output.ProcessNewEpochTopologyMessagesIfPossible)

        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe Map(leaderB -> Seq(4000L))
      }

      "performance metrics are toggled off and on" in {
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = capturingBftOrderingMetrics(metricsFactory, enabled = false)
        val clock = new AtomicReference[Instant](Instant.EPOCH)
        implicit val context: IgnoringUnitTestContext[Output.Message[IgnoringUnitTestEnv]] =
          IgnoringUnitTestContext()
        val output = createOutputModule[IgnoringUnitTestEnv](
          initialMembership = interleavingMembership,
          metrics = metrics,
        )()
        output.interleavingWaitTracker.now = () => clock.get()

        output.receive(Output.Start)

        // While disabled, a full out-of-order extraction must not emit anything.
        clock.set(Instant.EPOCH.plusSeconds(1))
        output.receive(Output.BlockDataFetched(blockFromLeader(1L, leaderB)))
        clock.set(Instant.EPOCH.plusSeconds(5))
        output.receive(Output.BlockDataFetched(blockFromLeader(0L, leaderA)))
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe empty

        // Enabling metrics resets the bookkeeping synchronously and re-bases the open interval to now, so the
        //  disabled interval is never charged.
        clock.set(Instant.EPOCH.plusSeconds(10))
        output.receive(Output.Admin.SetPerformanceMetricsEnabled(enabled = true))

        // A fresh out-of-order scenario after enabling: block 3 (leader A's next slot) waits behind block 2's hole
        //  (leader C) for 4s.
        clock.set(Instant.EPOCH.plusSeconds(11))
        output.receive(Output.BlockDataFetched(blockFromLeader(3L, leaderA)))
        clock.set(Instant.EPOCH.plusSeconds(15))
        output.receive(Output.BlockDataFetched(blockFromLeader(2L, leaderC)))

        // Only the 4s wait measured entirely after enabling is attributed; the disabled interval is excluded.
        interleavingWaitSamplesMillisByLeader(metricsFactory) shouldBe Map(leaderC -> Seq(4000L))
      }
    }
  }

  private def completeBlockData(
      blockNumber: BlockNumber,
      commitTimestamp: CantonTimestamp,
      lastInEpoch: Boolean = false,
      epochNumber: EpochNumber = EpochNumber.First,
      orderingMode: OrderingMode = OrderingMode.Consensus,
  ): CompleteBlockData =
    CompleteBlockData(
      anOrderedBlockForOutput(
        epochNumber,
        blockNumber,
        commitTimestamp,
        lastInEpoch,
        orderingMode,
      ),
      batches = Seq(
        OrderingRequestBatch.create(
          Seq(Traced(OrderingRequest(aTag, messageId = "", ByteString.EMPTY))),
          epochNumber,
        )
      ).map(x => BatchId.from(x, logger)(implicitly, TraceContext.empty) -> x),
    )

  private def capturingBftOrderingMetrics(
      metricsFactory: InMemoryMetricsFactory,
      enabled: Boolean,
  ): BftOrderingMetrics = {
    val metrics =
      new SequencerMetrics(
        new SequencerHistograms(MetricName("test"))(new HistogramInventory),
        metricsFactory,
      ).bftOrdering
    metrics.performance.enabled = enabled
    metrics
  }

  // Reads the interleaving-wait samples (in milliseconds) captured by the given factory, grouped by the `leader`
  //  label. Isolates them from other ordering-stage latencies via the `ordering-stage` label.
  private def interleavingWaitSamplesMillisByLeader(
      metricsFactory: InMemoryMetricsFactory
  ): Map[String, Seq[Long]] =
    metricsFactory.metrics.timers.values
      .flatMap(_.values)
      .flatMap(_.data.recordedValues.toSeq)
      .collect {
        case (labelsContext, values)
            if labelsContext.labels
              .get("ordering-stage")
              .contains("output-block-interleaving-wait") =>
          labelsContext.labels("leader") -> values
      }
      .toMap

  // Reads the per-block total interleaving-wait samples (in milliseconds): one observation per extracted block
  //  that waited, equal to the sum over the leaders of its delaying holes. Isolated via the `ordering-stage` label
  //  and carries no `leader` label.
  private def interleavingTotalWaitSamplesMillis(
      metricsFactory: InMemoryMetricsFactory
  ): Seq[Long] =
    metricsFactory.metrics.timers.values
      .flatMap(_.values)
      .flatMap(_.data.recordedValues.toSeq)
      .collect {
        case (labelsContext, values)
            if labelsContext.labels
              .get("ordering-stage")
              .contains("output-block-interleaving-total-wait") =>
          values
      }
      .flatten
      .toSeq

  private def assertBlock(
      actualBlock: OutputMetadataStore.OutputBlockMetadata,
      expectedBlockNumber: BlockNumber,
      expectedTimestamp: CantonTimestamp,
  ) = {
    actualBlock.blockNumber shouldBe expectedBlockNumber
    actualBlock.blockBftTime shouldBe expectedTimestamp
  }

  private def createOutputModule[E <: BaseIgnoringUnitTestEnv[E]](
      initialHeight: Long = BlockNumber.First,
      initialEpochWeHaveLeaderSelectionStateFor: Long = Bootstrap.BootstrapEpochNumber,
      initialMembership: Membership = defaultTestMembership,
      availabilityRef: ModuleRef[Availability.Message[E]] = fakeModuleExpectingSilence,
      consensusRef: ModuleRef[Consensus.Message[E]] = fakeModuleExpectingSilence,
      mempoolRef: ModuleRef[Mempool.Message] = fakeIgnoringModule,
      store: OutputMetadataStore[E] = createOutputMetadataStore[E],
      epochStoreReader: EpochStoreReader[E] = createEpochStore[E],
      blacklistLeaderSelectionPolicyState: Option[BlacklistLeaderSelectionPolicyState] = None,
      leaderSelectionInitializer: Option[LeaderSelectionInitializer[E]] = None,
      orderingTopologyProvider: OrderingTopologyProvider[E] = new FakeOrderingTopologyProvider[E],
      previousBftTimeForOnboarding: Option[CantonTimestamp] = None,
      areTherePendingTopologyChangesInOnboardingEpoch: Boolean = false,
      requestInspector: RequestInspector = new DefaultRequestInspector(
        doNotWarnOnEmptyPayloads = true
      ),
      tracer: Tracer = NoReportingTracerProvider.tracer,
      metrics: BftOrderingMetrics = SequencerMetrics.noop("output-module-test").bftOrdering,
  )(
      blockSubscription: BlockSubscription = new EmptyBlockSubscription
  ): OutputModule[E] = {
    val thisNode = BftNodeId("node1")
    val config = new BftBlockOrdererConfig()
    val constructedLeaderSelectionInitializer =
      leaderSelectionInitializer.getOrElse(
        LeaderSelectionInitializer.create(
          thisNode,
          testedProtocolVersion,
          store,
          config.initQueryTimeout,
          error => _ => fail(error),
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
          loggerFactory,
        )
      )

    val leaderSelectionPolicy = constructedLeaderSelectionInitializer.leaderSelectionPolicy(
      blacklistLeaderSelectionPolicyState.getOrElse(
        BlacklistLeaderSelectionPolicyState.create(EpochNumber.First, BlockNumber.First, Map.empty)(
          testedProtocolVersion
        )
      ),
      initialMembership.orderingTopology,
    )
    val startupState =
      StartupState[E](
        thisNode,
        BlockNumber(initialHeight),
        EpochNumber(initialEpochWeHaveLeaderSelectionStateFor),
        previousBftTimeForOnboarding,
        areTherePendingTopologyChangesInOnboardingEpoch,
        failingCryptoProvider,
        initialMembership,
        initialLowerBound = None,
        leaderSelectionPolicy,
      )
    new OutputModule(
      startupState,
      orderingTopologyProvider,
      constructedLeaderSelectionInitializer,
      store,
      epochStoreReader,
      blockSubscription,
      metrics,
      testedSynchronizerLimits,
      availabilityRef,
      consensusRef,
      mempoolRef,
      loggerFactory,
      timeouts,
      new SymbolicPureCrypto(),
      requestInspector,
    )(
      config,
      synchronizerProtocolVersion,
      MetricsContext.Empty,
      tracer,
    )
  }

  private def createOutputMetadataStore[E <: BaseIgnoringUnitTestEnv[E]] =
    new TestOutputMetadataStore[E]

  private def createEpochStore[E <: BaseIgnoringUnitTestEnv[E]] =
    new GenericInMemoryEpochStore[E] {

      override protected def createFuture[T](action: String)(value: () => Try[T]): () => T =
        () => value().getOrElse(fail())

      override def close(): Unit = ()
    }
}

object OutputModuleTest {

  private def defaultTestMembership(implicit synchronizerProtocolVersion: ProtocolVersion) =
    MembershipForTesting(BftNodeId("node1"))

  private class AccumulatingRequestInspector extends RequestInspector {
    // Ensure that `currentEpochCouldAlterOrderingTopology` accumulates correctly by processing
    //  more than one block and alternating the outcome starting from `true`.
    private var outcome = true

    override def mayChangeOrderingTopology(
        _request: OrderingRequest,
        _blockMetadata: BlockMetadata,
        _requestNumber: Int,
        _maxBytesToDecompress: MaxBytesToDecompress,
        _synchronizerLimits: SynchronizerLimits,
        _logger: TracedLogger,
        _traceContext: TraceContext,
        _hashOps: HashOps,
        _stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean,
    )(implicit _synchronizerProtocolVersion: ProtocolVersion): Boolean = {
      val result = outcome
      outcome = !outcome
      result
    }
  }

  class TestOutputMetadataStore[E <: BaseIgnoringUnitTestEnv[E]]
      extends GenericInMemoryOutputMetadataStore[E]
      with BaseTest {

    override protected def createFuture[T](action: String)(value: () => Try[T]): () => T =
      () => value().getOrElse(fail())

    override def close(): Unit = ()

    override protected def reportError(errorMessage: String)(implicit
        traceContext: TraceContext
    ): Unit = fail(errorMessage)
  }

  private class EnqueueingBlockSubscription(
      subscriptionBlocks: mutable.Queue[Traced[BlockFormat.Block]]
  ) extends EmptyBlockSubscription {

    override def receiveBlock(block: BlockFormat.Block)(implicit
        traceContext: TraceContext,
        metricsContext: MetricsContext,
    ): Unit =
      subscriptionBlocks.enqueue(Traced(block))
  }

  private class FakeOrderingTopologyProvider[E <: BaseIgnoringUnitTestEnv[E]](
      firstKnownAtAnswer: Option[Map[BftNodeId, TopologyActivationTime]] = None
  ) extends OrderingTopologyProvider[E] {

    override def getOrderingTopologyAt(
        activationTime: Option[TopologyActivationTime],
        checkPendingChanges: Boolean,
    )(implicit
        traceContext: TraceContext
    ): E#FutureUnlessShutdownT[Option[(OrderingTopology, CryptoProvider[E])]] =
      createFuture(None)

    override def getFirstKnownAt(activationTime: TopologyActivationTime)(implicit
        traceContext: TraceContext
    ): () => Option[Map[BftNodeId, TopologyActivationTime]] =
      createFuture(firstKnownAtAnswer)

    private def createFuture[A](a: A): E#FutureUnlessShutdownT[A] =
      () => a
  }

  private val aTag = BlockFormat.SendTag
  private val aTimestamp =
    CantonTimestamp.assertFromInstant(Instant.parse("2024-03-08T12:00:00.000Z"))
  private val anotherTimestamp =
    CantonTimestamp.assertFromInstant(Instant.parse("2024-03-08T12:01:00.000Z"))
  private val yetAnotherTimestamp =
    CantonTimestamp.assertFromInstant(Instant.parse("2024-03-08T12:02:00.000Z"))

  private val secondEpochNumber = EpochNumber(1L)
  private val thirdEpochNumber = EpochNumber(2L)

  private val secondBlockNumber = BlockNumber(1L)
  private val thirdBlockNumber = BlockNumber(2L)
  private val fourthBlockNumber = BlockNumber(3L)
  private val fifthBlockNumber = BlockNumber(4L)

  private def nodeTopologyInfo() =
    NodeTopologyInfo(
      keyIds = Set.empty
    )

  def anOrderedBlockForOutput(
      epochNumber: Long = EpochNumber.First,
      blockNumber: Long = BlockNumber.First,
      commitTimestamp: CantonTimestamp = aTimestamp,
      lastInEpoch: Boolean = false,
      orderingMode: OrderingMode = OrderingMode.Consensus,
      batchIds: Seq[BatchId] = Seq.empty,
      originalLeader: BftNodeId = BftNodeId.Empty,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): OrderedBlockForOutput =
    OrderedBlockForOutput(
      OrderedBlock(
        BlockMetadata(EpochNumber(epochNumber), BlockNumber(blockNumber)),
        batchRefs =
          batchIds.map(id => ProofOfAvailability(id, Seq.empty, EpochNumber(epochNumber))),
        CanonicalCommitSet(
          Set(
            Commit
              .create(
                BlockMetadata.mk(epochNumber = -1L /* whatever */, blockNumber - 1),
                viewNumber = ViewNumber.First,
                Hash
                  .digest(HashPurpose.BftOrderingPbftBlock, ByteString.EMPTY, HashAlgorithm.Sha256),
                commitTimestamp,
                from = BftNodeId.Empty,
              )
              .fakeSign
          )
        ),
      ),
      ViewNumber.First,
      originalLeader,
      lastInEpoch,
      orderingMode,
    )
}
