// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data

import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.PekkoEnv
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore.BatchIdAndEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.BatchId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec

trait AvailabilityStoreTest extends AsyncWordSpec with BftSequencerBaseTest {
  private val request1 = Traced(
    OrderingRequest(BlockFormat.SendTag, messageId = "mid1", ByteString.copyFromUtf8("payload1"))
  )
  private val request2 = Traced(
    OrderingRequest(BlockFormat.SendTag, messageId = "mid2", ByteString.copyFromUtf8("payload2"))
  )
  private val request3 = Traced(
    OrderingRequest(BlockFormat.SendTag, messageId = "mid3", ByteString.copyFromUtf8("payload3"))
  )

  private val batch1Epoch = EpochNumber.First
  private val batch1 = OrderingRequestBatch.create(Seq(request1, request3), batch1Epoch)
  private val batch1Id = BatchId.from(batch1, logger)(implicitly, TraceContext.empty)
  private val batch2Epoch = EpochNumber(1L)
  private val batch2 = OrderingRequestBatch.create(Seq(request2, request3), batch2Epoch)
  private val batch2Id = BatchId.from(batch2, logger)(implicitly, TraceContext.empty)
  private val batchEmptyEpoch = EpochNumber(2L)
  private val batchEmpty = OrderingRequestBatch.create(Seq(), batchEmptyEpoch)
  private val batchEmptyId = BatchId.from(batchEmpty, logger)(implicitly, TraceContext.empty)

  private val missingBatchId1 = BatchId.createForTesting("A missing batchId")

  /** @param reopenStore
    *   returns a store backed by the same persistence as the given one but without its in-memory
    *   state (e.g. caches), so that reads exercise deserialization.
    */
  private[bftordering] def availabilityStore(
      createStore: () => AvailabilityStore[PekkoEnv],
      reopenStore: AvailabilityStore[PekkoEnv] => AvailabilityStore[PekkoEnv] = identity,
      protocolVersion: ProtocolVersion,
  ): Unit = {
    s"fail retrieve non-inserted batchId in protocol version $protocolVersion" in {
      val store = createStore()
      for {
        fetchedBatch <- store.fetchBatches(
          Seq(BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First))
        )
      } yield {
        fetchedBatch shouldBe AvailabilityStore.MissingBatches(
          Set(BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First))
        )
      }
    }

    s"create and retrieve batches in protocol version $protocolVersion" in {
      val store = createStore()

      for {
        _ <- store.addBatch(batch1Id, batch1)
        fetchedBatch <- store.fetchBatches(Seq(BatchIdAndEpochNumber(batch1Id, batch1Epoch)))
      } yield {
        fetchedBatch shouldBe AvailabilityStore.AllBatches(
          Seq(batch1Id -> batch1)
        )
      }
    }

    s"create and retrieve empty batches in protocol version $protocolVersion" in {
      val store = createStore()

      for {
        _ <- store.addBatch(batchEmptyId, batchEmpty)
        fetchedBatch <- store.fetchBatches(
          Seq(BatchIdAndEpochNumber(batchEmptyId, batchEmptyEpoch))
        )
      } yield {
        fetchedBatch shouldBe AvailabilityStore.AllBatches(
          Seq(batchEmptyId -> batchEmpty)
        )
      }
    }

    // For DB-based stores, the test creates a new store for fetching the batches to ensure that
    // the batches are read from the database and deserialized, instead of being returned from
    // the in-memory cache
    s"retrieve batches from a reopened store in protocol version $protocolVersion" in {
      val store = createStore()

      for {
        _ <- store.addBatch(batch1Id, batch1)
        _ <- store.addBatch(batch2Id, batch2)
        _ <- store.addBatch(batchEmptyId, batchEmpty)
        fetchedBatches <- reopenStore(store).fetchBatches(
          Seq(
            BatchIdAndEpochNumber(batch1Id, batch1Epoch),
            BatchIdAndEpochNumber(batch2Id, batch2Epoch),
            BatchIdAndEpochNumber(batchEmptyId, batchEmptyEpoch),
          )
        )
      } yield {
        fetchedBatches shouldBe AvailabilityStore.AllBatches(
          Seq(
            batch1Id -> batch1,
            batch2Id -> batch2,
            batchEmptyId -> batchEmpty,
          )
        )
      }
    }

    s"fetch empty set of batches in protocol version $protocolVersion" in {
      val store = createStore()

      for {
        fetchedBatches <- store.fetchBatches(Seq.empty)
      } yield fetchedBatches shouldBe AvailabilityStore.AllBatches(Seq.empty)
    }

    "fetch several batches" should {
      s"return AllBatches if all are in store in protocol version $protocolVersion" in {
        val store = createStore()

        for {
          _ <- store.addBatch(batch1Id, batch1)
          _ <- store.addBatch(batch2Id, batch2)
          _ <- store.addBatch(batchEmptyId, batchEmpty)
          batches <- store.fetchBatches(
            Seq(
              BatchIdAndEpochNumber(batch1Id, batch1Epoch),
              BatchIdAndEpochNumber(batchEmptyId, batchEmptyEpoch),
              BatchIdAndEpochNumber(batch2Id, batch2Epoch),
            )
          )
        } yield {
          batches shouldBe AvailabilityStore.AllBatches(
            Seq(
              batch1Id -> batch1,
              batchEmptyId -> batchEmpty,
              batch2Id -> batch2,
            )
          )
        }
      }

      s"return MissingBatches if some batches are missing in protocol version $protocolVersion" in {
        val store = createStore()

        for {
          _ <- store.addBatch(batch1Id, batch1)
          _ <- store.addBatch(batchEmptyId, batchEmpty)
          batches <- store.fetchBatches(
            Seq(
              BatchIdAndEpochNumber(batch1Id, batch1Epoch),
              BatchIdAndEpochNumber(batchEmptyId, batchEmptyEpoch),
              BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First),
            )
          )
        } yield {
          batches shouldBe AvailabilityStore.MissingBatches(
            Set(BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First))
          )
        }
      }

      s"can handle duplicate batch IDs in protocol version $protocolVersion" in {
        val store = createStore()

        for {
          _ <- store.addBatch(batch1Id, batch1)
          batches <- store.fetchBatches(
            Seq(
              BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First),
              BatchIdAndEpochNumber(batch1Id, batch1Epoch),
              BatchIdAndEpochNumber(batch1Id, batch1Epoch),
            )
          )
        } yield {
          batches shouldBe AvailabilityStore.MissingBatches(
            Set(BatchIdAndEpochNumber(missingBatchId1, EpochNumber.First))
          )
        }
      }

      s"addBatch twice keeps first one in protocol version $protocolVersion" in {
        val store = createStore()

        for {
          _ <- store.addBatch(batch1Id, batch1)
          _ <- store.addBatch(batch1Id, batch2)
          batches <- store.fetchBatches(Seq(BatchIdAndEpochNumber(batch1Id, batch2Epoch)))
        } yield {
          batches shouldBe AvailabilityStore.AllBatches(
            Seq(batch1Id -> batch1)
          )
        }
      }

      s"prune batches in protocol version $protocolVersion" in {
        val store = createStore()

        val batch1 = OrderingRequestBatch.create(Seq(request1), EpochNumber.First)
        val batch1Id = BatchId.from(batch1, logger)(implicitly, TraceContext.empty)

        val batch2 = OrderingRequestBatch.create(Seq(request1), EpochNumber(1L))
        val batch2Id = BatchId.from(batch2, logger)(implicitly, TraceContext.empty)

        val batch3 = OrderingRequestBatch.create(Seq(request1), EpochNumber(2L))
        val batch3Id = BatchId.from(batch3, logger)(implicitly, TraceContext.empty)

        for {
          _ <- store.addBatch(batch1Id, batch1)
          _ <- store.addBatch(batch2Id, batch2)
          _ <- store.addBatch(batch3Id, batch3)

          numberOfRecords <- store.loadNumberOfRecords

          _ = numberOfRecords.batches shouldBe (3)

          _ <- store.prune(EpochNumber(2L))

          numberOfRecordsAfterPruning <- store.loadNumberOfRecords

        } yield numberOfRecordsAfterPruning.batches shouldBe (1)
      }
    }
  }
}
