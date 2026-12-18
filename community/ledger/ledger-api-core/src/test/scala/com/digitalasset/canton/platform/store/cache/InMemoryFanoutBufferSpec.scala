// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.store.cache

import com.daml.ledger.api.v2.command_completion_service.CompletionStreamResponse
import com.daml.ledger.api.v2.completion.Completion
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.ledger.participant.state.ReassignmentInfo
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.store.OffsetGen.offset
import com.digitalasset.canton.platform.store.backend.common.UpdatePointwiseQueries.LookupKey
import com.digitalasset.canton.platform.store.cache.InMemoryFanoutBuffer.{Slice, UnorderedException}
import com.digitalasset.canton.platform.store.dao.events.OffsetRange
import com.digitalasset.canton.platform.store.interfaces.TransactionLogUpdate
import com.digitalasset.canton.protocol.{ReassignmentId, TestUpdateId, UpdateId}
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.daml.lf.data.Time
import com.google.protobuf.ByteString
import org.scalatest.Succeeded
import org.scalatest.compatible.Assertion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckDrivenPropertyChecks

import java.util.concurrent.Executors
import scala.collection.Searching.{Found, InsertionPoint}
import scala.collection.immutable
import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}

class InMemoryFanoutBufferSpec
    extends AnyWordSpec
    with Matchers
    with ScalaCheckDrivenPropertyChecks
    with BaseTest {
  private val offsetIdx = Vector(2, 4, 6, 8, 10)
  private val firstOffset = offset(1L)
  private val offsets = offsetIdx.map(i => offset(i.toLong))
  private val someSynchronizerId = SynchronizerId.tryFromString("some::synchronizer id")
  private val otherSynchronizerId = SynchronizerId.tryFromString("other::synchronizer id")
  private val recordTimes = Vector(
    Time.Timestamp.Epoch,
    makeRecordTime(10),
    makeRecordTime(5),
    makeRecordTime(15),
    makeRecordTime(20),
    makeRecordTime(25),
  )

  private val IdentityFilter: TransactionLogUpdate => Option[TransactionLogUpdate] =
    tracedUpdate => Some(tracedUpdate)

  private def makeRecordTime(micros: Int): Time.Timestamp =
    Time.Timestamp.Epoch.addMicros(micros.toLong)

  inside(offsets) { case Seq(offset1, offset2, offset3, offset4, offset5) =>
    val txAccepted1 = txAccepted(
      1L,
      offset1,
      recordTime = recordTimes(1),
      synchronizerId = someSynchronizerId.toProtoPrimitive,
    )
    val reassignmentAccepted2 = reassignmentAccepted(
      2L,
      offset2,
      recordTime = recordTimes(2),
      synchronizerId = otherSynchronizerId.toProtoPrimitive,
    )
    val txAccepted3 = txAccepted(
      3L,
      offset3,
      recordTime = recordTimes(3),
      synchronizerId = someSynchronizerId.toProtoPrimitive,
    )
    val topologyTxAccepted4 = topologyTxAccepted(
      4L,
      offset4,
      recordTime = recordTimes(4),
      synchronizerId = someSynchronizerId.toProtoPrimitive,
    )
    val bufferValues = Seq(txAccepted1, reassignmentAccepted2, txAccepted3, topologyTxAccepted4)
    val txAccepted5 = txAccepted(
      5L,
      offset5,
      recordTime = recordTimes(5),
      synchronizerId = someSynchronizerId.toProtoPrimitive,
    )
    val bufferElements = offsets.zip(bufferValues)
    val LastOffset = offset4

    inside(bufferElements) { case Seq(entry1, entry2, entry3, entry4) =>
      "push" when {
        "max buffer size reached" should {
          "drop oldest" in withBuffer(3) { buffer =>
            // Assert data structure sizes
            buffer._bufferLog.size shouldBe 3
            buffer._lookupMap.size shouldBe 3
            buffer.slice(
              range = OffsetRange(firstOffset, LastOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(
                fromImfo = Vector(entry2, entry3, entry4),
                offsetRange = OffsetRange(offset2, offset4),
              )
            )

            // Assert that all the entries are visible by lookup
            verifyLookupPresent(buffer, reassignmentAccepted2, txAccepted3, topologyTxAccepted4)

            buffer.push(txAccepted5)
            // Assert data structure sizes respect their limits after pushing a new element
            buffer._bufferLog.size shouldBe 3
            buffer._lookupMap.size shouldBe 3

            buffer.slice(
              range = OffsetRange(firstOffset, offset5),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(
                fromImfo = Vector(entry3, entry4, offset5 -> txAccepted5),
                offsetRange = OffsetRange(offset3, offset5),
              )
            )

            // Assert that the new entry is visible by lookup
            verifyLookupPresent(buffer, txAccepted5)
            // Assert oldest entry is evicted
            verifyLookupAbsent(buffer, reassignmentAccepted2)
          }
        }

        "element with smaller offset added" should {
          "throw" in withBuffer(3) { buffer =>
            intercept[UnorderedException[Int]] {
              buffer.push(txAccepted1)
            }.getMessage shouldBe s"Elements appended to the buffer should have strictly increasing offsets: $offset4 vs $offset1"
          }
        }

        "element with equal offset added" should {
          "throw" in withBuffer(3) { buffer =>
            intercept[UnorderedException[Int]] {
              buffer.push(topologyTxAccepted4)
            }.getMessage shouldBe s"Elements appended to the buffer should have strictly increasing offsets: $offset4 vs $offset4"
          }
        }

        "maxBufferSize is 0" should {
          "not enqueue the update" in withBuffer(0) { buffer =>
            buffer.push(txAccepted5)
            buffer.slice(
              range = OffsetRange(firstOffset, offset5),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe None
            buffer._bufferLog shouldBe empty
          }
        }

        "maxBufferSize is -1" should {
          "not enqueue the update" in withBuffer(-1) { buffer =>
            buffer.push(txAccepted5)
            buffer.slice(
              range = OffsetRange(firstOffset, offset5),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe None
            buffer._bufferLog shouldBe empty
          }
        }

        s"does not update the lookupMap with ${TransactionLogUpdate.TransactionRejected.getClass.getSimpleName}" in withBuffer(
          4
        ) { buffer =>
          // Assert that all the entries are visible by lookup
          verifyLookupPresent(
            buffer,
            txAccepted1,
            reassignmentAccepted2,
            txAccepted3,
            topologyTxAccepted4,
          )

          // Enqueue a rejected transaction
          buffer.push(
            txRejected(
              5L,
              offset5,
              recordTime = makeRecordTime(30),
              synchronizerId = someSynchronizerId.toProtoPrimitive,
            )
          )

          // Assert the last element is evicted on full buffer
          verifyLookupAbsent(buffer, txAccepted1)

          // Assert that the buffer does not include the rejected transaction
          buffer._lookupMap should contain theSameElementsAs Map(
            reassignmentAccepted2.updateId -> reassignmentAccepted2,
            txAccepted3.updateId -> txAccepted3,
            topologyTxAccepted4.updateId -> topologyTxAccepted4,
          )
        }
      }

      "slice2 with descending order = false and limit=None" should {
        "called after push from a different thread" should {
          "always see the most recent updates" in withBuffer(
            1000,
            Vector.empty,
            maxFetchSize = 1000,
          ) { buffer =>
            (0 until 1000).foreach { idx =>
              val updateOffset = offset(idx.toLong)
              buffer.push(
                txAccepted(
                  idx.toLong,
                  updateOffset,
                  recordTime = makeRecordTime(30 + idx * 10),
                  synchronizerId = someSynchronizerId.toProtoPrimitive,
                )
              )
            } // fill buffer to max size

            val pushExecutor, sliceExecutor =
              ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(1))

            (0 until 1000).foreach { idx =>
              val expected = ((idx + 901) to (1000 + idx)).map { idx =>
                val updateOffset = offset(idx.toLong)
                updateOffset -> txAccepted(
                  idx.toLong,
                  updateOffset,
                  recordTime = makeRecordTime(30 + idx * 10),
                  synchronizerId = someSynchronizerId.toProtoPrimitive,
                )
              }

              implicit val ec: ExecutionContextExecutorService = pushExecutor

              Await.result(
                // Simulate different thread accesses for push/slice
                awaitable = {
                  val lastInsertedIdx = (1000 + idx).toLong
                  val updateOffset = offset(lastInsertedIdx)
                  for {
                    _ <- Future(
                      buffer.push(
                        txAccepted(
                          lastInsertedIdx,
                          updateOffset,
                          recordTime = makeRecordTime(30 + (1000 + idx) * 10),
                          synchronizerId = someSynchronizerId.toProtoPrimitive,
                        )
                      )
                    )(
                      pushExecutor
                    )
                    _ <- Future(
                      buffer.slice(
                        range = OffsetRange(offset((901 + idx).toLong), offset(lastInsertedIdx)),
                        filter = IdentityFilter,
                        limit = None,
                        reverseOrder = false,
                      )
                    )(
                      sliceExecutor
                    )
                      .map(_.value.fromImfo should contain theSameElementsInOrderAs expected)(
                        sliceExecutor
                      )
                  } yield Succeeded
                },
                atMost = 1.seconds,
              )
            }
            Succeeded
          }
        }

        "return None when the buffer is empty" in withBuffer(elems = Vector.empty) { buffer =>
          buffer.slice(
            range = OffsetRange(firstOffset, offset4),
            filter = IdentityFilter,
            limit = None,
            reverseOrder = false,
          ) shouldBe None
        }

        "return None when the requested range is entirely before the buffer start" in withBuffer() {
          buffer =>
            buffer.slice(
              range = OffsetRange(firstOffset, firstOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe None
        }

        "clip the offset range to the buffered portion when the range starts before the buffer" in withBuffer() {
          buffer =>
            buffer.slice(
              range = OffsetRange(firstOffset, offset4),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(
                fromImfo = Vector(entry1, entry2, entry3, entry4),
                offsetRange = OffsetRange(offset1, offset4),
              )
            )
        }

        "return an empty slice when the filter excludes all entries" in withBuffer() { buffer =>
          buffer.slice(
            range = OffsetRange(offset2, offset4),
            filter = _ => None,
            limit = None,
            reverseOrder = false,
          ) shouldBe Some(
            Slice(
              fromImfo = Vector.empty,
              offsetRange = OffsetRange(offset2, offset4),
            )
          )
        }

        "return an empty slice with proper offsetRange when the filter excludes all entries and range starts before buffer" in withBuffer(
          maxBufferSize = 2
        ) { buffer =>
          buffer.slice(
            range = OffsetRange(offset2, offset4),
            filter = _ => None,
            limit = None,
            reverseOrder = false,
          ) shouldBe Some(
            Slice(
              fromImfo = Vector.empty,
              offsetRange = OffsetRange(offset3, offset4),
            )
          )
        }
      }

      "slice2 with limit=None and descendingOrder=true" should {
        "return two last elements when called with buffer range" in withBuffer(maxFetchSize = 2) {
          buffer =>
            buffer.slice(
              range = OffsetRange(offset2, offset4),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = true,
            ) shouldBe Some(
              Slice(
                fromImfo = Vector(entry4, entry3),
                offsetRange = OffsetRange(offset2.increment, offset4),
              )
            )
        }

        "return overlapping single element if requested range has single point overlap with a buffer" in withBuffer() {
          buffer =>
            buffer.slice(
              range = OffsetRange(Offset.firstOffset, offset1),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = true,
            ) shouldBe Some(
              Slice(fromImfo = Vector(entry1), offsetRange = OffsetRange(offset1, offset1))
            )
        }

        "return None when the requested range is entirely before the buffer start" in withBuffer() {
          buffer =>
            buffer.slice(
              range = OffsetRange(firstOffset, firstOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = true,
            ) shouldBe None
        }

        "clip the offset range to the buffered portion when the range starts before the buffer" in withBuffer() {
          buffer =>
            buffer.slice(
              range = OffsetRange(firstOffset, offset4),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = true,
            ) shouldBe Some(
              Slice(
                fromImfo = Vector(entry4, entry3, entry2, entry1),
                offsetRange = OffsetRange(offset1, offset4),
              )
            )
        }

        "return an empty slice when the filter excludes all entries" in withBuffer() { buffer =>
          buffer.slice(
            range = OffsetRange(offset2, offset4),
            filter = _ => None,
            limit = None,
            reverseOrder = true,
          ) shouldBe Some(
            Slice(
              fromImfo = Vector.empty,
              offsetRange = OffsetRange(offset2, offset4),
            )
          )
        }

        "return an empty slice with proper offsetRange when the filter excludes all entries and range starts before buffer" in withBuffer(
          maxBufferSize = 2
        ) { buffer =>
          buffer.slice(
            range = OffsetRange(offset2, offset4),
            filter = _ => None,
            limit = None,
            reverseOrder = true,
          ) shouldBe Some(
            Slice(
              fromImfo = Vector.empty,
              offsetRange = OffsetRange(offset3, offset4),
            )
          )
        }
      }

      "prune" when {
        "element found" should {
          "prune inclusive" in withBuffer() { buffer =>
            verifyLookupPresent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )

            buffer.prune(offset3)

            buffer.slice(
              range = OffsetRange(firstOffset, LastOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(
                fromImfo = bufferElements.drop(3),
                offsetRange = OffsetRange(offset4, offset4),
              )
            )

            verifyLookupAbsent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
            )
            verifyLookupPresent(buffer, topologyTxAccepted4)
          }
        }

        "element not present" should {
          "prune inclusive" in withBuffer() { buffer =>
            verifyLookupPresent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )

            buffer.prune(offset(6))
            buffer.slice(
              range = OffsetRange(firstOffset, LastOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(
                fromImfo = bufferElements.drop(3),
                offsetRange = OffsetRange(offset4, offset4),
              )
            )
            verifyLookupAbsent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
            )
            verifyLookupPresent(buffer, topologyTxAccepted4)
          }
        }

        "element before series" should {
          "not prune" in withBuffer() { buffer =>
            verifyLookupPresent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )

            buffer.prune(offset(1))
            buffer.slice(
              range = OffsetRange(firstOffset, LastOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe Some(
              Slice(fromImfo = bufferElements, offsetRange = OffsetRange(offset1, offset4))
            )

            verifyLookupPresent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )
          }
        }

        "element after series" should {
          "prune all" in withBuffer() { buffer =>
            verifyLookupPresent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )

            buffer.prune(offset5)
            buffer.slice(
              range = OffsetRange(firstOffset, LastOffset),
              filter = IdentityFilter,
              limit = None,
              reverseOrder = false,
            ) shouldBe None

            verifyLookupAbsent(
              buffer,
              txAccepted1,
              reassignmentAccepted2,
              txAccepted3,
              topologyTxAccepted4,
            )
          }
        }

        "one element in buffer" should {
          "prune all" in withBuffer(
            1,
            Vector(offset(1) -> reassignmentAccepted2.copy(offset = offset(1))),
          ) { buffer =>
            verifyLookupPresent(
              buffer,
              reassignmentAccepted2.copy(offset = offset(1)),
            )

            buffer.prune(offset(1))
            buffer.slice(
              OffsetRange(startInclusive = firstOffset, endInclusive = offset(1)),
              IdentityFilter,
              None,
              reverseOrder = false,
            ) shouldBe None

            verifyLookupAbsent(buffer, reassignmentAccepted2)
          }
        }
      }

      "flush" should {
        "remove all entries from the buffer" in withBuffer(3) { buffer =>
          verifyLookupPresent(
            buffer,
            reassignmentAccepted2,
            txAccepted3,
            topologyTxAccepted4,
          )

          buffer.slice(
            range = OffsetRange(firstOffset, LastOffset),
            filter = IdentityFilter,
            limit = None,
            reverseOrder = false,
          ) shouldBe Some(
            Slice(
              fromImfo = Vector(entry2, entry3, entry4),
              offsetRange = OffsetRange(offset2, offset4),
            )
          )

          buffer.flush()

          buffer._bufferLog shouldBe empty
          buffer._lookupMap shouldBe empty
          buffer.slice(
            range = OffsetRange(firstOffset, LastOffset),
            filter = IdentityFilter,
            limit = None,
            reverseOrder = false,
          ) shouldBe None
          verifyLookupAbsent(
            buffer,
            reassignmentAccepted2,
            txAccepted3,
            topologyTxAccepted4,
          )
        }
      }

      "hash-based lookup" should {
        "find a transaction by its hash" in {
          val hash = mkHash("hash-1")
          val txWithHash = txAccepted(
            10L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(10, Vector(offset(20L) -> txWithHash)) { buffer =>
            buffer.lookup(LookupKey.ByHash(hash.unwrap)) shouldBe Some(txWithHash)
          }
        }

        "return None for a hash that is not in the buffer" in {
          val txWithHash = txAccepted(
            10L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(mkHash("hash-2")),
          )
          withBuffer(10, Vector(offset(20L) -> txWithHash)) { buffer =>
            buffer.lookup(
              LookupKey.ByHash(mkHash("nonexistent").unwrap)
            ) shouldBe None
          }
        }

        "evict hash from hash map when entry is dropped" in {
          val hash = mkHash("hash-3")
          val txWithHash = txAccepted(
            10L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(
            2,
            Vector(
              offset(20L) -> txWithHash,
              offset(21L) -> txAccepted(
                11L,
                offset(21L),
                recordTime = makeRecordTime(40),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              ),
              offset(22L) -> txAccepted(
                12L,
                offset(22L),
                recordTime = makeRecordTime(50),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              ),
            ),
          ) { buffer =>
            buffer.lookup(LookupKey.ByHash(hash.unwrap)) shouldBe None
          }
        }

        "clear hash map on flush" in {
          val hash = mkHash("hash-4")
          val txWithHash = txAccepted(
            10L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(10, Vector(offset(20L) -> txWithHash)) { buffer =>
            buffer.flush()
            buffer.lookup(LookupKey.ByHash(hash.unwrap)) shouldBe None
            buffer._acceptedByHash shouldBe empty
          }
        }

        "not add entries without hash to hash map" in {
          withBuffer(
            10,
            Vector(
              offset(20L) -> txAccepted(
                10L,
                offset(20L),
                recordTime = makeRecordTime(30),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              )
            ),
          ) { buffer =>
            buffer._acceptedByHash shouldBe empty
          }
        }
      }

      "rejection indexing" should {
        "index a rejection with hash in _rejectionsByHash" in {
          val hash = mkHash("rej-hash-1")
          val rejected = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(10, Vector(offset(20L) -> rejected)) { buffer =>
            buffer._rejectionsByHash(hash.unwrap) shouldBe Vector(rejected)
          }
        }

        "not index a rejection without hash" in {
          val rejected = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
          )
          withBuffer(10, Vector(offset(20L) -> rejected)) { buffer =>
            buffer._rejectionsByHash shouldBe empty
          }
        }

        "store multiple rejections for the same hash newest-first" in {
          val hash = mkHash("rej-hash-2")
          val rejected1 = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          val rejected2 = txRejected(
            6L,
            offset(21L),
            recordTime = makeRecordTime(35),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          val rejected3 = txRejected(
            7L,
            offset(22L),
            recordTime = makeRecordTime(40),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(
            10,
            Vector(
              offset(20L) -> rejected1,
              offset(21L) -> rejected2,
              offset(22L) -> rejected3,
            ),
          ) { buffer =>
            buffer._rejectionsByHash(hash.unwrap) shouldBe Vector(
              rejected3,
              rejected2,
              rejected1,
            )
          }
        }

        "evict oldest rejection from vector on drop" in {
          val hash = mkHash("rej-hash-3")
          val rejected1 = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(20),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          val rejected2 = txRejected(
            6L,
            offset(21L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(
            2,
            Vector(
              offset(20L) -> rejected1,
              offset(21L) -> rejected2,
              offset(22L) -> txAccepted(
                7L,
                offset(22L),
                recordTime = makeRecordTime(40),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              ),
            ),
          ) { buffer =>
            // rejected1 should have been evicted (buffer size 2; 3 entries pushed)
            buffer._rejectionsByHash(hash.unwrap) shouldBe Vector(rejected2)
          }
        }

        "remove hash key when last rejection is evicted" in {
          val hash = mkHash("rej-hash-4")
          val rejected1 = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(
            2,
            Vector(
              offset(20L) -> rejected1,
              offset(21L) -> txAccepted(
                6L,
                offset(21L),
                recordTime = makeRecordTime(40),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              ),
              offset(22L) -> txAccepted(
                7L,
                offset(22L),
                recordTime = makeRecordTime(50),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
              ),
            ),
          ) { buffer =>
            buffer._rejectionsByHash should not contain key(hash.unwrap)
          }
        }

        "lookupCompletionsByHash returns both accepted and rejections" in {
          val hash = mkHash("rej-hash-5")
          val accepted = txAccepted(
            5L,
            offset(20L),
            recordTime = makeRecordTime(20),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            hash = Some(hash),
          )
          val rejected = txRejected(
            6L,
            offset(21L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            hash = Some(hash),
          )
          withBuffer(
            10,
            Vector(
              offset(20L) -> accepted,
              offset(21L) -> rejected,
            ),
          ) { buffer =>
            val (acc, rejs) = buffer.lookupCompletionsByHash(hash.unwrap)
            acc shouldBe Some(accepted)
            rejs shouldBe Vector(rejected)
          }
        }

        "lookupCompletionsByHash returns empty for unknown hash" in {
          withBuffer(
            10,
            Vector(
              offset(20L) -> txAccepted(
                5L,
                offset(20L),
                recordTime = makeRecordTime(30),
                synchronizerId = someSynchronizerId.toProtoPrimitive,
                Some(mkHash("known")),
              )
            ),
          ) { buffer =>
            val (acc, rejs) = buffer.lookupCompletionsByHash(mkHash("unknown").unwrap)
            acc shouldBe None
            rejs shouldBe empty
          }
        }

        "flush clears _rejectionsByHash" in {
          val hash = mkHash("rej-hash-6")
          val rejected = txRejected(
            5L,
            offset(20L),
            recordTime = makeRecordTime(30),
            synchronizerId = someSynchronizerId.toProtoPrimitive,
            Some(hash),
          )
          withBuffer(10, Vector(offset(20L) -> rejected)) { buffer =>
            buffer.flush()
            buffer._rejectionsByHash shouldBe empty
          }
        }
      }

      "indexAfter" should {
        "yield the index gt the searched entry" in {
          InMemoryFanoutBuffer.indexAfter(InsertionPoint(3)) shouldBe 3
          InMemoryFanoutBuffer.indexAfter(Found(3)) shouldBe 4
        }
      }
    }

    inside(bufferElements) { case Seq(entry1, entry2, entry3, entry4) =>
      "record time to synchronizer lookup" when {
        "adding new elements" should {
          "remove entries from the synchronizer map when all elements are removed from the buffer" in {
            withBuffer(maxBufferSize = 2) { buffer =>
              buffer._synchronizerRecordTimes.keySet should equal(
                Set(someSynchronizerId.toProtoPrimitive)
              )
              buffer.lookupLastOffsetBeforeOrFirstAtRecordTime(
                otherSynchronizerId.toProtoPrimitive,
                recordTimes(2),
              ) shouldBe empty
            }
          }

          "remove old entries from the synchronizer map when elements are removed from the buffer" in {
            withBuffer(maxBufferSize = 2) { buffer =>
              buffer._synchronizerRecordTimes(someSynchronizerId.toProtoPrimitive) shouldBe (Vector(
                entry3._2,
                entry4._2,
              ))
              buffer.lookupLastOffsetBeforeOrFirstAtRecordTime(
                someSynchronizerId.toProtoPrimitive,
                recordTimes(2),
              ) shouldBe empty
              buffer.lookupLastOffsetBeforeOrFirstAtRecordTime(
                someSynchronizerId.toProtoPrimitive,
                recordTimes(3),
              ) shouldBe empty
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  someSynchronizerId.toProtoPrimitive,
                  recordTimes(4),
                )
                .value shouldBe (entry4._2)
            }
          }

        }

        "pruning" should {
          "remove elements from synchronizer record time map" in {
            withBuffer() { buffer =>
              buffer.prune(offset3)
              buffer._synchronizerRecordTimes.keySet should equal(
                Set(someSynchronizerId.toProtoPrimitive)
              )
              buffer._synchronizerRecordTimes(someSynchronizerId.toProtoPrimitive) shouldBe (Vector(
                entry4._2
              ))
            }
          }
        }

        "asked about the first matching offset in the buffer" should {
          "return None" in {
            withBuffer() { buffer =>
              buffer.lookupLastOffsetBeforeOrFirstAtRecordTime(
                someSynchronizerId.toProtoPrimitive,
                recordTimes(1),
              ) shouldBe None
              buffer.lookupLastOffsetBeforeOrFirstAtRecordTime(
                otherSynchronizerId.toProtoPrimitive,
                recordTimes(2),
              ) shouldBe None
            }
          }
        }

        "asked about the record time not in the buffer" should {
          "return the value for the time less than requested" in {
            withBuffer() { buffer =>
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  someSynchronizerId.toProtoPrimitive,
                  recordTimes(4).addMicros(10),
                )
                .value
                .offset shouldBe offset4
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  otherSynchronizerId.toProtoPrimitive,
                  recordTimes(3),
                )
                .value
                .offset shouldBe offset2
            }
          }
        }

        "asked about the record time that is not the first one for the synchronizer in the buffer" should {
          "return the value for this time point" in {
            withBuffer() { buffer =>
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  someSynchronizerId.toProtoPrimitive,
                  recordTimes(3),
                )
                .value
                .offset shouldBe offset3
            }
          }
        }

        "adding several updates with the same record time" should {
          val elements = Vector(
            offset(19L) -> txAccepted(
              19,
              offset(19L),
              makeRecordTime(5),
              someSynchronizerId.toProtoPrimitive,
            ),
            offset(20L) -> txAccepted(
              20,
              offset(20L),
              makeRecordTime(10),
              someSynchronizerId.toProtoPrimitive,
            ),
            offset(21L) -> txAccepted(
              21,
              offset(21L),
              makeRecordTime(10),
              someSynchronizerId.toProtoPrimitive,
            ),
            offset(22L) -> topologyTxAccepted(
              22,
              offset(22L),
              makeRecordTime(10),
              someSynchronizerId.toProtoPrimitive,
            ),
          )
          "put the updates in the same order in the map" in {
            withBuffer(elems = elements) { buffer =>
              buffer
                ._synchronizerRecordTimes(someSynchronizerId.toProtoPrimitive) shouldBe (elements
                .map(_._2)
                .toVector)
            }
          }
          "prune vector elements from synchronizer record time offset map" in {
            withBuffer(elems = elements) { buffer =>
              buffer.prune(offset(21L))

              buffer
                ._synchronizerRecordTimes(someSynchronizerId.toProtoPrimitive) shouldBe (Vector(
                elements(3)._2
              ))
            }
          }

          "return the first element of the vector on record time for this time" in {
            withBuffer(elems = elements) { buffer =>
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  someSynchronizerId.toProtoPrimitive,
                  makeRecordTime(10),
                )
                .value
                .offset shouldBe offset(20L)
            }
          }

          "return the last element of the vector on record time for time after" in {
            withBuffer(elems = elements) { buffer =>
              buffer
                .lookupLastOffsetBeforeOrFirstAtRecordTime(
                  someSynchronizerId.toProtoPrimitive,
                  makeRecordTime(20),
                )
                .value
                .offset shouldBe offset(22L)
            }
          }
        }
      }
    }

    def withBuffer(
        maxBufferSize: Int = 5,
        elems: immutable.Vector[(Offset, TransactionLogUpdate)] = bufferElements,
        maxFetchSize: Int = 10,
    )(test: InMemoryFanoutBuffer => Assertion): Assertion = {
      val buffer = new InMemoryFanoutBuffer(
        maxBufferSize,
        LedgerApiServerMetrics.ForTesting,
        maxBufferedChunkSize = maxFetchSize,
        loggerFactory = loggerFactory,
      )
      elems.foreach { case (_, event) => buffer.push(event) }
      test(buffer)
    }
  }

  private def mkHash(input: String): Hash =
    Hash.digest(
      HashPurpose.PreparedSubmission,
      ByteString.copyFromUtf8(input),
      HashAlgorithm.Sha256,
    )

  private def txAccepted(
      idx: Long,
      offset: Offset,
      recordTime: Time.Timestamp,
      synchronizerId: String,
      hash: Option[Hash] = None,
  ) =
    TransactionLogUpdate.TransactionAccepted(
      updateId = TestUpdateId(s"tx-$idx").toHexString,
      workflowId = s"workflow-$idx",
      effectiveAt = Time.Timestamp.Epoch,
      offset = offset,
      events = Vector.empty,
      completionStreamResponseO = None,
      commandId = "",
      synchronizerId = synchronizerId,
      recordTime = recordTime,
      transactionHash = hash,
    )

  private def txRejected(
      idx: Long,
      offset: Offset,
      recordTime: Time.Timestamp,
      synchronizerId: String,
      hash: Option[Hash] = None,
  ) =
    TransactionLogUpdate.TransactionRejected(
      offset = offset,
      completionStreamResponse = CompletionStreamResponse.defaultInstance.withCompletion(
        Completion.defaultInstance.copy(
          actAs = Seq(s"submitter-$idx"),
          transactionHash = hash.map(_.unwrap),
        )
      ),
      synchronizerId = synchronizerId,
      recordTime = recordTime,
    )

  private def reassignmentAccepted(
      idx: Long,
      offset: Offset,
      recordTime: Time.Timestamp,
      synchronizerId: String,
  ) =
    TransactionLogUpdate.ReassignmentAccepted(
      updateId = TestUpdateId(s"reassignment-$idx").toHexString,
      workflowId = s"workflow-$idx",
      offset = offset,
      completionStreamResponseO = None,
      commandId = "",
      recordTime = recordTime,
      reassignmentInfo = ReassignmentInfo(
        sourceSynchronizer = ReassignmentTag.Source(someSynchronizerId),
        targetSynchronizer = ReassignmentTag.Target(someSynchronizerId),
        submitter = None,
        reassignmentId = ReassignmentId.tryCreate("0001"),
        unassignmentRecordTime = CantonTimestamp.Epoch,
        isReassigningParticipant = false,
      ),
      reassignments = null,
      synchronizerId = synchronizerId,
    )

  private def topologyTxAccepted(
      idx: Long,
      offset: Offset,
      recordTime: Time.Timestamp,
      synchronizerId: String,
  ) =
    TransactionLogUpdate.TopologyTransactionEffective(
      updateId = TestUpdateId(s"topology-tx-$idx").toHexString,
      offset = offset,
      effectiveTime = recordTime,
      synchronizerId = synchronizerId,
      events = Vector.empty,
      synchronizerParametersState = None,
    )

  private def verifyLookupPresent(
      buffer: InMemoryFanoutBuffer,
      txs: TransactionLogUpdate*
  ): Assertion =
    txs.foldLeft(succeed) {
      case (Succeeded, tx) =>
        buffer.lookup(
          LookupKey.ByUpdateId(getUpdateId(tx))
        ) shouldBe Some(tx)
        buffer.lookup(LookupKey.ByOffset(tx.offset)) shouldBe Some(tx)
      case (failed, _) => failed
    }

  private def verifyLookupAbsent(
      buffer: InMemoryFanoutBuffer,
      txs: TransactionLogUpdate*
  ): Assertion =
    txs.foldLeft(succeed) {
      case (Succeeded, tx) =>
        buffer.lookup(
          LookupKey.ByUpdateId(getUpdateId(tx))
        ) shouldBe None
        buffer.lookup(LookupKey.ByOffset(tx.offset)) shouldBe None
      case (failed, _) => failed
    }

  private def getUpdateId(tx: TransactionLogUpdate): UpdateId = {
    val updateStr = tx match {
      case txAccepted: TransactionLogUpdate.TransactionAccepted => txAccepted.updateId
      case _: TransactionLogUpdate.TransactionRejected =>
        throw new RuntimeException("did not expect a TransactionRejected")
      case reassignment: TransactionLogUpdate.ReassignmentAccepted => reassignment.updateId
      case topologyTransaction: TransactionLogUpdate.TopologyTransactionEffective =>
        topologyTransaction.updateId
      case _: TransactionLogUpdate.ReceivedAcsCommitment =>
        throw new RuntimeException("did not expect a ReceivedAcsCommitment")
      case participantEventUpdate: TransactionLogUpdate.ParticipantEventUpdate =>
        participantEventUpdate.update.updateId.toHexString
    }
    UpdateId.fromLedgerString(updateStr).valueOrFail("invalid update id")
  }

}
