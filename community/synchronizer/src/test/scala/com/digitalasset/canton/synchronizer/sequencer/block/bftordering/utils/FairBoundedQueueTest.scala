// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.{
  BudgetProvider,
  EnqueueResult,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget.ReserveResult
import com.digitalasset.canton.util.collection.BoundedQueue.DropStrategy
import org.scalatest.wordspec.AnyWordSpec

class FairBoundedQueueTest extends AnyWordSpec with BaseTest {

  import FairBoundedQueueTest.*

  "FairBoundedQueueTest" should {
    "enqueue within per-node quota and maintain arrival order" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 4,
        perNodeQuota = 2,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 3) shouldBe EnqueueResult.Success
      queue.dump shouldBe Seq(1, 2, 3)
      queue.dequeue() shouldBe Some(1)
      queue.dequeue() shouldBe Some(2)
      queue.dequeue() shouldBe Some(3)
      queue.dequeue() shouldBe None
    }

    "enqueue messages one by one, drop messages according to strategies, and dump" in {
      Table[Int, Int, DropStrategy, Seq[Enqueue], Seq[ItemType]](
        (
          "max queue size",
          "per node quota",
          "drop strategy",
          "items to enqueue and results",
          "final dump",
        ),
        (
          /*max queue size = */ 5,
          /*per-node quota = */ 2,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node1, 4, EnqueueResult.PerNodeQuotaExceeded(node1)),
          ),
          Seq(2, 3, 4),
        ),
        (
          /*max queue size = */ 3,
          /*per-node quota = */ 2,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node3, 4, EnqueueResult.TotalCapacityExceeded),
          ),
          Seq(1, 2, 3),
        ),
        (
          /*max queue size = */ 5,
          /*per-node quota = */ 2,
          DropStrategy.DropNewest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node1, 4, EnqueueResult.PerNodeQuotaExceeded(node1)),
            Enqueue(node2, 5, EnqueueResult.Success),
            Enqueue(node2, 6, EnqueueResult.PerNodeQuotaExceeded(node2)),
          ),
          Seq(1, 2, 3, 5),
        ),
        (
          /*max queue size = */ 3,
          /*per-node quota = */ 2,
          DropStrategy.DropNewest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node3, 4, EnqueueResult.TotalCapacityExceeded),
          ),
          Seq(1, 2, 3),
        ),
        (
          /*max queue size = */ 4,
          /*per-node quota = */ 1,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.PerNodeQuotaExceeded(node1)),
            Enqueue(node2, 4, EnqueueResult.PerNodeQuotaExceeded(node2)),
          ),
          Seq(3, 4),
        ),
        (
          /*max queue size = */ 3,
          /*per-node quota = */ 2,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node2, 4, EnqueueResult.TotalCapacityExceeded),
            Enqueue(node1, 5, EnqueueResult.PerNodeQuotaExceeded(node1)),
            Enqueue(node2, 6, EnqueueResult.TotalCapacityExceeded),
            Enqueue(node2, 7, EnqueueResult.TotalCapacityExceeded),
          ),
          Seq(3, 5, 7),
        ),
        (
          /*max queue size = */ 2,
          /*per-node quota = */ 2,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node1, 1, EnqueueResult.Success),
          ),
          Seq(1, 1),
        ),
      ).forEvery {
        (
            maxQueueSize,
            perNodeQuota,
            dropStrategy,
            itemsToEnqueue,
            finalDump,
        ) =>
          val queue = new FairBoundedQueue[ItemType](
            maxQueueSize,
            perNodeQuota,
            dropStrategy,
            budgetProvider = BudgetProvider.NoLimitBudgetProvider,
          )
          itemsToEnqueue.foreach(itemsToEnqueue =>
            queue.enqueue(itemsToEnqueue.nodeId, itemsToEnqueue.item) shouldBe itemsToEnqueue.result
          )
          queue.dump shouldBe finalDump
      }
    }

    "enqueue messages one by one, drop messages according to strategies, and dump (with item size limit)" in {
      Table[Int, Int, DropStrategy, Seq[Enqueue], Seq[
        (BftNodeId, ItemType)
      ]](
        (
          "per node quota",
          "per node item size limit",
          "drop strategy",
          "items to enqueue and results",
          "final dump",
        ),
        (
          /*per-node quota = */ 2,
          /*per-node item size limit = */ 5,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 3, EnqueueResult.Success),
            Enqueue(node1, 4, EnqueueResult.PerNodeQuotaExceeded(node1)),
          ),
          Seq(node2 -> 2, node1 -> 4),
        ),
        (
          /*per-node quota = */ 4,
          /*per-node item size limit = */ 5,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 2, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 2, EnqueueResult.Success),
            Enqueue(
              node1,
              4,
              EnqueueResult.PerNodeQuotaExceeded(node1),
            ), // even though per-node quota is not exceeded, the total item size limit is exceeded so we remove the two oldest items.
          ),
          Seq(node2 -> 2, node1 -> 4),
        ),
        (
          /*per-node quota = */ 4,
          /*per-node item size limit = */ 5,
          DropStrategy.DropNewest,
          Seq(
            Enqueue(node1, 2, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(node1, 2, EnqueueResult.Success),
            Enqueue(node1, 4, EnqueueResult.PerNodeQuotaExceeded(node1)),
          ),
          Seq(node1 -> 2, node2 -> 2, node1 -> 2),
        ),
        (
          /*per-node quota = */ 4,
          /*per-node item size limit = */ 5,
          DropStrategy.DropOldest,
          Seq(
            Enqueue(node1, 1, EnqueueResult.Success),
            Enqueue(node2, 2, EnqueueResult.Success),
            Enqueue(
              node1,
              6,
              EnqueueResult.PerNodeQuotaExceeded(node1),
            ), // everything from node1 gets dropped because the item size limit is exceeded
          ),
          Seq(node2 -> 2),
        ),
      ).forEvery {
        (
            perNodeQuota,
            perNodeItemSizeLimit,
            dropStrategy,
            itemsToEnqueue,
            finalDump,
        ) =>
          val maxQueueSize = 10
          val queue = new FairBoundedQueue[ItemType](
            maxQueueSize,
            perNodeQuota,
            dropStrategy,
            budgetProvider =
              BudgetProvider.FixedSizeBudgetProvider(PositiveInt.tryCreate(perNodeItemSizeLimit)),
            itemSizeOf = x => x.toInt,
          )
          itemsToEnqueue.foreach(itemsToEnqueue =>
            queue.enqueue(itemsToEnqueue.nodeId, itemsToEnqueue.item) shouldBe itemsToEnqueue.result
          )
          queue.dumpWithNodeInfo shouldBe finalDump
      }
    }

    "handle empty queue for dequeue" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 2,
        perNodeQuota = 1,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.dequeue() shouldBe None
    }

    "dequeue all with no matching elements" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 2,
        perNodeQuota = 1,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success
      queue.dequeueAll(_ > 2) shouldBe Seq.empty
      queue.dump shouldBe Seq(1, 2)
    }

    "dequeue all without matching elements should not reserve memory again" in {
      val sharedBudget = new ToggleableBudget(PositiveInt.tryCreate(10))
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 4,
        perNodeQuota = 4,
        budgetProvider = new BudgetProvider {
          override def budgetForNode(nodeId: BftNodeId): QueueMemoryBudget = sharedBudget
        },
        itemSizeOf = _ => 1,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success

      sharedBudget.failReserves = true
      queue.dequeueAll(_ => false) shouldBe Seq.empty
      queue.dump shouldBe Seq(1, 2)
    }

    "dequeue all with some matching elements, preserving order of remaining" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 5,
        perNodeQuota = 3,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 3) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 4) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 5) shouldBe EnqueueResult.Success
      queue.dequeueAll(_ % 2 == 0) shouldBe Seq(2, 4)
      queue.dump shouldBe Seq(1, 3, 5)
    }

    "dequeue all with some consecutive matching elements, preserving order of remaining" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 5,
        perNodeQuota = 3,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 3) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 4) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 5) shouldBe EnqueueResult.Success
      queue.dequeueAll(x => (x / 2) % 2 == 0) shouldBe Seq(1, 4, 5)
      queue.dump shouldBe Seq(2, 3)
    }

    "dequeue all with all matching elements" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 3,
        perNodeQuota = 2,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.enqueue(node1, 1) shouldBe EnqueueResult.Success
      queue.enqueue(node2, 2) shouldBe EnqueueResult.Success
      queue.enqueue(node1, 3) shouldBe EnqueueResult.Success
      queue.dequeueAll(_ => true) shouldBe Seq(1, 2, 3)
      queue.dump shouldBe Seq.empty
    }

    "dequeue all with an empty queue" in {
      val queue = new FairBoundedQueue[ItemType](
        maxQueueSize = 2,
        perNodeQuota = 1,
        budgetProvider = BudgetProvider.NoLimitBudgetProvider,
      )
      queue.dequeueAll(_ => true) shouldBe Seq.empty
      queue.dump shouldBe Seq.empty
    }
  }
}

private object FairBoundedQueueTest {
  type ItemType = Short

  implicit val metricsContext: MetricsContext = MetricsContext.Empty

  private val node1 = BftNodeId("node1")
  private val node2 = BftNodeId("node2")
  private val node3 = BftNodeId("node3")

  final case class Enqueue(nodeId: BftNodeId, item: ItemType, result: EnqueueResult)

  private final class ToggleableBudget(maxSize: PositiveInt) extends QueueMemoryBudget {
    private val delegate = new QueueMemoryBudget.FixedSizeQueueMemoryBudget(maxSize)
    var failReserves: Boolean = false

    override def release(size: Int): Unit = delegate.release(size)

    override def reserve(wantToReserve: Int, canBeReleasedIfNecessary: Int): ReserveResult =
      if (failReserves) ReserveResult.Failure
      else delegate.reserve(wantToReserve, canBeReleasedIfNecessary)
  }
}
