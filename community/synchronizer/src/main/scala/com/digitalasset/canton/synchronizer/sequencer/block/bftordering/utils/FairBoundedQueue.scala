// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import cats.syntax.eq.*
import cats.syntax.functor.*
import com.daml.metrics.api.MetricHandle.{Gauge, Meter}
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.FairBoundedQueue.{
  BudgetProvider,
  EnqueueResult,
}
import com.digitalasset.canton.util.collection.BoundedQueue
import com.google.common.annotations.VisibleForTesting

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable

/** Provides fairness by having a per-node quota while preserving the original arrival order on top
  * of the bare [[com.digitalasset.canton.util.collection.BoundedQueue]]. For simplicity/safety does
  * not implement any collection-like interface. The implementation is not thread-safe.
  *
  * @param budgetProvider
  *   The budgetProvider is used to create QueueMemoryBudget for each node, which is used to enforce
  *   the total item size limit per node. The budgetProvider should be thread safe.
  * @param itemSizeOf
  *   A function to compute the size of an item. The size is used to enforce the total item size
  *   limit per node. The function should be thread safe
  */
class FairBoundedQueue[ItemType](
    maxQueueSize: Int,
    perNodeQuota: Int,
    dropStrategy: BoundedQueue.DropStrategy = BoundedQueue.DropStrategy.DropOldest,
    budgetProvider: BudgetProvider,
    itemSizeOf: ItemType => Int = (_: ItemType) => 0,
    metrics: Option[BftOrderingMetrics] = None,
    sizeGauge: Option[Gauge[Int]] = None,
    maxSizeGauge: Option[Gauge[Int]] = None,
    dropMeter: Option[Meter] = None,
    orderingStageLatencyLabel: Option[String] = None,
)(implicit metricsContext: MetricsContext) {

  private val nodeQueues = mutable.Map[BftNodeId, SizeLimitedBoundedQueue[ItemType]]()
  private val arrivalOrder =
    // Use `DropNewest` and handle the configured drop strategy separately, so that a node cannot use other nodes'
    //  quotas when exceeding the total capacity.
    new BoundedQueue[(BftNodeId, Instant)](maxQueueSize, BoundedQueue.DropStrategy.DropNewest)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var maxSizeOverall: Int = 0

  // Explicitly initialize the gauges and meters in order to provide the correct metrics context, which
  //  includes the reporting sequencer.
  sizeGauge.foreach(_.updateValue(0))
  maxSizeGauge.foreach(_.updateValue(0))
  dropMeter.foreach(_.mark(0))

  def enqueue(nodeId: BftNodeId, item: ItemType)(implicit
      metricsContext: MetricsContext
  ): EnqueueResult = {
    val nodeBoundedQueue =
      nodeQueues.getOrElseUpdate(
        nodeId,
        new SizeLimitedBoundedQueue(
          memoryBudget = budgetProvider.budgetForNode(nodeId),
          maxNumberOfItems = perNodeQuota,
          dropStrategy = dropStrategy,
          itemSizeOf = itemSizeOf,
        ),
      )

    actuallyEnqueue(nodeId, item, nodeBoundedQueue)
  }

  private def actuallyEnqueue(
      nodeId: BftNodeId,
      item: ItemType,
      nodeBoundedQueue: SizeLimitedBoundedQueue[ItemType],
  )(implicit metricsContext: MetricsContext): EnqueueResult = {
    // `ArrayDeque` is the underlying collection and its `size` implementation has constant time complexity.
    val originalArrivalQueueSize = arrivalOrder.size

    val numberOfItemsRemovedFromNodeQueue = nodeBoundedQueue.enqueue(item)

    numberOfItemsRemovedFromNodeQueue match {
      case Some(removedCount) =>
        dropMeter.foreach(_.mark())
        dropStrategy match {
          case BoundedQueue.DropStrategy.DropOldest =>
            (1 to removedCount).foreach { _ =>
              removeFirstArrivedFrom(nodeId)
            }
            // Due to size constraints, the item may be unable to be inserted into the node queue. In that case, we do not want to add it to the arrival order.
            if (!nodeBoundedQueue.isEmpty) {
              arrivalOrder.enqueue(nodeId -> Instant.now()).discard
            }
          case BoundedQueue.DropStrategy.DropNewest => // nothing to change
        }
        EnqueueResult.PerNodeQuotaExceeded(nodeId)
      case None =>
        val totalCapacityWasExceeded =
          arrivalOrder.enqueue(nodeId -> Instant.now()).size === originalArrivalQueueSize
        if (totalCapacityWasExceeded) {
          dropMeter.foreach(_.mark())
          dropStrategy match {
            case BoundedQueue.DropStrategy.DropOldest =>
              // There's always at least one (just inserted) element.
              nodeBoundedQueue.removeHead().discard
              removeFirstArrivedFrom(nodeId)
              arrivalOrder.enqueue(nodeId -> Instant.now()).discard
            case BoundedQueue.DropStrategy.DropNewest =>
              nodeBoundedQueue.removeLast().discard
          }
          EnqueueResult.TotalCapacityExceeded
        } else {
          sizeGauge.foreach(_.updateValue(size + 1))
          if (size > maxSizeOverall) {
            maxSizeOverall = size
            maxSizeGauge.foreach(_.updateValue(maxSizeOverall))
          }
          EnqueueResult.Success
        }
    }
  }

  def dequeue()(implicit metricsContext: MetricsContext): Option[ItemType] =
    if (arrivalOrder.isEmpty) {
      None
    } else {
      sizeGauge.foreach(_.updateValue(size - 1))
      val (nodeId, enqueuedAt) = arrivalOrder.dequeue()
      emitOrderingStageLatency(enqueuedAt)
      val nodeQueue = nodeQueues(nodeId)
      val item = nodeQueue.dequeue()
      if (nodeQueue.isEmpty)
        nodeQueues.remove(nodeId).discard
      Some(item)
    }

  def dequeueAll(
      predicate: ItemType => Boolean
  )(implicit metricsContext: MetricsContext): Seq[ItemType] = {
    val dequeuedItems = mutable.Buffer[ItemType]()
    // `arrivalOrder` stores only node IDs and timestamps. These iterators let us look up each
    //  item's value in global arrival order while leaving the per-node queues unchanged until
    //  all predicate decisions have been made.
    val nodeToItemsIterators = nodeQueues.view.mapValues(_.toSeq.iterator).toMap
    // Record decisions in both global arrival order and per-node queue order. This lets us remove
    //  matching items from both structures while keeping survivors in place. Rebuilding via enqueue
    //  would release survivors' shared budget first, then reserve it again; another segment's queue
    //  could reserve that freed capacity in between, causing a survivor to be rejected or dropped.
    val removeFromArrivalOrder = mutable.Queue[Boolean]()
    val removeFromNodeQueue = mutable.Map.empty[BftNodeId, mutable.Queue[Boolean]]

    // Phase 1: evaluate the predicate once per item in global arrival order
    //  and record each decision.
    arrivalOrder.foreach { case (nodeId, enqueuedAt) =>
      val item = nodeToItemsIterators(nodeId).next()
      val shouldRemove = predicate(item)
      removeFromArrivalOrder.enqueue(shouldRemove)
      removeFromNodeQueue
        .getOrElseUpdate(nodeId, mutable.Queue.empty[Boolean])
        .enqueue(shouldRemove)
        .discard
      if (shouldRemove) {
        emitOrderingStageLatency(enqueuedAt)
        dequeuedItems.append(item)
      }
    }

    // Phase 2: apply the same removal decisions to both structures.
    arrivalOrder.filterInPlace(_ => !removeFromArrivalOrder.dequeue())
    nodeQueues.foreach { case (nodeId, nodeQueue) =>
      removeFromNodeQueue.get(nodeId).foreach { toRemove =>
        nodeQueue.dequeueAll(_ => toRemove.dequeue()).discard
      }
    }
    nodeQueues.filterInPlace { case (_, nodeQueue) =>
      !nodeQueue.isEmpty
    }
    sizeGauge.foreach(_.updateValue(size))

    dequeuedItems.toSeq
  }

  def size: Int = arrivalOrder.size

  @VisibleForTesting
  private[bftordering] def dump: Seq[ItemType] =
    dumpWithNodeInfo.map(_._2)

  @VisibleForTesting
  private[bftordering] def dumpWithNodeInfo: Seq[(BftNodeId, ItemType)] = {
    val nodesToItemQueueCopies = nodeQueues.toMap.fmap(queue => mutable.Queue.from(queue.toSeq))
    arrivalOrder.view.map { case (nodeId, _) =>
      nodeId -> nodesToItemQueueCopies(nodeId).dequeue()
    }.toSeq
  }

  @VisibleForTesting
  private[bftordering] def dumpPerNode: Map[BftNodeId, Seq[ItemType]] =
    nodeQueues.toMap.view.mapValues(queue => queue.toSeq).toMap

  private def emitOrderingStageLatency(
      enqueuedAt: Instant
  )(implicit metricsContext: MetricsContext): Unit =
    metrics.foreach { metrics =>
      orderingStageLatencyLabel.foreach(label =>
        metrics.performance.orderingStageLatency
          .emitOrderingStageLatency(label, Some(enqueuedAt))
      )
    }

  private def removeFirstArrivedFrom(bftNodeId: BftNodeId): Unit =
    arrivalOrder.removeFirst { case (nodeId, _) => nodeId === bftNodeId }.discard
}

object FairBoundedQueue {
  sealed trait EnqueueResult extends Product with Serializable
  object EnqueueResult {
    case object Success extends EnqueueResult
    case object TotalCapacityExceeded extends EnqueueResult
    final case class PerNodeQuotaExceeded(nodeId: BftNodeId) extends EnqueueResult
  }

  /** A provider of queue memory budget for each node. This should be thread safe.
    */
  trait BudgetProvider {
    def budgetForNode(nodeId: BftNodeId): SizeLimitedBoundedQueue.QueueMemoryBudget
  }
  object BudgetProvider {
    object NoLimitBudgetProvider extends BudgetProvider {
      override def budgetForNode(nodeId: BftNodeId): SizeLimitedBoundedQueue.QueueMemoryBudget =
        SizeLimitedBoundedQueue.QueueMemoryBudget.NoLimitQueueMemoryBudget
    }
    final case class FixedSizeBudgetProvider(
        maxTotalItemSizePerNodeQuota: PositiveInt
    ) extends BudgetProvider {
      private val alreadyExistingBudgets =
        new ConcurrentHashMap[BftNodeId, SizeLimitedBoundedQueue.QueueMemoryBudget]()

      override def budgetForNode(nodeId: BftNodeId): SizeLimitedBoundedQueue.QueueMemoryBudget =
        alreadyExistingBudgets.computeIfAbsent(
          nodeId,
          _ =>
            new SizeLimitedBoundedQueue.QueueMemoryBudget.FixedSizeQueueMemoryBudget(
              maxTotalItemSizePerNodeQuota
            ),
        )
    }
    def apply(maxTotalItemSizePerNodeQuota: Option[PositiveInt]): BudgetProvider =
      maxTotalItemSizePerNodeQuota match {
        case Some(quota) => FixedSizeBudgetProvider(quota)
        case None => NoLimitBudgetProvider
      }
  }
}
