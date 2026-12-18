// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import cats.Eq
import cats.implicits.catsSyntaxEq
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget.ReserveResult
import com.digitalasset.canton.util.collection.BoundedQueue
import com.digitalasset.canton.util.collection.BoundedQueue.DropStrategy
import com.google.common.annotations.VisibleForTesting

import java.util.concurrent.atomic.AtomicLong
import scala.annotation.tailrec
import scala.collection.mutable

@SuppressWarnings(Array("org.wartremover.warts.Var"))
class SizeLimitedBoundedQueue[ItemType](
    memoryBudget: QueueMemoryBudget,
    maxNumberOfItems: Int,
    dropStrategy: BoundedQueue.DropStrategy = BoundedQueue.DropStrategy.DropOldest,
    itemSizeOf: ItemType => Int = (_: ItemType) => 0,
) {
  private case class ItemTypeWithSize(item: ItemType, size: Int)
  private val innerQueue = mutable.Queue[ItemTypeWithSize]()
  private var currentTotalItemSize: Long = 0L

  def contains(item: ItemType)(implicit eq: Eq[ItemType]): Boolean =
    innerQueue.exists(_.item === item)

  def size: Int = innerQueue.size

  /** Returns the number of items dropped from the queue, if any. If the item being added is
    * dropped, it is counted as well.
    */
  def enqueue(item: ItemType): Option[Int] = {
    val itemSize = itemSizeOf(item)

    val howMuchWeCanRelease = dropStrategy match {
      case DropStrategy.DropOldest =>
        // Existing items can be dropped, so we can release all of them if necessary
        currentTotalItemSize.toInt
      case DropStrategy.DropNewest =>
        // Drop the item being added if necessary but not existing ones, so don't allow any release.
        0
    }
    memoryBudget.reserve(itemSize, howMuchWeCanRelease) match {
      case ReserveResult.Success =>
        innerQueue.enqueue(ItemTypeWithSize(item, itemSize))
        currentTotalItemSize += itemSize
        // we may have exceeded the max number of items, so we might have to trim
        trim(howManyBytesToTrim = 0)
      case ReserveResult.SuccessButNeedToDrop(howMuchToDrop) =>
        innerQueue.enqueue(ItemTypeWithSize(item, itemSize))
        currentTotalItemSize += itemSize
        trim(howMuchToDrop)
      case ReserveResult.Failure =>
        dropStrategy match {
          case DropStrategy.DropOldest =>
            // We failed to reserve memory even though we are ready to release all items,
            // so we drop everything including the item being added.
            val droppedItems = innerQueue.dequeueAll(_ => true)
            memoryBudget.release(currentTotalItemSize.toInt)
            currentTotalItemSize = 0L
            Some(droppedItems.size + 1)
          case DropStrategy.DropNewest =>
            Some(1)
        }
    }
  }

  def dequeue(): ItemType = {
    val itemWithSize = innerQueue.dequeue()
    accountForDroppingItem(itemWithSize)
    itemWithSize.item
  }

  private def removeHeadWithSize(): Option[ItemTypeWithSize] = {
    val itemWithSizeO = innerQueue.removeHeadOption()
    itemWithSizeO.foreach(accountForDroppingItem)
    itemWithSizeO
  }
  def removeHead(): Option[ItemType] =
    removeHeadWithSize().map(_.item)

  private def removeLastWithSize(): Option[ItemTypeWithSize] = {
    val itemWithSizeO = innerQueue.removeLastOption()
    itemWithSizeO.foreach(accountForDroppingItem)
    itemWithSizeO
  }
  def removeLast(): Option[ItemType] =
    removeLastWithSize().map(_.item)

  def dequeueAll(predicate: ItemType => Boolean): Seq[ItemType] = {
    val removedItems = innerQueue.dequeueAll(x => predicate(x.item))
    removedItems.foreach(accountForDroppingItem)
    removedItems.map(_.item)
  }

  private def accountForDroppingItem(itemWithSize: ItemTypeWithSize): Unit = {
    val size = itemWithSize.size
    memoryBudget.release(size)
    currentTotalItemSize -= size
  }

  def isEmpty: Boolean = innerQueue.isEmpty

  def toSeq: Seq[ItemType] = innerQueue.map(_.item).toSeq

  @VisibleForTesting
  def getCurrentTotalItemSize: Int = currentTotalItemSize.toInt

  def totalItemSize: Long = currentTotalItemSize

  def headOption: Option[ItemType] = innerQueue.headOption.map(_.item)

  @SuppressWarnings(Array("org.wartremover.warts.While", "org.wartremover.warts.Var"))
  private def trim(howManyBytesToTrim: Int): Option[Int] = {
    var howManyBytesLeftToTrim = howManyBytesToTrim
    def overCapacity: Boolean =
      howManyBytesLeftToTrim > 0 || innerQueue.sizeIs > maxNumberOfItems

    var howManyWeHaveDropped = 0

    dropStrategy match {
      case DropStrategy.DropOldest =>
        while (overCapacity) {
          howManyWeHaveDropped += 1
          removeHeadWithSize().foreach { itemWithSize =>
            howManyBytesLeftToTrim -= itemWithSize.size
          }
        }
      case DropStrategy.DropNewest =>
        while (overCapacity) {
          howManyWeHaveDropped += 1
          removeLastWithSize().foreach { itemWithSize =>
            howManyBytesLeftToTrim -= itemWithSize.size
          }
        }
    }

    if (howManyWeHaveDropped > 0) Some(howManyWeHaveDropped) else None
  }
}

object SizeLimitedBoundedQueue {

  /** A memory budget that enforces a maximum size across one or more queues. For example, future
    * view-message queues in different segment modules share a per-node budget, and those modules
    * may reserve or release memory on different threads. Implementations must therefore make
    * reserve and release thread-safe.
    */
  trait QueueMemoryBudget {
    def release(size: Int): Unit

    def reserve(wantToReserve: Int, canBeReleasedIfNecessary: Int): ReserveResult
  }

  object QueueMemoryBudget {
    sealed trait ReserveResult extends Product with Serializable
    object ReserveResult {
      case object Success extends ReserveResult

      final case class SuccessButNeedToDrop(howManyBytesToDrop: Int) extends ReserveResult

      case object Failure extends ReserveResult
    }
    object NoLimitQueueMemoryBudget extends QueueMemoryBudget {
      override def release(size: Int): Unit = ()
      override def reserve(wantToReserve: Int, canBeReleasedIfNecessary: Int): ReserveResult =
        ReserveResult.Success
    }

    /** A memory budget that enforces a maximum size of the queue. It ensures thread safety when
      * reserving and releasing memory.
      * @param maxSize
      */
    @SuppressWarnings(Array("org.wartremover.warts.Var"))
    class FixedSizeQueueMemoryBudget(maxSize: PositiveInt) extends QueueMemoryBudget {
      private val currentSize: AtomicLong = new AtomicLong(0L)

      override def release(size: Int): Unit =
        currentSize.updateAndGet(current => (current - size).max(0L)).discard

      override def reserve(wantToReserve: Int, canBeReleasedIfNecessary: Int): ReserveResult = {
        @tailrec
        def go(): ReserveResult = {
          val previousSize = currentSize.get()
          val newSize = previousSize + wantToReserve
          val toRelease = newSize - maxSize.value
          if (toRelease > 0L && toRelease > canBeReleasedIfNecessary) ReserveResult.Failure
          else if (!currentSize.compareAndSet(previousSize, newSize)) go()
          else if (toRelease <= 0L) ReserveResult.Success
          // The reservation may temporarily exceed the budget; the caller must drop enough items.
          else ReserveResult.SuccessButNeedToDrop(toRelease.toInt)
        }
        go()
      }

      @VisibleForTesting
      def getCurrentSize: Int = currentSize.get().toInt
    }
  }
}
