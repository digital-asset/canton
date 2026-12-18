// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueue.QueueMemoryBudget.ReserveResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.SizeLimitedBoundedQueueTest.{
  Command,
  standardGenerator,
}
import com.digitalasset.canton.util.collection.BoundedQueue
import com.digitalasset.canton.util.collection.BoundedQueue.DropStrategy
import org.scalacheck.Gen
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

class SizeLimitedBoundedQueueTest extends AnyWordSpec with BaseTest with ScalaCheckPropertyChecks {

  private def takeUntilSum(xs: Seq[Int], limit: Int): Seq[Int] = {
    var sum = 0
    xs.takeWhile { x =>
      sum += x
      sum <= limit
    }
  }

  "SizeLimitedBoundedQueue" should {
    "enqueue not over size" in {
      val totalItemSizeLimit = 2500
      val numberOfItemsLimit = 8
      forAll(
        (Gen.nonEmptyListOf(standardGenerator), "commands"),
        (
          Gen.oneOf(
            BoundedQueue.DropStrategy.DropNewest,
            BoundedQueue.DropStrategy.DropOldest,
          ),
          "dropStrategy",
        ),
        minSuccessful(10_000),
      ) { (commands: List[Command], dropStrategy) =>
        val memoryBudget = new QueueMemoryBudget.FixedSizeQueueMemoryBudget(
          PositiveInt.tryCreate(totalItemSizeLimit)
        )
        val queue = new SizeLimitedBoundedQueue[Int](
          memoryBudget = memoryBudget,
          maxNumberOfItems = numberOfItemsLimit,
          dropStrategy = dropStrategy,
          itemSizeOf = x => x,
        )
        commands.foreach { command =>
          command match {
            case Command.Enqueue(item) =>
              val before = queue.toSeq
              val addItemBeforeAdjustment = before :+ item
              val howManyRemovedO = queue.enqueue(item)

              dropStrategy match {
                case DropStrategy.DropOldest =>
                  howManyRemovedO match {
                    case Some(value) =>
                      queue.toSeq shouldBe addItemBeforeAdjustment.drop(value)
                    case None => queue.toSeq shouldBe addItemBeforeAdjustment
                  }

                  queue.toSeq shouldBe takeUntilSum(
                    addItemBeforeAdjustment.reverse,
                    totalItemSizeLimit,
                  )
                    .take(numberOfItemsLimit)
                    .reverse

                case DropStrategy.DropNewest =>
                  howManyRemovedO match {
                    case Some(value) =>
                      queue.toSeq shouldBe addItemBeforeAdjustment.dropRight(value)
                    case None => queue.toSeq shouldBe addItemBeforeAdjustment
                  }

                  queue.toSeq shouldBe takeUntilSum(addItemBeforeAdjustment, totalItemSizeLimit)
                    .take(
                      numberOfItemsLimit
                    )
              }

            case Command.Dequeue =>
              if (!queue.isEmpty) {
                val allItems = queue.toSeq
                queue.dequeue() shouldBe allItems.head
                queue.toSeq shouldBe allItems.drop(1)
              }
            case Command.RemoveHead =>
              val allItems = queue.toSeq
              queue.removeHead() shouldBe allItems.headOption
              queue.toSeq shouldBe allItems.drop(1)
            case Command.RemoveLast =>
              val allItems = queue.toSeq
              queue.removeLast() shouldBe allItems.lastOption
              queue.toSeq shouldBe allItems.dropRight(1)
          }
          val currentTotalSize = queue.toSeq.sum
          currentTotalSize should be <= totalItemSizeLimit
          queue.getCurrentTotalItemSize shouldBe currentTotalSize
          queue.getCurrentTotalItemSize shouldBe memoryBudget.getCurrentSize
          queue.totalItemSize shouldBe currentTotalSize.toLong
          queue.headOption shouldBe queue.toSeq.headOption
          queue.toSeq.size should be <= numberOfItemsLimit
        }
      }
    }
  }

  "FixedSizeQueueMemoryBudget" should {
    "account for provisional reservations without integer overflow" in {
      val budget =
        new QueueMemoryBudget.FixedSizeQueueMemoryBudget(PositiveInt.tryCreate(Int.MaxValue))

      budget.reserve(Int.MaxValue, 0) shouldBe ReserveResult.Success
      budget.reserve(1, 0) shouldBe ReserveResult.Failure
      budget.reserve(Int.MaxValue, Int.MaxValue) shouldBe ReserveResult.SuccessButNeedToDrop(
        Int.MaxValue
      )
      budget.reserve(Int.MaxValue, Int.MaxValue) shouldBe ReserveResult.Failure
      budget.release(Int.MaxValue)
      budget.getCurrentSize shouldBe Int.MaxValue
      budget.release(Int.MaxValue)
      budget.getCurrentSize shouldBe 0
      budget.release(1)
      budget.getCurrentSize shouldBe 0
    }

    "atomically reserve and release a shared budget under contention" in {
      val workers = 2
      val limit = workers * 500
      val budget = new QueueMemoryBudget.FixedSizeQueueMemoryBudget(PositiveInt.tryCreate(limit))
      val executor = Executors.newFixedThreadPool(workers)

      def concurrently[A](operation: => A): Seq[A] = {
        val ready = new CountDownLatch(workers)
        val start = new CountDownLatch(1)
        val results = (1 to workers).map { _ =>
          executor.submit(new Callable[A] {
            override def call(): A = {
              ready.countDown()
              if (!start.await(10, TimeUnit.SECONDS))
                throw new IllegalStateException("Timed out waiting to start budget operation")
              operation
            }
          })
        }
        try {
          ready.await(10, TimeUnit.SECONDS) shouldBe true
          start.countDown()
          results.map(_.get(30, TimeUnit.SECONDS))
        } finally start.countDown()
      }

      try {
        val successes = concurrently {
          (1 to limit).count(_ => budget.reserve(1, 0) == ReserveResult.Success)
        }
        successes.sum shouldBe limit
        budget.getCurrentSize shouldBe limit

        concurrently {
          (1 to (limit / workers)).foreach(_ => budget.release(1))
        }
        budget.getCurrentSize shouldBe 0

        val failedReservations = concurrently {
          (1 to limit).count { _ =>
            budget.reserve(1, 0) match {
              case ReserveResult.Success =>
                budget.release(1)
                false
              case _ => true
            }
          }
        }
        failedReservations.sum shouldBe 0
        budget.getCurrentSize shouldBe 0

        budget.reserve(limit, 0) shouldBe ReserveResult.Success
        val provisionalReservations = concurrently {
          budget.reserve(1, 1)
        }
        provisionalReservations.count(_ == ReserveResult.SuccessButNeedToDrop(1)) shouldBe 1
        provisionalReservations.count(_ == ReserveResult.Failure) shouldBe workers - 1
        budget.getCurrentSize shouldBe limit + 1
        budget.release(limit)
        budget.release(1)
        budget.getCurrentSize shouldBe 0
      } finally executor.shutdownNow()
    }
  }
}

object SizeLimitedBoundedQueueTest {
  sealed trait Command
  object Command {
    final case class Enqueue(item: Int) extends Command
    case object Dequeue extends Command
    case object RemoveHead extends Command
    case object RemoveLast extends Command
  }

  val standardGenerator: Gen[Command] = Gen.frequency[Command](
    5 -> Gen.chooseNum(0, 1000).map(Command.Enqueue(_)),
    1 -> Gen
      .chooseNum(2400, 3000)
      .map(
        Command.Enqueue(_)
      ), // It can be useful to test items that are larger than the total size limit
    1 -> Gen.const(Command.Dequeue),
    1 -> Gen.const(Command.RemoveHead),
    1 -> Gen.const(Command.RemoveLast),
  )
}
