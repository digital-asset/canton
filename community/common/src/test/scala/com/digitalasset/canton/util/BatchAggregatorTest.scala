// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.syntax.traverse.*
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.BatchAggregatorConfig
import com.digitalasset.canton.config.RequireTypes.{PositiveInt, PositiveNumeric}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{
  CloseContext,
  FutureUnlessShutdown,
  PromiseUnlessShutdown,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.pretty.Pretty
import com.digitalasset.canton.logging.{LogEntry, TracedLogger}
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.version.HasTestCloseContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.digitalasset.nonempty.NonEmpty
import com.github.blemale.scaffeine.Scaffeine
import org.scalatest.Assertion
import org.scalatest.wordspec.AnyWordSpec

import scala.collection.concurrent.TrieMap
import scala.collection.immutable
import scala.util.Random

class BatchAggregatorTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext
    with HasTestCloseContext {
  type K = Int
  type V = String
  type BatchGetterType = NonEmpty[Seq[Traced[K]]] => FutureUnlessShutdown[immutable.Iterable[V]]

  private val defaultKeyToValue: K => V = _.toString
  private val defaultBatchGetter
      : NonEmpty[Seq[Traced[K]]] => FutureUnlessShutdown[immutable.Iterable[V]] =
    keys => FutureUnlessShutdown.pure(keys.map(item => defaultKeyToValue(item.value)))

  private val defaultMaximumInFlight: Int = 5
  private val defaultMaximumBatchSize: Int = 5

  private def aggregatorWithDefaults(
      maximumInFlight: Int = defaultMaximumInFlight,
      batchGetter: BatchGetterType,
  ): BatchAggregatorImpl[K, V] =
    new BatchAggregatorImpl(
      processorFor(batchGetter),
      maximumInFlight = maximumInFlight,
      maximumBatchSize = PositiveNumeric.tryCreate(defaultMaximumBatchSize),
    )

  private def processorFor(batchGetter: BatchGetterType): BatchAggregator.Processor[K, V] =
    new BatchAggregator.Processor[K, V] {
      override def kind: String = "item"
      override def logger: TracedLogger = BatchAggregatorTest.this.logger
      override def executeBatch(items: NonEmpty[Seq[Traced[K]]])(implicit
          traceContext: TraceContext,
          callerCloseContext: CloseContext,
      ): FutureUnlessShutdown[immutable.Iterable[V]] = batchGetter(items)
      override def prettyItem: Pretty[K] = implicitly
    }

  /** @param requestsCountPerSize
    *   Track the number of requests per size
    * @param blocker
    *   Future that blocks the computations.
    * @return
    *   The default batcher (Int => String = _.toString)
    */
  private def batchGetterWithCounter(
      requestsCountPerSize: TrieMap[Int, Int],
      blocker: FutureUnlessShutdown[Unit],
  ): BatchGetterType =
    keys => {
      requestsCountPerSize.updateWith(keys.size)(_.map(count => count + 1).orElse(Some(1)))
      blocker.flatMap(_ =>
        FutureUnlessShutdown.pure(keys.toList.map(item => defaultKeyToValue(item.value)))
      )
    }

  case class CacheWithAggregator(aggregator: BatchAggregator[K, V])(implicit
      traceContext: TraceContext
  ) {
    private val cache = Scaffeine().executor(executorService).buildAsync[K, V]()

    def get(key: K): FutureUnlessShutdown[V] =
      FutureUnlessShutdown.outcomeF(cache.get(key, key => aggregator.run(key).futureValueUS))
  }

  object CacheWithAggregator {
    def apply(batchGetter: BatchGetterType = defaultBatchGetter): CacheWithAggregator = {
      val queryBatcher = aggregatorWithDefaults(batchGetter = batchGetter)
      CacheWithAggregator(queryBatcher)
    }
  }

  "BatchAggregator" when {

    "invoked with a single item" should {
      "batch queries when the number of in-flight queries is too big" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val requestsCountPerSize = TrieMap[Int, Int]()
        val aggregator = aggregatorWithDefaults(
          maximumInFlight = 1,
          batchGetter = batchGetterWithCounter(requestsCountPerSize, blocker.futureUS),
        )

        val resultF = MonadUtil.parTraverseUnbounded(List(1, 2, 3))(aggregator.run)

        blocker.success(UnlessShutdown.unit)

        val result = resultF.futureValueUS
        result shouldBe List("1", "2", "3")
        requestsCountPerSize.toMap shouldBe Map(
          1 -> 1, // One request for a single element
          2 -> 1, // One request for two elements
        )
      }

      "propagate an error thrown when issuing a single request" in {
        val exception = new RuntimeException("sad getter")

        val cache = CacheWithAggregator(batchGetter = _ => FutureUnlessShutdown.failed(exception))
        val key = 42

        loggerFactory
          .assertThrowsAndLogsAsync[RuntimeException](
            cache.get(key).unwrap,
            _.getCause.getCause shouldBe exception,
            logEntry => {
              logEntry.errorMessage shouldBe s"Failed to process item $key"
              logEntry.throwable shouldBe Some(exception)
            },
          )
          .futureValue
      }

      "propagate an error when no result is returned" in {
        val key = 41

        val aggregator =
          aggregatorWithDefaults(
            maximumInFlight = 1,
            batchGetter = _ => FutureUnlessShutdown.pure(Nil),
          )

        val result = loggerFactory
          .assertLogs(
            aggregator.run(key).failed.futureValueUS,
            _.errorMessage should include("executeBatch returned an empty sequence of results"),
            _.errorMessage shouldBe s"Failed to process item $key",
          )

        result shouldBe a[RuntimeException]
      }

      "propagate an error thrown by the getter" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val exception = new RuntimeException("sad getter")

        val aggregator = aggregatorWithDefaults(
          maximumInFlight = 1,
          batchGetter = _ =>
            blocker.futureUS.flatMap(_ =>
              FutureUnlessShutdown.failed[immutable.Iterable[V]](exception)
            ),
        )

        val results = List(1, 2, 3).map(aggregator.run)

        loggerFactory.assertLogsUnordered(
          {
            blocker.success(UnlessShutdown.unit)
            results.foreach(_.failed.futureValueUS shouldBe exception)
          },
          _.errorMessage shouldBe "Failed to process item 1",
          _.errorMessage shouldBe show"Batch request failed for items ${Seq(2, 3)}",
        )
      }

      "support many requests" in {
        val aggregator = aggregatorWithDefaults(
          maximumInFlight = 2,
          batchGetter = keys =>
            FutureUnlessShutdown.pure {
              Threading.sleep(Random.nextLong(50))
              keys.toList.map(key => defaultKeyToValue(key.value))
            },
        )

        val requests = (0 until 100).map(_ => Random.nextInt(20)).toList
        val expectedResult = requests.map(key => (key, defaultKeyToValue(key)))

        val results = MonadUtil
          .parTraverseUnbounded(requests)(key => aggregator.run(key).map((key, _)))
          .futureValueUS
        results shouldBe expectedResult
      }

      "complain about too few results in the batch response" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val aggregator = aggregatorWithDefaults(
          maximumInFlight = 1,
          batchGetter = keys =>
            blocker.futureUS.flatMap { _ =>
              if (keys.sizeIs == 1) FutureUnlessShutdown.pure(List("0"))
              else
                FutureUnlessShutdown.pure(immutable.Iterable.empty)
            },
        )

        val results = List(0, 1, 2).map(aggregator.run)

        def tooFewResponses(key: K)(logEntry: LogEntry): Assertion = {
          logEntry.errorMessage shouldBe ErrorUtil.internalErrorMessage
          logEntry.throwable.value.getMessage should include(
            show"BatchAggregatorImpl.runTogether returned an empty Iterable for item $key"
          )
        }

        loggerFactory.assertLogsUnordered(
          {
            blocker.success(UnlessShutdown.unit)

            results(0).futureValueUS shouldBe "0"
            results(
              1
            ).failed.futureValueUS.getMessage shouldBe "BatchAggregatorImpl.runTogether returned an empty Iterable for item 1"
            results(
              2
            ).failed.futureValueUS.getMessage shouldBe "BatchAggregatorImpl.runTogether returned an empty Iterable for item 2"
          },
          tooFewResponses(1),
          tooFewResponses(2),
          logEntry =>
            logEntry.errorMessage should include(
              "Detected 2 excess items for item batch"
            ),
        )
      }

      "complain about too many results in the batch response" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val aggregator = aggregatorWithDefaults(
          maximumInFlight = 1,
          batchGetter = keys =>
            blocker.futureUS.flatMap { _ =>
              if (keys.sizeIs == 1) FutureUnlessShutdown.pure(List("0"))
              else
                defaultBatchGetter(keys).map(_.toList).map(_ :+ "42")
            },
        )

        val results = List(0, 1, 2).map(aggregator.run)

        loggerFactory.assertLogs(
          {
            blocker.success(UnlessShutdown.unit)
            results.sequence.futureValueUS shouldBe List("0", "1", "2")
          },
          _.errorMessage should include("Received 1 excess responses for item batch"),
        )
      }
    }

    "invoked with multiple items that must end up in the same batch" should {

      "batch the items together if they fit" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val requestsCountPerSize = TrieMap[Int, Int]()
        val aggregator =
          aggregatorWithDefaults(
            maximumInFlight = 5,
            batchGetter = batchGetterWithCounter(requestsCountPerSize, blocker.futureUS),
          )

        val resultF =
          MonadUtil.parTraverseUnbounded(
            Seq(
              NonEmpty(Seq, Traced(0)),
              NonEmpty.from(1 to 5).map(_.map(Traced(_))).getOrElse(fail()),
              NonEmpty(Seq, Traced(6)),
            ).map(items => aggregator.runInSameBatch(items))
              .map {
                case Right(fus) => fus
                case Left(_) => fail("Did not expect a batch size rejection")
              }
          )(identity)

        blocker.success(UnlessShutdown.unit)

        resultF.futureValueUS shouldBe Seq(
          List("0"),
          List("1", "2", "3", "4", "5"),
          List("6"),
        )
        requestsCountPerSize.toMap shouldBe Map(
          5 -> 1, // One batch for the five elements request
          1 -> 2,
        )
      }

      "reject a batch if it exceeds the maximum batch size" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val requestsCountPerSize = TrieMap[Int, Int]()
        val aggregator =
          aggregatorWithDefaults(
            maximumInFlight = 5,
            batchGetter = batchGetterWithCounter(requestsCountPerSize, blocker.futureUS),
          )

        val result =
          Vector(
            NonEmpty(Seq, Traced(0)),
            NonEmpty.from(1 to 6).map(_.map(Traced(_))).getOrElse(fail()),
            NonEmpty(Seq, Traced(7)),
          ).map(items => aggregator.runInSameBatch(items))

        blocker.success(UnlessShutdown.unit)

        result(1) shouldBe Left(PositiveInt.tryCreate(defaultMaximumBatchSize))

        val resultF =
          MonadUtil.parTraverseUnbounded(result.collect { case Right(fus) => fus })(identity)

        resultF.futureValueUS shouldBe Seq(List("0"), List("7"))
        requestsCountPerSize.toMap shouldBe Map(1 -> 2)
      }

      Seq(
        BatchAggregatorConfig.Batching(
          maximumInFlight = PositiveInt.one,
          maximumBatchSize = PositiveInt.tryCreate(3),
        ),
        BatchAggregatorConfig.NoBatching(
          maxParallelBatches = PositiveInt.one,
          maximumBatchSize = PositiveInt.tryCreate(3),
        ),
      ).foreach { config =>
        s"BatchAggregator with data-size limits and $config" should {
          val maximumItemCount = 3
          val maximumDataSize = PositiveInt.tryCreate(5)

          // Each key doubles as its estimated data size (results are the keys rendered as strings)
          def aggregator(
              getter: BatchGetterType,
              maximumDataSize: PositiveInt = maximumDataSize,
              estimator: K => PositiveInt = PositiveInt.tryCreate,
          ): BatchAggregator[K, V] =
            BatchAggregator(
              processorFor(getter),
              config,
              maxDataSizeHintO = Some(maximumDataSize),
              estimateDataSizeOfItem = estimator,
            )

          "reject groups over the item-count limit but accept groups over the data-size hint" in {
            val requests = TrieMap.empty[Vector[K], Unit]
            val batcher =
              aggregator { items =>
                requests.put(items.iterator.map(_.value).toVector, ())
                defaultBatchGetter(items)
              }
            val exceedsDataSizeHint = NonEmpty(Seq, Traced(3), Traced(3))
            val exceedsItemCount = NonEmpty(Seq, Traced(1), Traced(1), Traced(1), Traced(1))

            val oversizedGroup = batcher.runInSameBatch(exceedsDataSizeHint)
            batcher.runInSameBatch(exceedsItemCount) shouldBe Left(
              PositiveInt.tryCreate(maximumItemCount)
            )
            oversizedGroup.value.futureValueUS.toList shouldBe List("3", "3")
            requests.keySet shouldBe Set(Vector(3, 3))
          }

          "process oversized single items alone through run, runInSameBatch, and runMany" in {
            val requests = TrieMap.empty[Vector[K], Unit]
            val batcher = aggregator { items =>
              requests.put(items.iterator.map(_.value).toVector, ())
              defaultBatchGetter(items)
            }

            batcher.run(6).futureValueUS shouldBe "6"
            batcher.runInSameBatch(NonEmpty(Seq, Traced(6))).value.futureValueUS.toList shouldBe
              List("6")
            batcher.runMany(NonEmpty(Seq, Traced(1), Traced(6))).futureValueUS.toList shouldBe
              List("1", "6")
            requests.keySet shouldBe Set(Vector(6), Vector(1))

            batcher.run(5).futureValueUS shouldBe "5"
            requests.keySet should contain(Vector(5))
          }

          "split runMany by both limits and preserve result order" in {
            // Count executions rather than only recording distinct batches: keys may repeat.
            val executedBatchCounts = TrieMap.empty[Vector[K], Int]
            val batcher = aggregator { items =>
              executedBatchCounts.updateWith(items.iterator.map(_.value).toVector)(count =>
                Some(count.getOrElse(0) + 1)
              )
              defaultBatchGetter(items)
            }
            val input =
              NonEmpty(Seq, Traced(3), Traced(2), Traced(1), Traced(1), Traced(1), Traced(1))

            // The first pair fills the data-size limit; three following ones fill the count limit.
            //  Queued items may be repacked, so check the limits rather than a fixed batch layout.
            batcher.runMany(input).futureValueUS.toList shouldBe List("3", "2", "1", "1", "1", "1")
            val totalExecutedDataSize =
              executedBatchCounts.iterator.map { case (batch, count) => batch.sum * count }.sum
            totalExecutedDataSize shouldBe input.iterator.map(_.value).sum
            executedBatchCounts.keys.foreach { batch =>
              batch.size should be <= maximumItemCount
              batch.sum should be <= maximumDataSize.value
            }
          }

          "respect both limits when combining grouped, runMany, and single requests" in {
            val blocker = PromiseUnlessShutdown.unsupervised[Unit]()
            val executedBatchCounts = TrieMap.empty[Vector[K], Int]
            val batcher = aggregator { items =>
              executedBatchCounts.updateWith(items.iterator.map(_.value).toVector)(count =>
                Some(count.getOrElse(0) + 1)
              )
              blocker.futureUS.flatMap(_ => defaultBatchGetter(items))
            }
            // In batching mode, occupy the only slot so all later calls exercise queue packing.
            // NoBatching executes these calls directly, but must enforce the same limits.
            val first = batcher.run(5)
            val grouped = batcher.runInSameBatch(NonEmpty(Seq, Traced(2), Traced(2))).value
            val many = batcher.runMany(NonEmpty(Seq, Traced(3), Traced(2), Traced(1)))
            val single = batcher.run(4)

            blocker.success(UnlessShutdown.unit)
            first.futureValueUS shouldBe "5"
            grouped.futureValueUS.toList shouldBe List("2", "2")
            many.futureValueUS.toList shouldBe List("3", "2", "1")
            single.futureValueUS shouldBe "4"
            val totalExecutedDataSize =
              executedBatchCounts.iterator.map { case (batch, count) => batch.sum * count }.sum
            totalExecutedDataSize shouldBe 5 + (2 + 2) + (3 + 2 + 1) + 4
            executedBatchCounts.keys.foreach { batch =>
              batch.size should be <= maximumItemCount
              batch.sum should be <= maximumDataSize.value
            }
          }

          "accept same-batch data-size sums that exceed Int.MaxValue without overflowing" in {
            val batcher =
              aggregator(defaultBatchGetter, maximumDataSize = PositiveInt.tryCreate(Int.MaxValue))
            batcher
              .runInSameBatch(NonEmpty(Seq, Traced(Int.MaxValue), Traced(1)))
              .value
              .futureValueUS
              .toList shouldBe List(Int.MaxValue.toString, "1")
          }

          "default to estimating one data-size unit per item" in {
            val requests = TrieMap.empty[Vector[K], Unit]
            val batcher = BatchAggregator(
              processorFor { items =>
                requests.put(items.iterator.map(_.value).toVector, ())
                defaultBatchGetter(items)
              },
              config,
              maxDataSizeHintO = Some(PositiveInt.tryCreate(2)),
            )

            // Without a custom estimator, these large key values still cost only one unit each.
            batcher
              .runMany(NonEmpty(Seq, Traced(100), Traced(200), Traced(300)))
              .futureValueUS
              .toList shouldBe
              List("100", "200", "300")
            requests.keys.foreach(_.size should be <= 2)
          }

          "not evaluate the estimator when the data-size limit is disabled" in {
            val batcher = BatchAggregator(
              processorFor(defaultBatchGetter),
              config,
              estimateDataSizeOfItem = (_: K) => fail("Estimator must not be evaluated"),
            )

            batcher.run(100).futureValueUS shouldBe "100"
            batcher
              .runInSameBatch(NonEmpty(Seq, Traced(200), Traced(300)))
              .value
              .futureValueUS
              .toList shouldBe
              List("200", "300")
            batcher.runMany(NonEmpty(Seq, Traced(400), Traced(500))).futureValueUS.toList shouldBe
              List("400", "500")
          }
        }
      }
    }

    "invoked with runMany for multiple items" should {

      "efficiently batch items when slots are available" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()

        val requestsCountPerSize = TrieMap[Int, Int]()
        val aggregator =
          aggregatorWithDefaults(
            maximumInFlight = 2,
            batchGetter = batchGetterWithCounter(requestsCountPerSize, blocker.futureUS),
          )

        // Test with 12 items, should create batches of 5, 5, 2 (maximumBatchSize = 5)
        val items = NonEmpty.from(0 to 11).value.map(Traced(_))
        val resultF = aggregator.runMany(items)

        blocker.success(UnlessShutdown.unit)

        val result = resultF.futureValueUS
        result.toList shouldBe (0 to 11).map(_.toString).toList

        // Should have executed as [0..4], [5..9], [10,11]
        requestsCountPerSize.toMap shouldBe Map(
          5 -> 2, // Two batches of 5 items
          2 -> 1, // One batch of 2 items
        )
      }

      "fill existing queued batches with runMany items" in {
        val blocker = PromiseUnlessShutdown.unsupervised[Unit]()
        val batchSizes = scala.collection.mutable.ListBuffer[Int]()

        val processor =
          new BatchAggregator.Processor[K, V] {
            override def kind: String = "item"
            override def logger: TracedLogger = BatchAggregatorTest.this.logger
            override def executeBatch(items: NonEmpty[Seq[Traced[K]]])(implicit
                traceContext: TraceContext,
                callerCloseContext: CloseContext,
            ): FutureUnlessShutdown[immutable.Iterable[V]] = {
              scala.concurrent.blocking {
                batchSizes.synchronized(batchSizes += items.size)
              }
              blocker.futureUS.map(_ => items.toList.map(item => defaultKeyToValue(item.value)))
            }
            override def prettyItem: Pretty[K] = implicitly
          }

        val aggregator = new BatchAggregatorImpl(
          processor,
          maximumInFlight = 1,
          maximumBatchSize = PositiveNumeric.tryCreate(4), // Maximum batch size is 4
        )

        // First, occupy the slot with a single item
        val firstItemF = aggregator.run(99)

        // Create partial batches explicitly using runInSameBatch
        // These will queue as separate batches of sizes 3, 3, 3, 2
        val batch1F = aggregator.runInSameBatch(
          NonEmpty.from(0 to 2).map(_.map(Traced(_))).getOrElse(fail())
        )
        val batch2F = aggregator.runInSameBatch(
          NonEmpty.from(3 to 5).map(_.map(Traced(_))).getOrElse(fail())
        )
        val batch3F = aggregator.runInSameBatch(
          NonEmpty.from(6 to 8).map(_.map(Traced(_))).getOrElse(fail())
        )
        val batch4F = aggregator.runInSameBatch(
          NonEmpty.from(9 to 10).map(_.map(Traced(_))).getOrElse(fail())
        )

        // Now call runMany with 5 items
        // Expected: all 5 items will fill existing batches
        // Result should be batches of sizes: 1 (first item), 4, 4, 4, 4
        val runManyItems = NonEmpty.from(11 to 15).map(_.map(Traced(_))).getOrElse(fail())
        val runManyF = aggregator.runMany(runManyItems)

        // Release blocker
        blocker.success(UnlessShutdown.unit)

        // Verify all items complete
        firstItemF.futureValueUS shouldBe "99"

        // Verify batch results
        batch1F shouldBe a[Right[?, ?]]
        batch2F shouldBe a[Right[?, ?]]
        batch3F shouldBe a[Right[?, ?]]
        batch4F shouldBe a[Right[?, ?]]

        batch1F.getOrElse(fail()).futureValueUS.toList shouldBe List("0", "1", "2")
        batch2F.getOrElse(fail()).futureValueUS.toList shouldBe List("3", "4", "5")
        batch3F.getOrElse(fail()).futureValueUS.toList shouldBe List("6", "7", "8")
        batch4F.getOrElse(fail()).futureValueUS.toList shouldBe List("9", "10")

        runManyF.futureValueUS.toList shouldBe (11 to 15).map(_.toString).toList

        // Should have executed as [99], [0,1,2,11], [3,4,5,12], [6,7,8,13], [9,10,14,15]
        // Batch sizes should be: 1 (first item), then 4, 4, 4, 4
        // The runMany items fill the first batches and create a new batch (4)
        batchSizes.toList shouldBe List(1, 4, 4, 4, 4)
      }
    }
  }
}
