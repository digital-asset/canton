// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.Id
import cats.data.EitherT
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.util.FutureInstances.*
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*

class MonadUtilTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  "sequential traverse" should {

    "return results in the order of the original seq" in {
      val xs = List(1, 2, 3)
      val result = MonadUtil.sequentialTraverse(xs)(x => x: Id[Int])
      result shouldEqual xs
    }

    "perform processing in the order of the original seq" in {
      val xs = List(1, 2, 3)
      val seen = mutable.ListBuffer.empty[Int]
      MonadUtil.sequentialTraverse(xs) { x =>
        seen += x
        x: Id[Int]
      }
      seen.toList shouldEqual xs
    }
  }

  "unbounded parallel traverse" should {

    // Returns a function that completes only after it has been called n times. It can therefore
    // only finish if all n effects are started before any of them completes; a sequential
    // traversal would time out waiting on the first element.
    def completesOnceAllStarted(n: Int): Int => Future[Int] = {
      val started = new AtomicInteger(0)
      val allStarted = Promise[Unit]()
      x => {
        if (started.incrementAndGet() == n) allStarted.trySuccess(()).discard
        allStarted.future.map(_ => x)
      }
    }

    "return results in the order of the original seq" in {
      val xs = List(1, 2, 3)
      MonadUtil.parTraverseUnbounded(xs)(x => Future(x + 1)).futureValue shouldEqual List(2, 3, 4)
    }

    "start all effects before any of them completes" in {
      val n = 5
      val result = MonadUtil.parTraverseUnbounded((1 to n).toList)(completesOnceAllStarted(n))
      result.futureValue shouldEqual (1 to n).toList
    }

    "run all effects in the _ variant" in {
      val seen = new AtomicInteger(0)
      MonadUtil
        .parTraverseUnbounded_(List(1, 2, 3))(x => Future(seen.addAndGet(x)))
        .futureValue shouldEqual (())
      seen.get() shouldEqual 6
    }

    "start all effects before any of them completes in the _ variant" in {
      val n = 5
      MonadUtil
        .parTraverseUnbounded_((1 to n).toList)(completesOnceAllStarted(n))
        .futureValue shouldEqual (())
    }

    "start all effects of parFlatTraverseUnbounded before any completes and flatten the results" in {
      val n = 5
      val effect = completesOnceAllStarted(n)
      MonadUtil
        .parFlatTraverseUnbounded((1 to n).toList)(x => effect(x).map(y => List(y, y * 10)))
        .futureValue shouldEqual List(1, 10, 2, 20, 3, 30, 4, 40, 5, 50)
    }

    "start all effects of parTraverseFilterUnbounded before any completes and drop the None results" in {
      val n = 5
      val effect = completesOnceAllStarted(n)
      MonadUtil
        .parTraverseFilterUnbounded((1 to n).toList)(x =>
          effect(x).map(y => Option.when(y % 2 == 0)(y))
        )
        .futureValue shouldEqual List(2, 4)
    }

    "start all effects of parFilterAUnbounded before any completes and keep the elements that pass" in {
      val n = 5
      val effect = completesOnceAllStarted(n)
      MonadUtil
        .parFilterAUnbounded((1 to n).toList)(x => effect(x).map(_ % 2 == 1))
        .futureValue shouldEqual List(1, 3, 5)
    }
  }

  "bounded parallel traverse" should {

    val limit = PositiveInt.tryCreate(2)

    // Each effect completes only when the test completes its promise, so the test decides when
    // the running effects finish. The tests assert that nothing beyond the limit starts while
    // `limit` effects are running. A traversal that exceeded the limit could pass these checks by
    // chance, but a correct one can never fail them.
    final class Controlled(n: Int) {
      val promises: Map[Int, Promise[Int]] = (1 to n).map(_ -> Promise[Int]()).toMap
      private val startedQueue = new ConcurrentLinkedQueue[Int]()

      def effect(x: Int): Future[Int] = {
        startedQueue.add(x).discard
        promises(x).future
      }

      def started: Set[Int] = startedQueue.asScala.toSet

      def completeAll(): Unit = promises.foreach { case (x, p) => p.trySuccess(x).discard }
    }

    "return results in the order of the original seq" in {
      MonadUtil
        .parTraverseWithLimit(limit)((1 to 5).toList)(x => Future(x + 1))
        .futureValue shouldEqual List(2, 3, 4, 5, 6)
    }

    "return an empty result for an empty input" in {
      MonadUtil
        .parTraverseWithLimit(limit)(List.empty[Int])(x => Future(x))
        .futureValue shouldEqual Seq.empty
    }

    "not start more effects than the limit while the running ones are incomplete" in {
      val c = new Controlled(4)
      val result = MonadUtil.parTraverseWithLimit(limit)((1 to 4).toList)(c.effect)

      eventually()(c.started shouldEqual Set(1, 2))
      always(durationOfSuccess = 200.milliseconds)(c.started shouldEqual Set(1, 2))

      c.completeAll()
      result.futureValue shouldEqual List(1, 2, 3, 4)
      c.started shouldEqual Set(1, 2, 3, 4)
    }

    "not start more effects than the limit in the _ variant" in {
      val c = new Controlled(4)
      val result = MonadUtil.parTraverseWithLimit_(limit)((1 to 4).toList)(c.effect)

      eventually()(c.started shouldEqual Set(1, 2))
      always(durationOfSuccess = 200.milliseconds)(c.started shouldEqual Set(1, 2))

      c.completeAll()
      result.futureValue shouldEqual (())
      c.started shouldEqual Set(1, 2, 3, 4)
    }

    "not start later groups after a failed future" in {
      val started = new ConcurrentLinkedQueue[Int]()
      val result = MonadUtil.parTraverseWithLimit(limit)((1 to 6).toList) { x =>
        started.add(x).discard
        if (x == 1) Future.failed(new RuntimeException("boom")) else Future.successful(x)
      }
      result.failed.futureValue.getMessage shouldBe "boom"
      always(durationOfSuccess = 200.milliseconds)(started.asScala.toSet shouldEqual Set(1, 2))
    }

    "not start later groups after a Left" in {
      val started = new ConcurrentLinkedQueue[Int]()
      val result = MonadUtil.parTraverseWithLimit(limit)((1 to 6).toList) { x =>
        started.add(x).discard
        EitherT.fromEither[Future](if (x == 1) Left("boom") else Right(x))
      }
      result.value.futureValue shouldBe Left("boom")
      always(durationOfSuccess = 200.milliseconds)(started.asScala.toSet shouldEqual Set(1, 2))
    }
  }
}
