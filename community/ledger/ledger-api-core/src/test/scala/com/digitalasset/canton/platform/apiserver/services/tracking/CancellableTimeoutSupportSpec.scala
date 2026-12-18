// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.tracking

import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.{BaseTest, config}
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.ScheduledThreadPoolExecutor
import scala.concurrent.Promise
import scala.util.Failure

class CancellableTimeoutSupportSpec
    extends AnyFlatSpec
    with Matchers
    with Eventually
    with ScalaFutures
    with BaseTest {

  behavior of classOf[CancellableTimeoutSupport].getSimpleName

  it should "schedule a command entry task" in new TestFixture {
    override def run(): Unit = {
      val timeoutDuration = config.NonNegativeFiniteDuration.ofMillis(10L)
      val exception = new RuntimeException("on failure")
      val failure = Failure(exception)
      val promise = Promise[String]()

      cancellableTimeoutSupport.scheduleOnce(
        timeoutDuration,
        promise = promise,
        onTimeout = failure,
      )

      promise.future.failed.futureValue shouldBe exception
    }
  }

  it should "cancel a scheduled task on close" in new TestFixture {
    override def run(): Unit = {
      val timeoutDuration = config.NonNegativeFiniteDuration.ofMillis(100L)
      val exception = new RuntimeException("on failure")
      val failure = Failure(exception)
      val promise = Promise[String]()

      val scheduled = cancellableTimeoutSupport.scheduleOnce(
        timeoutDuration,
        promise = promise,
        onTimeout = failure,
      )

      scheduled.close()
      // Check that the task hasn't executed after the timeout duration expired
      Threading.sleep(1000L)
      promise.isCompleted shouldBe false
    }
  }

  it should "release cancelled tasks immediately instead of at their scheduled time" in new TestFixture {
    override def run(): Unit = {
      val longTimeout = config.NonNegativeFiniteDuration.ofHours(1L)
      val numberOfTasks = 1000

      val scheduledTasks = (1 to numberOfTasks).map(_ =>
        cancellableTimeoutSupport.scheduleOnce(
          longTimeout,
          promise = Promise[String](),
          onTimeout = Failure(new RuntimeException("on failure")),
        )
      )
      queueSize shouldBe numberOfTasks

      scheduledTasks.foreach(_.close())
      queueSize shouldBe 0
    }
  }

  private trait TestFixture {
    def run(): Unit

    private val scheduler = CancellableTimeoutSupport.newScheduler("test-timer", loggerFactory)
    val cancellableTimeoutSupport = new CancellableTimeoutSupportImpl(scheduler, loggerFactory)

    def queueSize: Int = scheduler match {
      case executor: ScheduledThreadPoolExecutor => executor.getQueue.size()
      case other => fail(s"Unexpected scheduler type ${other.getClass}")
    }

    run()
    scheduler.shutdownNow().discard
  }
}
