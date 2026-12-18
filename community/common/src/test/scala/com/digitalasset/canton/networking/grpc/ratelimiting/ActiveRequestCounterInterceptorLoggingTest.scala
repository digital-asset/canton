// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.networking.grpc.ratelimiting

import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.daml.metrics.grpc.DamlGrpcServerMetrics
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.logging.NamedEventCapturingLogger
import com.digitalasset.canton.tracing.TraceContext
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** The rejection logging of [[ActiveRequestCounterInterceptor]], which throttles the same way as
  * [[IpAwareRateLimitInterceptor]] does, see [[IpAwareRateLimitInterceptorLoggingTest]].
  */
class ActiveRequestCounterInterceptorLoggingTest extends AnyWordSpec with Matchers {

  private implicit val traceContext: TraceContext =
    TraceContext.createNew(classOf[ActiveRequestCounterInterceptorLoggingTest].getSimpleName)

  private val method = "com.example.Service/Method"

  /** Constructing the interceptor logs the limit of every configured method, so the queue is
    * drained before the test looks at what the rejection logging put into it.
    */
  private def interceptor(
      capturingLogger: NamedEventCapturingLogger,
      maxLoggingRatePerSecond: Int,
  ): ActiveRequestCounterInterceptor = {
    val interceptor = new ActiveRequestCounterInterceptor(
      api = "test-api",
      initialLimits = Map(method -> NonNegativeInt.one),
      warnOnUnconfiguredLimits = false,
      maxLoggingRatePerSecond = NonNegativeInt.tryCreate(maxLoggingRatePerSecond),
      metrics = new DamlGrpcServerMetrics(NoOpMetricsFactory, "test-api"),
      loggerFactory = capturingLogger,
    )
    capturingLogger.eventQueue.clear()
    interceptor
  }

  "ActiveRequestCounterInterceptor rejection logging" should {

    "log nothing at all when the throttle is zero" in {
      val capturingLogger = new NamedEventCapturingLogger(getClass.getSimpleName)

      val limiter = interceptor(capturingLogger, maxLoggingRatePerSecond = 0)

      // without the guard the leaky bucket caps the count at -1, which is below the rate, so every
      // single rejection would be logged instead of none
      (1 to 5).foreach(_ => limiter.errorFactory(method, "10.0.0.1"))

      capturingLogger.eventQueue shouldBe empty
    }

    "log a rejection when the throttle allows it" in {
      val capturingLogger = new NamedEventCapturingLogger(getClass.getSimpleName)

      interceptor(capturingLogger, maxLoggingRatePerSecond = 10)
        .errorFactory(method, "10.0.0.1")

      capturingLogger.eventQueue.poll().message should include(method)
    }
  }
}
