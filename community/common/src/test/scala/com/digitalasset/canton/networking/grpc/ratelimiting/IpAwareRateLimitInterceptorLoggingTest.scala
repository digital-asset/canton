// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.networking.grpc.ratelimiting

import com.daml.metrics.api.MetricsContext
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.config.{PerClientIpRateLimitConfig, RateLimitersConfig}
import com.digitalasset.canton.logging.{NamedEventCapturingLogger, TracedLogger}
import com.digitalasset.canton.metrics.RateLimitMetrics
import com.digitalasset.canton.networking.grpc.ratelimiting.IpAwareRateLimitInterceptor.{
  AdmissionResult,
  RejectionReason,
}
import com.digitalasset.canton.tracing.TraceContext
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

/** The part of [[IpAwareRateLimitInterceptor]] that logs. It is tested here rather than next to the
  * interceptor, because a captured log needs
  * [[com.digitalasset.canton.logging.NamedEventCapturingLogger]], which lives in this module, and
  * because an emitted warning would fail the `checkErrors` step of a CI run.
  */
class IpAwareRateLimitInterceptorLoggingTest extends AnyWordSpec with Matchers {

  private implicit val traceContext: TraceContext =
    TraceContext.createNew(classOf[IpAwareRateLimitInterceptorLoggingTest].getSimpleName)

  private val method = "com.example.Service/Method"

  // a generous, effectively unbounded rate, so that nothing but the failure under test rejects
  private val ample = PerClientIpRateLimitConfig(ratePerSecond = 1000)

  // a scope id naming an interface that exists on no host, which makes the key computation throw,
  // see the rateLimitKey tests in IpAwareRateLimitInterceptorTest
  private val unresolvableIp = "fe80::1%eth999"

  private def interceptor(
      capturingLogger: NamedEventCapturingLogger,
      maxLoggingRatePerSecond: Int = 10,
  ): IpAwareRateLimitInterceptor =
    new IpAwareRateLimitInterceptor(
      RateLimitersConfig(default = ample, global = ample),
      maxLoggingRatePerSecond = NonNegativeInt.tryCreate(maxLoggingRatePerSecond),
      RateLimitMetrics(
        NoOpMetricsFactory,
        TracedLogger(getClass, capturingLogger),
      )(MetricsContext.Empty),
      capturingLogger,
    )

  "IpAwareRateLimitInterceptor.guardedAdmit" should {

    "reject instead of propagating an exception from the key computation" in {
      val capturingLogger = new NamedEventCapturingLogger(getClass.getSimpleName)
      val interceptor = this.interceptor(capturingLogger)

      interceptor.guardedAdmit(method, Some(unresolvableIp)) shouldBe
        AdmissionResult.Rejected(RejectionReason.Internal)

      val logged = capturingLogger.eventQueue.poll()
      logged.level shouldBe Level.WARN
      logged.message shouldBe s"Failed to rate limit a call to $method, rejecting it"
      logged.throwable.map(_.getMessage) shouldBe Some("No such interface: 'eth999'")

      // only the first failure carries a stack trace, so that a flood of requests cannot become a
      // flood of them
      interceptor.guardedAdmit(method, Some(unresolvableIp)) shouldBe
        AdmissionResult.Rejected(RejectionReason.Internal)
      capturingLogger.eventQueue shouldBe empty
    }
  }

  "IpAwareRateLimitInterceptor.logRejection" should {

    "log nothing at all when the throttle is zero" in {
      val capturingLogger = new NamedEventCapturingLogger(getClass.getSimpleName)
      val interceptor = this.interceptor(capturingLogger, maxLoggingRatePerSecond = 0)

      // without the guard the leaky bucket caps the count at -1, which is below the rate, so every
      // single rejection would be logged instead of none
      (1 to 5).foreach(_ =>
        interceptor.logRejection(method, "10.0.0.1", RejectionReason.Global)(traceContext)
      )

      capturingLogger.eventQueue shouldBe empty
    }

    "log a rejection when the throttle allows it" in {
      val capturingLogger = new NamedEventCapturingLogger(getClass.getSimpleName)
      val interceptor = this.interceptor(capturingLogger)

      interceptor.logRejection(method, "10.0.0.1", RejectionReason.Global)(traceContext)

      capturingLogger.eventQueue should not be empty
    }
  }
}
