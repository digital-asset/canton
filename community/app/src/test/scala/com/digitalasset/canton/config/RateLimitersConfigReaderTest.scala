// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.logging.ErrorLoggingContext
import org.scalatest.wordspec.AnyWordSpec
import pureconfig.ConfigSource

class RateLimitersConfigReaderTest extends AnyWordSpec with BaseTest {

  private implicit val readerErrorLoggingContext: ErrorLoggingContext =
    ErrorLoggingContext.forClass(loggerFactory, getClass)

  private val readers = new CantonConfig.ConfigReaders()
  import readers.*

  "reading rate-limiting" should {

    "read the limits of a method and of a client IP network" in {
      // The keys of rate-limiters and of attribute-overrides contain dots and slashes, which
      // HOCON reads as path separators, so an operator has to quote them.
      val config = ConfigSource
        .string("""
          |default { rate-per-second = 100 }
          |rate-limiters {
          |  "com.digitalasset.canton.Service/Method" {
          |    rate-per-second = 5
          |    per-client-ip {
          |      limit { rate-per-second = 2 }
          |      attribute-overrides { "10.0.0.0/8" { rate-per-second = 50 } }
          |    }
          |  }
          |}
          |global { rate-per-second = 200 }
          |client-ip-headers = ["x-forwarded-for"]
          |""".stripMargin)
        .load[RateLimitersConfig]
        .value

      config.default.ratePerSecond shouldBe 100
      config.global.ratePerSecond shouldBe 200
      config.clientIpHeaders shouldBe Seq("x-forwarded-for")

      val method = config.forRateLimiter("com.digitalasset.canton.Service/Method")
      method.ratePerSecond shouldBe 5
      method.perClientIp.limit.ratePerSecond shouldBe 2
      method.perClientIp.attributeOverrides("10.0.0.0/8").ratePerSecond shouldBe 50
    }

    "fall back to the defaults of the ported splice config" in {
      val config = ConfigSource.string("{}").load[RateLimitersConfig].value

      config shouldBe RateLimitersConfig()
      config.clientIpHeaders shouldBe RateLimitersConfig.DefaultClientIpHeaders
      config.forRateLimiter("com.digitalasset.canton.Service/Method") shouldBe config.default
    }

    "read the logging throttle and default it to the one of the active request limits" in {
      ConfigSource
        .string("throttle-logging-rate-per-second = 3")
        .load[RateLimitersConfig]
        .value
        .throttleLoggingRatePerSecond shouldBe NonNegativeInt.tryCreate(3)

      RateLimitersConfig().throttleLoggingRatePerSecond shouldBe
        ActiveRequestLimitsConfig().throttleLoggingRatePerSecond
    }

    "reject a key that is not part of the config" in {
      ConfigSource
        .string("""{ rate-per-second = 100 }""")
        .load[RateLimitersConfig]
        .left
        .value
        .toString should include("rate-per-second")
    }
  }
}
