// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import org.scalatest.wordspec.AnyWordSpec

class ErrorUtilTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  "invalidStateOnLeftAsyncShutdown" should {
    "return the right value" in {
      ErrorUtil
        .invalidStateOnLeftAsyncShutdown(Right(42): Either[String, Int])("context")
        .futureValueUS shouldBe 42
    }

    "fail with an IllegalStateException and log an error on a left value" in {
      val failure = loggerFactory.assertLogs(
        ErrorUtil
          .invalidStateOnLeftAsyncShutdown(Left("boom"): Either[String, Int])("context")
          .failOnShutdown
          .failed
          .futureValue,
        entry => {
          entry.errorMessage should include("An internal error has occurred.")
          entry.throwable.value.getMessage shouldBe "context: boom"
        },
      )
      failure shouldBe an[IllegalStateException]
      failure.getMessage shouldBe "context: boom"
    }
  }
}
