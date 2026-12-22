// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.duration.DurationInt

class RecentKeySuppressorTest extends AnyWordSpec with BaseTest {

  "RecentKeySuppressor" should {
    "suppress recently used keys" in {
      var simulatedTime = 0L
      val suppressor = new RecentKeySuppressor[String](
        suppressionWindow = 1.second,
        cleanUpPeriodOfUsage = PositiveInt.tryCreate(10),
        keyValid = _ => true,
        currentTimeInNanon = () => simulatedTime,
      )

      suppressor.markKeyAsUsed("key1")
      suppressor.isSuppressed("key1") shouldBe true

      suppressor.isSuppressed("key2") shouldBe false

      simulatedTime += 1.second.toNanos
      suppressor.isSuppressed("key1") shouldBe false
    }

    "clean up stale keys" in {
      var simulatedTime = 0L
      val suppressor = new RecentKeySuppressor[String](
        suppressionWindow = 1.second,
        cleanUpPeriodOfUsage = PositiveInt.tryCreate(2),
        keyValid = _ => true,
        currentTimeInNanon = () => simulatedTime,
      )

      suppressor.markKeyAsUsed("key1")
      simulatedTime += 2.second.toNanos
      suppressor.markKeyAsUsed("key2")
      suppressor.toMap should contain key "key1"
      suppressor.toMap should contain key "key2"

      // Trigger cleanup
      (0 until 2).foreach { _ =>
        suppressor.isSuppressed("key3")
      }
      suppressor.toMap should not contain key("key1")
      suppressor.toMap should contain key "key2"
    }
  }
}
