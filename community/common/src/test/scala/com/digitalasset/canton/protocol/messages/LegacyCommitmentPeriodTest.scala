// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.data.{CantonTimestamp, CantonTimestampSecond}
import com.digitalasset.canton.time.PositiveSeconds
import org.scalatest.wordspec.AnyWordSpec

class LegacyCommitmentPeriodTest extends AnyWordSpec with BaseTest {

  private val oneSecond = PositiveSeconds.tryOfSeconds(1)

  "create" should {
    "compute the end of the period" in {
      val period = LegacyCommitmentPeriod
        .create(CantonTimestamp.Epoch, PositiveSeconds.tryOfSeconds(5), oneSecond)
        .value

      period.fromExclusive shouldBe CantonTimestampSecond.Epoch
      period.toInclusive shouldBe CantonTimestampSecond.ofEpochSecond(5)
    }

    "fail instead of throwing when the period ends after the maximal timestamp" in {
      LegacyCommitmentPeriod
        .create(CantonTimestampSecond.MaxValue.forgetRefinement, oneSecond, oneSecond)
        .left
        .value should include("out of bound Timestamp")
    }
  }
}
