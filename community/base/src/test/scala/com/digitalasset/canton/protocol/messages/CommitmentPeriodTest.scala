// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import com.digitalasset.canton.data.CantonTimestamp
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class CommitmentPeriodTest extends AnyWordSpec with Matchers {

  "The `overlaps` method" should {
    val t10 = CantonTimestamp.ofEpochSecond(10)
    val t12 = CantonTimestamp.ofEpochSecond(10)
    val t15 = CantonTimestamp.ofEpochSecond(15)
    val t18 = CantonTimestamp.ofEpochSecond(18)
    val t20 = CantonTimestamp.ofEpochSecond(20)
    val t30 = CantonTimestamp.ofEpochSecond(30)

    val t10ToT20 = CommitmentPeriod.tryCreate(t10, t20)
    val t12ToT15 = CommitmentPeriod.tryCreate(t12, t15)
    val t12ToT18 = CommitmentPeriod.tryCreate(t12, t18)
    val t15ToT20 = CommitmentPeriod.tryCreate(t15, t20)
    val t20ToT30 = CommitmentPeriod.tryCreate(t20, t30)

    "return true for the same period" in {
      t10ToT20.overlaps(t10ToT20) shouldBe true
    }

    "return false for disjoint periods" in {
      t10ToT20.overlaps(t20ToT30) shouldBe false
      t20ToT30.overlaps(t10ToT20) shouldBe false
    }

    "return true for period within another period" in {
      t10ToT20.overlaps(t12ToT15) shouldBe true
      t12ToT15.overlaps(t10ToT20) shouldBe true
    }

    "return true for periods having a common shared period on either side" in {
      t12ToT18.overlaps(t15ToT20) shouldBe true
      t15ToT20.overlaps(t12ToT18) shouldBe true
    }
  }

}
