// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.util

import com.daml.ledger.api.v2.value.Value.Sum as VSum
import com.digitalasset.canton.ledger.api.util.TimestampConversion.*
import com.digitalasset.daml.lf.data.Time
import org.scalacheck.Gen
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.{Checkers, ScalaCheckDrivenPropertyChecks}

import java.time.Instant

class TimestampConversionSpec
    extends AnyWordSpec
    with Matchers
    with Checkers
    with ScalaCheckDrivenPropertyChecks
    with EitherValues {
  import TimestampConversionSpec.*

  "fromLf" when {
    "given a value in specified range" should {
      "be retracted by toLf" in forAll(lfTimestampGen) { ts =>
        TimestampConversionUtils.toLf(fromLf(ts), ConversionMode.Exact).value shouldBe ts
      }
    }
  }
}

object TimestampConversionSpec {
  import org.scalacheck.{Arbitrary, Shrink}
  import Arbitrary.arbitrary

  val timestampGen: Gen[VSum.Timestamp] = arbitrary[Long] map VSum.Timestamp.apply
  implicit val timestampArb: Arbitrary[VSum.Timestamp] = Arbitrary(timestampGen)
  implicit val timestampShrink: Shrink[VSum.Timestamp] =
    Shrink(ts => Shrink.shrink(ts.value) map VSum.Timestamp.apply)

  def timeGen(min: Instant, max: Instant, microsOnly: Boolean): Gen[Instant] =
    Gen
      .zip(
        Gen.choose(min.getEpochSecond, max.getEpochSecond),
        if (microsOnly) Gen.choose(0L, 999999).map(_ * 1000)
        else Gen.choose(0L, 999999999),
      )
      .map { case (s, n) => Instant.ofEpochSecond(s, n) }

  val anyMicroTime: Gen[Instant] = timeGen(Instant.MIN, Instant.MAX, microsOnly = true)

  val anyTimeInRange: Gen[Instant] = timeGen(MIN, MAX, microsOnly = false)

  val anyMicroInRange: Gen[Instant] =
    timeGen(MIN, MAX, microsOnly = true)

  val lfTimestampGen: Gen[Time.Timestamp] = Gen.choose(
    Time.Timestamp.MinValue.micros,
    Time.Timestamp.MaxValue.micros,
  ) map Time.Timestamp.assertFromLong
}
