// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util.api

import com.digitalasset.canton.LfTimestamp
import com.digitalasset.canton.ProtoDeserializationError.TimestampConversionError
import com.digitalasset.canton.ledger.api.util.{TimestampConversion, TimestampConversionUtils}
import com.google.protobuf.timestamp.Timestamp
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.time.{Clock, Instant}

class TimestampConversionTest extends AnyWordSpec with Matchers with EitherValues {

  private val instant = Clock.systemUTC().instant()
  private val timestamp = Timestamp(instant.getEpochSecond, instant.getNano)

  "toInstant" should {
    "convert proto Timestamps to Instant" in {
      TimestampConversion.toInstant(timestamp).value shouldEqual instant
    }

    "handle invalid proto Timestamps" in {
      val invalidTimestamp = Timestamp(Long.MaxValue, Int.MaxValue)
      TimestampConversion
        .toInstant(invalidTimestamp)
        .left
        .value shouldBe a[TimestampConversionError]
    }
  }

  "toLf" should {
    "convert proto Timestamps to LfTimestamp" in {
      val micros = Instant.parse("2026-12-03T10:15:30.123456Z")
      TimestampConversionUtils
        .toLf(TimestampConversion.fromInstant(micros), TimestampConversion.ConversionMode.Exact)
        .value shouldBe LfTimestamp.assertFromInstant(micros)
    }

    "handle invalid proto Timestamps" in {
      val invalidTimestamp = Timestamp(Long.MaxValue, Int.MaxValue)
      TimestampConversionUtils
        .toLf(invalidTimestamp, TimestampConversion.ConversionMode.HalfUp)
        .left
        .value shouldBe a[TimestampConversionError]
    }

    "handle invalid proto Timestamps larger than 9999 years" in {
      val invalidTimestamp = Timestamp(253402300800L, 0) // 10000-01-01T00:00:00Z
      TimestampConversionUtils
        .toLf(invalidTimestamp, TimestampConversion.ConversionMode.HalfUp)
        .left
        .value shouldBe a[TimestampConversionError]
    }

    "handle invalid proto Timestamps smaller than 0001 years" in {
      val invalidTimestamp = Timestamp(-62135596801L, 0) // 0000-12-31T23:59:59Z
      TimestampConversionUtils
        .toLf(invalidTimestamp, TimestampConversion.ConversionMode.HalfUp)
        .left
        .value shouldBe a[TimestampConversionError]
    }

    "handle invalid proto Timestamps with leftover sub-microsecond nanos in Exact mode" in {
      val invalidTimestamp = Timestamp(0, 1) // 1970-01-01T00:00:00.000000001Z
      TimestampConversionUtils
        .toLf(invalidTimestamp, TimestampConversion.ConversionMode.Exact)
        .left
        .value shouldBe a[TimestampConversionError]
    }

    "handle the proto Timestamp of Instant.MAX when HalfUp rounding overflows" in {
      // toInstant accepts this timestamp, but rounding it up exceeds Instant.MAX
      val maxTimestamp = TimestampConversion.fromInstant(Instant.MAX)
      TimestampConversion.toInstant(maxTimestamp).value shouldBe Instant.MAX
      TimestampConversionUtils
        .toLf(maxTimestamp, TimestampConversion.ConversionMode.HalfUp)
        .left
        .value shouldBe a[TimestampConversionError]
    }
  }

  "fromInstant" should {
    "convert Instants to proto Timestamps" in {
      TimestampConversion.fromInstant(instant) shouldEqual timestamp
    }
  }
}
