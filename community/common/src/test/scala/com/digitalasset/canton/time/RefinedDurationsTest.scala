// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.time

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.ProtoDeserializationError.ValueConversionError
import com.digitalasset.canton.version.ProtocolVersionValidation.{
  AlwaysValidation,
  NoValidation,
  PV,
}
import com.google.protobuf.duration.Duration as PbDuration
import org.scalatest.wordspec.AnyWordSpec

import java.time.Duration

class RefinedDurationsTest extends AnyWordSpec with BaseTest {
  lazy val zero = Duration.ZERO
  lazy val oneSec = Duration.ofSeconds(1)

  "NonNegativeFiniteDuration" should {
    "have create method" in {
      Seq(zero, oneSec, Duration.ofMillis(1)).foreach { d =>
        NonNegativeFiniteDuration.create(d).value.unwrap shouldBe d
      }

      NonNegativeFiniteDuration.create(Duration.ofSeconds(-1)).left.value shouldBe a[String]
    }
  }

  "NonNegativeSeconds" should {
    "have create method" in {
      Seq(zero, oneSec).foreach { d =>
        NonNegativeFiniteDuration.create(d).value.unwrap shouldBe d
      }

      NonNegativeSeconds.create(Duration.ofSeconds(-1)).left.value shouldBe a[String]
      NonNegativeSeconds.create(Duration.ofMillis(1)).left.value shouldBe a[String]
    }
  }

  "PositiveSeconds" should {
    "have create method" in {
      NonNegativeFiniteDuration.create(oneSec).value.unwrap shouldBe oneSec

      PositiveSeconds.create(Duration.ofSeconds(-1)).left.value shouldBe a[String]
      PositiveSeconds.create(zero).left.value shouldBe a[String]
      PositiveSeconds.create(Duration.ofMillis(1)).left.value shouldBe a[String]
    }
  }

  "fromProtoPrimitive" should {
    val pvvs = Seq(AlwaysValidation, NoValidation, PV(testedProtocolVersion))

    "validate, convert and refine a proto duration" in {
      forEvery(pvvs) { pvv =>
        PositiveSeconds
          .fromProtoPrimitive(pvv, "f", PbDuration(seconds = 1, nanos = 0))
          .value
          .unwrap shouldBe oneSec
      }
    }

    "reject a duration under every pvv, naming the field" in {
      forEvery(pvvs) { pvv =>
        forEvery(
          Seq(
            // does not fit a java Duration
            PbDuration(seconds = Long.MaxValue, nanos = Int.MaxValue),
            // fails the refinement
            PbDuration(seconds = 0, nanos = 0),
          )
        ) { rejected =>
          PositiveSeconds.fromProtoPrimitive(pvv, "f", rejected).left.value should
            matchPattern { case ValueConversionError("f", _) => }
        }
      }
    }
  }
}
