// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import com.digitalasset.canton.ProtoDeserializationError.ValueConversionError
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.validation.ProtoUnvalidatedDuration
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.google.protobuf.duration.Duration as PbDuration
import org.scalatest.wordspec.AnyWordSpec

class SequencingParametersTest extends AnyWordSpec with BftSequencerBaseTest {

  private val proto = SequencingParameters.Default.toProto31

  private val allPvvs = Seq(
    ProtocolVersionValidation.PV(synchronizerProtocolVersion),
    ProtocolVersionValidation.NoValidation,
    ProtocolVersionValidation.AlwaysValidation,
  )

  // Seconds and nanos that overflow a long when normalized into a java Duration
  private val beyondJavaDuration = PbDuration(seconds = Long.MaxValue, nanos = Int.MaxValue)
  // Fits a java Duration, but not the nanoseconds of a FiniteDuration (about 292 years)
  private val beyondFiniteDuration = PbDuration(seconds = Long.MaxValue, nanos = 0)

  "SequencingParameters" should {
    "round-trip through its proto" in {
      forEvery(allPvvs) { pvv =>
        SequencingParameters.fromProto31(pvv, proto).value shouldBe SequencingParameters.Default
      }
    }

    "expose its durations only through ProtoValidation" in {
      // Guards the field_transformation in the synchronizer package.proto
      proto.pbftViewChangeTimeout.value shouldBe a[ProtoUnvalidatedDuration]
    }

    "reject durations that are out of range under every pvv, naming the field" in {
      val hostile = Seq(
        "pbftViewChangeTimeout" -> proto.withPbftViewChangeTimeout(beyondJavaDuration),
        "pbftViewChangeTimeoutStep" -> proto.withPbftViewChangeTimeoutStep(beyondJavaDuration),
        "pbftViewChangeTimeoutStep" -> proto.withPbftViewChangeTimeoutStep(beyondFiniteDuration),
        "pbftViewChangeTimeoutUpperBound" ->
          proto.withPbftViewChangeTimeoutUpperBound(beyondFiniteDuration),
      )

      forEvery(allPvvs) { pvv =>
        forEvery(hostile) { case (field, hostileProto) =>
          SequencingParameters.fromProto31(pvv, hostileProto).left.value should matchPattern {
            case ValueConversionError(`field`, _) =>
          }
        }
      }
    }
  }
}
