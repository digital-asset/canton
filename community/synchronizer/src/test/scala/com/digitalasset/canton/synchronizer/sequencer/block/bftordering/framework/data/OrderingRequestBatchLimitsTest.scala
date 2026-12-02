// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.protocol.{BftOrdererLimits, BftOrdererLimitsView}
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochNumber
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.validation.{ProtoUnvalidatedTimestamp, ProtoValidation}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import org.scalatest.wordspec.AnyWordSpec

import java.time.Instant

class OrderingRequestBatchLimitsTest extends AnyWordSpec with BftSequencerBaseTest {

  private val bound = 3
  private val limits = BftOrdererLimitsView.default.copy(
    limits = BftOrdererLimits.default.copy(maxOrderingRequests = PositiveInt.three)
  )

  private val enforcing = ProtocolVersionValidation.PV(ProtocolVersion.dev)

  private def batchWith(requests: Int) =
    OrderingRequestBatch
      .create(
        Seq.fill(requests)(
          Traced(
            OrderingRequest(
              tag = BlockFormat.SendTag,
              messageId = "aMessageId",
              payload = ByteString.copyFromUtf8("payload"),
              orderingStartInstant = None,
            )
          )(TraceContext.empty)
        ),
        EpochNumber.First,
      )
      .toProtoV30

  private def parse(requests: Int, pvv: ProtocolVersionValidation = enforcing) =
    OrderingRequestBatch.fromProtoV30(pvv, limits, batchWith(requests))

  "OrderingRequestBatch" should {
    "accept exactly the bound and reject bound + 1 for ordering_requests" in {
      parse(bound) shouldBe a[Right[?, ?]]

      parse(bound + 1) should matchPattern {
        case Left(ProtoDeserializationError.InvariantViolation(Some("ordering_requests"), _)) =>
      }
    }

    "enforce the limit from the dev protocol version and with AlwaysValidation only" in {
      parse(bound + 1, ProtocolVersionValidation.AlwaysValidation) shouldBe a[Left[?, ?]]
      parse(bound + 1, enforcing) shouldBe a[Left[?, ?]]

      // Older (stable) protocol versions and NoValidation bypass the check
      parse(bound + 1, ProtocolVersionValidation.PV(ProtocolVersion.v37)) shouldBe a[Right[?, ?]]
      parse(bound + 1, ProtocolVersionValidation.PV(ProtocolVersion.v36)) shouldBe a[Right[?, ?]]
      parse(bound + 1, ProtocolVersionValidation.NoValidation) shouldBe a[Right[?, ?]]
    }

    "reject an ordering start instant that is out of range" in {
      val outOfRange = Timestamp(seconds = Long.MaxValue, nanos = 0)
      val batch = batchWith(1)
      val hostileBatch = batch.withOrderingRequests(
        batch.orderingRequests.map(_.withOrderingStartInstant(outOfRange))
      )

      forEvery(
        Seq(
          enforcing,
          ProtocolVersionValidation.NoValidation,
          ProtocolVersionValidation.AlwaysValidation,
        )
      ) { pvv =>
        OrderingRequestBatch.fromProtoV30(pvv, limits, hostileBatch) should matchPattern {
          case Left(
                ProtoDeserializationError.ValueConversionError("ordering_start_instant", _)
              ) =>
        }
      }
    }

    "expose the ordering start instant only through ProtoValidation" in {
      // Guards the field_transformation in the synchronizer package.proto: the field is a
      // ProtoUnvalidatedTimestamp, whose seconds and nanos cannot be read directly.
      val instant = Instant.parse("2026-11-24T10:15:30Z")
      val request = batchWith(1).orderingRequests
        .map(_.withOrderingStartInstant(Timestamp(instant.getEpochSecond, instant.getNano)))
        .loneElement

      request.orderingStartInstant.value shouldBe a[ProtoUnvalidatedTimestamp]

      ProtoValidation
        .validateTimestamp(request.orderingStartInstant.value, "ordering_start_instant", enforcing)
        .value shouldBe instant
    }
  }
}
