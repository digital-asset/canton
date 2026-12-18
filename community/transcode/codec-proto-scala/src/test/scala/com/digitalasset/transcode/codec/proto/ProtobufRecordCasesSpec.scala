// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.proto

import com.daml.ledger.api.v2.value.Value.Sum
import com.digitalasset.transcode.schema.{DynamicValue, FieldName, Identifier}
import com.digitalasset.transcode.utils.codecspec.CodecCommonSpec
import com.digitalasset.transcode.{Codec, MissingFieldsException}

class ProtobufCodecWithoutAllowMissingFieldsSpec extends CodecCommonSpec[Value]:

  val schemaProcessor = ProtobufCodecConfigured(allowMissingFields = false)

  val codec = schemaProcessor.constructor(
    Identifier.fromString("#aa:aa:aa"),
    Seq(),
    schemaProcessor.record(
      Seq(
        FieldName("required_field") -> schemaProcessor.int64,
        FieldName("required_party_field") -> schemaProcessor.party,
        FieldName("optional_field") -> schemaProcessor.optional(schemaProcessor.text),
      )
    ),
  )

  "ProtobufCodecConfigured(allowMissingFields = false)" - {
    autoTests()
    "required record field not present" in {
      val truncatedRecord = Value(
        Sum.Record(
          Record(
            fields = Seq(
              RecordField(
                label = "required_field",
                value = Some(Value(Sum.Int64(7))),
              )
            )
          )
        )
      )
      val exception = intercept[MissingFieldsException](decode(truncatedRecord, codec))
      exception.getMessage should include("required_party_field")
    }
    "multiple required record fields not present" in {
      val truncatedRecord = Value(
        Sum.Record(
          Record(
            fields = Seq.empty
          )
        )
      )
      val exception = intercept[MissingFieldsException](decode(truncatedRecord, codec))
      exception.missingFields shouldBe Set("required_field", "required_party_field")
    }
    "extra field in record is ignored" in {
      val recordWithExtraField = Value(
        Sum.Record(
          Record(
            fields = Seq(
              RecordField(
                label = "required_field",
                value = Some(Value(Sum.Int64(9))),
              ),
              RecordField(
                label = "required_party_field",
                value = Some(Value(Sum.Party("some_party"))),
              ),
              RecordField(
                label = "optional_field",
                value = Some(Value(Sum.Optional(Optional(Some(Value(Sum.Text("hello"))))))),
              ),
              RecordField(
                label = "unexpected_extra_field",
                value = Some(Value(Sum.Text("should be ignored"))),
              ),
            )
          )
        )
      )
      val expected = DynamicValue.Record(
        DynamicValue.Int64(9),
        DynamicValue.Party("some_party"),
        DynamicValue.Optional(Some(DynamicValue.Text("hello"))),
      )
      assertSameDynamicValue("decoding", decode(recordWithExtraField, codec), expected)
    }
  }

  def decode[T](
      value: Value,
      codec0: T,
  )(using conv: Conversion[T, Codec[Value]]): DynamicValue =
    val codec = conv(codec0)
    val decodedValue = codec.toDynamicValue(value)
    decodedValue
