// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.json

import com.digitalasset.transcode.schema.*
import com.digitalasset.transcode.utils.codecspec.CodecCommonSpec
import io.circe.{Json, parser}

import java.math.BigDecimal

class JsonCodecSpec extends CodecCommonSpec[Json]:
  override val schemaProcessor = JsonCodec()

  private def str(s: String): Json = Json.fromString(s)
  private val id = Identifier.fromString("aa:aa:aa")

  "JsonCodecSpec" - {
    autoTests()
    "numbers rendering" - {
      val numbers = JsonCodec(encodeNumericAsString = false, encodeInt64AsString = false)

      def parseJson(raw: String): Json =
        parser.parse(raw).fold(err => fail(err.getMessage), identity)
      def renderInt64(value: Long): String =
        numbers.int64.fromDynamicValue(DynamicValue.Int64(value))(using Map.empty).noSpaces
      def renderNumeric(value: String): String =
        numbers.numeric(10).fromDynamicValue(DynamicValue.Numeric(value))(using Map.empty).noSpaces
      def decodeInt64(raw: String): Long =
        numbers.int64.toDynamicValue(parseJson(raw))(using Map.empty).int64
      def decodeNumeric(raw: String): String =
        numbers.numeric(10).toDynamicValue(parseJson(raw))(using Map.empty).numeric

      val int64Values = Seq(
        42L,
        -1L,
        10000000000L,
        9007199254740993L,
        Long.MaxValue - 1,
        Long.MaxValue,
        Long.MinValue,
      )

      val numericValues = Seq(
        "1.5" -> "1.5",
        "42." -> "42",
        "-42" -> "-42",
        "1.5000000000" -> "1.5",
        "42.0000000000" -> "42",
        "-0.0000000001" -> "-0.0000000001",
        // Exceeds Double precision
        "8388608.0000000009" -> "8388608.0000000009",
        // Biggest Daml Decimal
        "9999999999999999999999999999.9999999999" ->
          "9999999999999999999999999999.9999999999",
      )

      "int64 as number" in {
        int64Values.foreach(value => renderInt64(value) shouldBe value.toString)
      }

      "numeric as number" in {
        numericValues.foreach((input, expected) => renderNumeric(input) shouldBe expected)
      }

      "int64 decode from number" in {
        decodeInt64("9007199254740993") shouldBe 9007199254740993L
        decodeInt64("9223372036854775806") shouldBe (Long.MaxValue - 1)
        decodeInt64("1e3") shouldBe 1000L
        a[JsonTypeMismatchException] should be thrownBy decodeInt64("1.5")

        // Would be Long.MaxValue + 1
        a[JsonTypeMismatchException] should be thrownBy decodeInt64("9223372036854775808")
      }

      "numeric decode from number" in {
        decodeNumeric("8388608.0000000009") shouldBe "8388608.0000000009"
        decodeNumeric("9999999999999999999999999999.9999999999") shouldBe
          "9999999999999999999999999999.9999999999"
        decodeNumeric("0.0000000001") shouldBe "0.0000000001"
        decodeNumeric("100000000000000000000") shouldBe "100000000000000000000"
        decodeNumeric("1e3") shouldBe "1000"
      }

      "round-trip as number" in {
        int64Values.foreach { value =>
          val encoded = numbers.int64.fromDynamicValue(DynamicValue.Int64(value))(using Map.empty)
          numbers.int64.toDynamicValue(encoded)(using Map.empty).int64 shouldBe value
        }

        numericValues.foreach { case (input, _) =>
          val encoded =
            numbers.numeric(10).fromDynamicValue(DynamicValue.Numeric(input))(using Map.empty)
          val decoded = numbers.numeric(10).toDynamicValue(encoded)(using Map.empty).numeric
          new BigDecimal(decoded).compareTo(new BigDecimal(input)) shouldBe 0
        }
      }
    }

    "encode/decode tests" - {
      testCodec("unit", Json.obj(), DynamicValue.Unit, schemaProcessor.unit)
      testCodec("bool", Json.True, DynamicValue.Bool(true), schemaProcessor.bool)
      testCodec("text", str("Some text"), DynamicValue.Text("Some text"), schemaProcessor.text)
      testCodec("int64", str("1"), DynamicValue.Int64(1), schemaProcessor.int64)
      testCodec("numeric", str("10"), DynamicValue.Numeric("10"), schemaProcessor.numeric(10))
      testCodec(
        "timestamp",
        str("1970-01-01T00:00:00.00001Z"),
        DynamicValue.Timestamp(10),
        schemaProcessor.timestamp,
      )
      testCodec("date", str("1970-01-11"), DynamicValue.Date(10), schemaProcessor.date)
      testCodec("party", str("party"), DynamicValue.Party("party"), schemaProcessor.party)
      testCodec(
        "contractId",
        str("contractId"),
        DynamicValue.ContractId("contractId"),
        schemaProcessor.contractId(schemaProcessor.unit),
      )
      testCodec(
        "interface",
        Json.obj(),
        DynamicValue.Unit,
        schemaProcessor.constructor(id, Seq(), schemaProcessor.unit),
      )
      testCodec(
        "record",
        Json.obj("field1" -> str("some text"), "field2" -> str("1")),
        DynamicValue.Record(Seq(DynamicValue.Text("some text"), DynamicValue.Int64(1))),
        schemaProcessor.constructor(
          id,
          Seq(),
          schemaProcessor.record(
            Seq(
              FieldName("field1") -> schemaProcessor.text,
              FieldName("field2") -> schemaProcessor.int64,
            )
          ),
        ),
      )
      testCodec(
        "enum",
        str("caseEnum2"),
        DynamicValue.Enumeration(1),
        schemaProcessor.constructor(
          id,
          Seq(),
          schemaProcessor.enumeration(Seq(EnumConName("caseEnum1"), EnumConName("caseEnum2"))),
        ),
      )
      testCodec(
        "variant",
        Json.obj("tag" -> str("case1"), "value" -> str("value1")),
        DynamicValue.Variant(0, DynamicValue.Text("value1")),
        schemaProcessor.constructor(
          id,
          Seq(),
          schemaProcessor.variant(
            Seq(
              VariantConName("case1") -> schemaProcessor.text,
              VariantConName("case2") -> schemaProcessor.int64,
            )
          ),
        ),
      )
      testCodec(
        "optional-some",
        str("value1"),
        DynamicValue.Optional(Some(DynamicValue.Text("value1"))),
        schemaProcessor.optional(schemaProcessor.text),
      )
      testCodec(
        "optional-none",
        Json.Null,
        DynamicValue.Optional(None),
        schemaProcessor.optional(schemaProcessor.text),
      )
      testCodec(
        "list-nonempty",
        Json.arr(str("value1"), str("value2")),
        DynamicValue.List(Seq(DynamicValue.Text("value1"), DynamicValue.Text("value2"))),
        schemaProcessor.list(schemaProcessor.text),
      )
      testCodec(
        "list-empty",
        Json.arr(),
        DynamicValue.List(Seq.empty),
        schemaProcessor.list(schemaProcessor.text),
      )
      testCodec(
        "textMap",
        Json.obj("key1" -> str("value1"), "key2" -> str("value2")),
        DynamicValue.TextMap(
          Seq("key1" -> DynamicValue.Text("value1"), "key2" -> DynamicValue.Text("value2"))
        ),
        schemaProcessor.textMap(schemaProcessor.text),
      )
      testCodec(
        "genMap",
        Json.arr(Json.arr(str("1"), str("value1")), Json.arr(str("2"), str("value2"))),
        DynamicValue.GenMap(
          Seq(
            DynamicValue.Int64(1) -> DynamicValue.Text("value1"),
            DynamicValue.Int64(2) -> DynamicValue.Text("value2"),
          )
        ),
        schemaProcessor.genMap(schemaProcessor.int64, schemaProcessor.text),
      )
    }
  }
