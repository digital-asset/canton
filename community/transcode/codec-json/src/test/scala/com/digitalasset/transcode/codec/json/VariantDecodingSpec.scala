// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.transcode.codec.json

import com.digitalasset.transcode.schema.*
import com.digitalasset.transcode.utils.codecspec.CodecCommonSpec
import com.digitalasset.transcode.{Codec, IncorrectVariantRepresentationException}
import io.circe.{Json, JsonNumber}

import scala.language.implicitConversions

class VariantDecodingSpec extends CodecCommonSpec[Json]:
  override val schemaProcessor = JsonCodec()
  val codec = schemaProcessor.constructor(
    Identifier.fromString("aa:aa:aa"),
    Seq(),
    schemaProcessor.variant(
      Seq(
        VariantConName("case1") -> schemaProcessor.text,
        VariantConName("case2") -> schemaProcessor.int64,
      )
    ),
  )

  private def variant(fields: (String, Json)*): Json = Json.obj(fields*)
  private def str(s: String): Json = Json.fromString(s)

  "Variant decoding in JsonCodec" - {
    "correct example" in {
      val value = variant("tag" -> str("case1"), "value" -> str("value1"))
      val expected = DynamicValue.Variant(0, DynamicValue.Text("value1"))
      assertSameDynamicValue("decoding", decode(value, codec), expected)
    }
    "incorrect tag field name in variant" in {
      val value = variant("tagi" -> str("case1"), "value" -> str("value1"))
      val exception = intercept[IncorrectVariantRepresentationException](decode(value, codec))
      exception.getMessage should include("tag")
    }
    "missing tag field name in variant" in {
      val value = variant("value" -> str("value1"))
      val exception = intercept[IncorrectVariantRepresentationException](decode(value, codec))
      exception.getMessage should include("value")
    }
    "wrong tag field value in variant" in {
      val value = variant("tag" -> str("casa"), "value" -> str("value1"))
      val exception = intercept[IncorrectVariantRepresentationException](decode(value, codec))
      exception.getMessage should include("casa")
    }
    "missing value field in variant" in {
      val value = variant("tag" -> str("case1"))
      val exception = intercept[IncorrectVariantRepresentationException](decode(value, codec))
      exception.getMessage should include("value")
    }
    // JsonCodec does not check this case itself; the number is rejected by the text codec
    "wrong value type in variant" in {
      val number = Json.fromJsonNumber(JsonNumber.fromDecimalStringUnsafe("15.5"))
      val value = variant("tag" -> str("case1"), "value" -> number)
      assertThrows[JsonTypeMismatchException](decode(value, codec))
    }
  }

  def decode[T](
      value: Json,
      codec0: T,
  )(using conv: Conversion[T, Codec[Json]]): DynamicValue =
    conv(codec0).toDynamicValue(value)
