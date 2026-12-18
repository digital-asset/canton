// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2

import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.tracing.TraceContext
import io.circe.Json
import org.scalacheck.{Gen, Shrink}
import org.scalatest.EitherValues
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatestplus.scalacheck.ScalaCheckDrivenPropertyChecks

import scala.concurrent.ExecutionContext

class PreparedJsonTest
    extends AnyWordSpec
    with Matchers
    with EitherValues
    with ScalaFutures
    with ScalaCheckDrivenPropertyChecks {

  private val genScalar: Gen[Json] = Gen.oneOf(
    Gen.const(Json.Null),
    Gen.oneOf(true, false).map(Json.fromBoolean),
    Gen.choose(-1000, 1000).map(Json.fromInt),
    Gen.choose(-1.0e6, 1.0e6).map(Json.fromDoubleOrNull),
    Gen.alphaNumStr.map(Json.fromString),
  )

  private def genJson(depth: Int): Gen[Json] =
    if (depth <= 0) genScalar
    else
      Gen.frequency(
        3 -> genScalar,
        1 -> Gen.choose(0, 4).flatMap(n => Gen.listOfN(n, genJson(depth - 1)).map(Json.fromValues)),
        1 -> genObject(depth),
      )

  private def genObject(depth: Int): Gen[Json] =
    for {
      n <- Gen.choose(0, 4)
      keys <- Gen.listOfN(n, Gen.alphaNumStr.suchThat(_.nonEmpty)).map(_.distinct)
      values <- Gen.listOfN(keys.size, genJson(depth - 1))
    } yield Json.fromFields(keys.zip(values))

  private implicit val ec: ExecutionContext = directExecutionContext
  private val converters =
    new ProtocolConverters(new MockSchemaProcessor(), new MockTranscodePackageIdResolver())

  /** Total nesting depth of `levels`: levels-1 arrays around a scalar leaf. */
  private def nestedArray(levels: Int): Json =
    (1 until levels).foldLeft(Json.fromInt(0))((acc, _) => Json.arr(acc))

  "JsonInput" should {
    "keep bounded JSON as it is" in {
      forAll(genJson(8)) { js =>
        PreparedJson.prepare(js, maxDepth = 1000).value shouldBe js
      }
    }

    // TODO(#37427): This test will be removed in the subsequent PR
    "round numbers to doubles, as when JSON was still converted to ujson" in {
      val precise = io.circe.parser.parse("0.1234567890123456789").value
      val expected = Json.fromDoubleOrNull(0.1234567890123456789)
      PreparedJson.prepare(precise).value shouldBe expected
      PreparedJson.prepare(precise).value.noSpaces shouldBe expected.noSpaces
    }

    "round JSON numbers during preparation" in {
      val jwk = io.circe.parser.parse("""{"a":1.50,"c":1.7E9}""").value
      val expected = Json.obj(
        "a" -> Json.fromDoubleOrNull(1.5),
        "c" -> Json.fromDoubleOrNull(1.7e9),
      )
      PreparedJson.prepare(jwk).value shouldBe expected
      PreparedJson.prepare(jwk).value.noSpaces shouldBe expected.noSpaces
    }

    "prepare JWKS response keys" in {
      val jwk = io.circe.parser.parse("""{"kty":"RSA","a":1.50,"c":1.7E9}""").value
      val expected = Json.obj(
        "kty" -> Json.fromString("RSA"),
        "a" -> Json.fromDoubleOrNull(1.5),
        "c" -> Json.fromDoubleOrNull(1.7e9),
      )
      val response = converters.GetJwksResponse
        .fromJson(JsJoseService.GetJwksResponse(List(jwk)))(TraceContext.empty)
        .futureValue
      response.keys shouldBe Seq(expected.noSpaces)
    }

    "accept input at the limit and reject input one level deeper" in {
      implicit val noShrinkInt: Shrink[Int] = Shrink.shrinkAny
      forAll(Gen.choose(1, 50)) { limit =>
        noException should be thrownBy PreparedJson.prepare(nestedArray(limit), maxDepth = limit)
        a[PreparedJson.MaxNestingExceededException] should be thrownBy
          PreparedJson.prepare(nestedArray(limit + 1), maxDepth = limit)
      }
    }

    "reject pathologically deep input cleanly without StackOverflowError" in {
      val js = nestedArray(PreparedJson.DefaultMaxDepth + 100)
      val ex = intercept[PreparedJson.MaxNestingExceededException] {
        PreparedJson.prepare(js)
      }
      ex.limit shouldBe PreparedJson.DefaultMaxDepth
    }

    "enforce the default limit" in {
      noException should be thrownBy PreparedJson.prepare(nestedArray(PreparedJson.DefaultMaxDepth))
      a[PreparedJson.MaxNestingExceededException] should be thrownBy
        PreparedJson.prepare(nestedArray(PreparedJson.DefaultMaxDepth + 1))
    }
  }
}
