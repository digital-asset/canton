// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json

import com.digitalasset.canton.http.json.v2.PreparedJson
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike
import org.typelevel.jawn.Parser

/** Layer 1 availability bug. A deeply nested document does NOT overflow at the parser (circe parse
  * is stack-safe). Decoding it recursively could, so [[PreparedJson]] rejects deeply nested JSON
  * cleanly with [[PreparedJson.MaxNestingExceededException]] instead of throwing
  * `StackOverflowError`.
  */
class JsonParsingDepthTest extends AnyWordSpecLike with Matchers with EitherValues {

  private def arr(levels: Int): String = ("[" * levels) + ("]" * levels)

  "deeply nested JSON" should {
    "fail circe parsing gracefully instead of a StackOverflow (parse #1 is stack-safe)" in {
      val res = io.circe.parser.parse(arr(100000))
      res.isLeft shouldBe true
      res.left.value.message shouldBe "max depth exceeded"
    }

    "reject deeply nested JSON cleanly instead of overflowing the stack" in {
      // DefaultMaxDepth is the deepest nesting circe/jawn accepts to parse
      // one level deeper fails with "max depth exceeded"
      val js = io.circe.parser.parse(arr(Parser.DefaultMaxDepth)).value
      try {
        assertThrows[PreparedJson.MaxNestingExceededException](PreparedJson.prepare(js))
      } catch {
        case _: StackOverflowError =>
          fail("JsonInput.prepare overflowed the stack on deeply nested JSON")
      }
    }
  }
}
