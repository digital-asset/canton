// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2

import com.digitalasset.daml.lf.value.Value
import io.circe.Json

/** JSON that has passed [[PreparedJson.prepare]] */
final case class PreparedJson private (value: Json) extends AnyVal

/** Depth validation and preparation of already parsed JSON. */
object PreparedJson {

  /** Use default maximum nesting of Daml-LF values plus a small buffer for JSON structural
    * wrappers, so that we can decode the worst case Daml record embedded in JSON.
    */
  private val JsonDepthBuffer: Int = 10
  val DefaultMaxDepth: Int = Value.MAXIMUM_NESTING + JsonDepthBuffer

  /** Thrown when the JSON nesting exceeds the configured limit.
    */
  final class MaxNestingExceededException(val limit: Int)
      extends IllegalArgumentException(s"JSON nesting exceeds the maximum allowed depth of $limit")

  /** Reject inputs nested deeper than `maxDepth` and prepare the JSON for decoding.
    *
    * TODO(#37427): Every JSON number is rounded to a Double. This rounding will be removed in a
    * following PR
    */
  def prepare(json: Json, maxDepth: Int = DefaultMaxDepth): PreparedJson =
    PreparedJson(prepare(json, depth = 1, maxDepth = maxDepth))

  // This is not tail recursive - but recursion depth is limited, we should not practically get Stack overflow
  private def prepare(json: Json, depth: Int, maxDepth: Int): Json = {
    requireWithinDepth(depth, maxDepth)
    json.fold(
      jsonNull = json,
      jsonBoolean = _ => json,
      jsonNumber = n => Json.fromDouble(n.toDouble).getOrElse(json),
      jsonString = _ => json,
      jsonArray = arr => Json.fromValues(arr.map(prepare(_, depth + 1, maxDepth))),
      jsonObject = obj => Json.fromJsonObject(obj.mapValues(prepare(_, depth + 1, maxDepth))),
    )
  }

  private def requireWithinDepth(depth: Int, maxDepth: Int): Unit =
    if (depth > maxDepth) throw new MaxNestingExceededException(maxDepth)
}
