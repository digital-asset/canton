// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.util

import cats.syntax.either.*
import com.digitalasset.canton.ProtoDeserializationError.TimestampConversionError
import com.digitalasset.canton.ledger.api.util.TimestampConversion.{ConversionMode, toInstant}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.daml.lf.data.Time.Timestamp as LfTimestamp
import com.google.protobuf.timestamp.Timestamp as ProtoTimestamp

import java.time.Instant

trait TimestampConversionUtils {
  private def roundToMicros(t: Instant, mode: ConversionMode): Either[String, Instant] = {
    val fractionNanos = t.getNano % 1000L
    if (fractionNanos != 0) {
      mode match {
        case ConversionMode.Exact =>
          Left(s"Conversion of $t to microsecond granularity would result in loss of precision.")
        case ConversionMode.HalfUp =>
          Either
            .catchOnly[java.time.DateTimeException](
              t.plusNanos(if (fractionNanos >= 500L) 1000L - fractionNanos else -fractionNanos)
            )
            .leftMap(_.getMessage)
      }
    } else {
      Right(t)
    }
  }

  def toLf(protoTimestamp: ProtoTimestamp, mode: ConversionMode): ParsingResult[LfTimestamp] =
    for {
      instant <- toInstant(protoTimestamp)
      rounded <- roundToMicros(instant, mode).leftMap(err =>
        TimestampConversionError(s"Failed to round timestamp: $err")
      )
      lfTimestamp <- LfTimestamp
        .fromInstant(rounded)
        .leftMap(err => TimestampConversionError(s"Failed to convert to LfTimestamp: $err"))
    } yield lfTimestamp
}

object TimestampConversionUtils extends TimestampConversionUtils
