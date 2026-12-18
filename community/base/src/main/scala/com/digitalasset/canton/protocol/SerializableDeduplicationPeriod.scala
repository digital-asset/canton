// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.data.{DeduplicationPeriod, Offset}
import com.digitalasset.canton.serialization.ProtoConverter.{DurationConverter, ParsingResult}
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.ProtocolVersionValidation

final case class SerializableDeduplicationPeriod(deduplicationPeriod: DeduplicationPeriod) {
  def toProtoV30: v30.DeduplicationPeriod = deduplicationPeriod match {
    case duration: DeduplicationPeriod.DeduplicationDuration =>
      v30.DeduplicationPeriod(
        v30.DeduplicationPeriod.Period.Duration(
          DurationConverter.toProtoPrimitive(duration.duration)
        )
      )
    case offset: DeduplicationPeriod.DeduplicationOffset =>
      v30.DeduplicationPeriod(
        v30.DeduplicationPeriod.Period.Offset(
          offset.offset.fold(0L)(_.unwrap)
        )
      )
  }
}
object SerializableDeduplicationPeriod {
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      deduplicationPeriodP: v30.DeduplicationPeriod,
  ): ParsingResult[DeduplicationPeriod] = {
    val dedupP = v30.DeduplicationPeriod.Period
    deduplicationPeriodP.period match {
      case dedupP.Empty => Left(ProtoDeserializationError.FieldNotSet("DeduplicationPeriod.value"))
      case dedupP.Duration(duration) =>
        ProtoValidation
          .validateDuration(duration, "duration", pvv)
          .flatMap { parsedDuration =>
            DeduplicationPeriod.DeduplicationDuration
              .create(parsedDuration)
              .leftMap(error =>
                ProtoDeserializationError.ValueConversionError(
                  "deduplication_period",
                  s"Invalid deduplication duration: $error",
                )
              )
          }
      case dedupP.Offset(offset) =>
        if (offset === 0)
          Right(DeduplicationPeriod.DeduplicationOffset(None))
        else
          Offset
            .fromLong(offset)
            .map(Some(_))
            .map(DeduplicationPeriod.DeduplicationOffset.apply)
            .left
            .map(ProtoDeserializationError.ValueConversionError("deduplication_period", _))
    }
  }
}
