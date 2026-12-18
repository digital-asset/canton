// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.validation

import cats.syntax.either.*
import com.digitalasset.base.validation.StringValidator
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.ProtoDeserializationError.{
  StringConversionError,
  ValueConversionError,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.duration.Duration as PbDuration
import com.google.protobuf.timestamp.Timestamp as PbTimestamp

/** Validates an untrusted value of type `A` at the deserialization boundary. When using the method
  * with `pv`, the instance can decide whether and how to perform the check depending on the `pv` in
  * order to guarantee backwards compatibility among nodes. Protocol-version dispatch lives in
  * [[ProtoValidation]].
  */
trait ProtoValidator[A] {

  /** The unconditional content check, run as-is for `AlwaysValidation`. */
  private[validation] def validateAlways(value: A, field: Option[String]): ParsingResult[A]

  /** The check that decides, according to the PV, whether to run [[validateAlways]] or not. This
    * enables backwards-compatibility by applying validation only starting from the PV that
    * introduces this validator.
    */
  private[validation] def validate(
      value: A,
      pv: ProtocolVersion,
      field: Option[String],
  ): ParsingResult[A]
}

object ProtoValidator {

  def apply[A](implicit validator: ProtoValidator[A]): ProtoValidator[A] = validator

  implicit val string: ProtoValidator[String] = new ProtoValidator[String] {
    override private[validation] def validateAlways(
        value: String,
        field: Option[String],
    ): ParsingResult[String] =
      StringValidator
        .validate(value)
        .bimap(v => StringConversionError(v.message, field), _ => value)

    override private[validation] def validate(
        value: String,
        pv: ProtocolVersion,
        field: Option[String],
    ): ParsingResult[String] = validateAlways(value, field)
  }

  /** Accepts a timestamp if it fits a `java.time.Instant`, so that reading it cannot throw. */
  implicit val timestamp: ProtoValidator[PbTimestamp] =
    convertibleWith(ProtoConverter.InstantConverter)

  /** Accepts a duration if it fits a `java.time.Duration`, so that reading it cannot throw. */
  implicit val duration: ProtoValidator[PbDuration] =
    convertibleWith(ProtoConverter.DurationConverter)

  /** Accepts exactly the values `converter` converts. Checked from every protocol version: the
    * conversion has always been part of reading such a field, so no node relies on a value that
    * fails it.
    */
  private def convertibleWith[P](
      converter: ProtoConverter[?, P, ProtoDeserializationError]
  ): ProtoValidator[P] = new ProtoValidator[P] {
    override private[validation] def validateAlways(
        value: P,
        field: Option[String],
    ): ParsingResult[P] =
      converter
        .fromProtoPrimitive(value)
        .bimap(err => field.fold(err)(ValueConversionError(_, err.message)), _ => value)

    override private[validation] def validate(
        value: P,
        pv: ProtocolVersion,
        field: Option[String],
    ): ParsingResult[P] = validateAlways(value, field)
  }
}
