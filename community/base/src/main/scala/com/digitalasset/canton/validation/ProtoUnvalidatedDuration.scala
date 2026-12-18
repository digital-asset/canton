// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.validation

import cats.syntax.either.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.google.protobuf.duration.Duration as PbDuration
import scalapb.TypeMapper

import scala.language.implicitConversions

/** The type `google.protobuf.Duration` fields map to (via the scalapb `field_transformation`), so
  * the raw value is reachable only through `ProtoValidation.validateDuration`. Its seconds and
  * nanos are unchecked wire input: converting them to a `java.time.Duration` by hand throws when
  * they are out of range.
  */
final class ProtoUnvalidatedDuration(private val duration: PbDuration)
    extends AnyVal
    with ProtoUnvalidated[PbDuration]
    with PrettyPrintingFromCompanion {

  override private[validation] def unvalidated: PbDuration = duration

  override def prettyCompanion: PrettyPrintingCompanion[ProtoUnvalidatedDuration] =
    ProtoUnvalidatedDuration
}

object ProtoUnvalidatedDuration extends PrettyPrintingCompanion[ProtoUnvalidatedDuration] {
  def apply(duration: PbDuration): ProtoUnvalidatedDuration =
    new ProtoUnvalidatedDuration(duration)

  implicit val typeMapper: TypeMapper[PbDuration, ProtoUnvalidatedDuration] =
    TypeMapper(new ProtoUnvalidatedDuration(_))(_.duration)

  /** Writing a trusted duration out is safe, so `toProto` builders may pass the proto class. */
  implicit def fromDuration(duration: PbDuration): ProtoUnvalidatedDuration = apply(duration)

  /** Prints the duration, or names the violation if the value does not fit one. */
  override protected val pretty: Pretty[ProtoUnvalidatedDuration] = prettyOfString { inst =>
    ProtoConverter.DurationConverter
      .fromProtoPrimitive(inst.duration)
      .map(_.toString)
      .valueOr(err => s"<invalid duration: ${err.message}>")
  }
}
