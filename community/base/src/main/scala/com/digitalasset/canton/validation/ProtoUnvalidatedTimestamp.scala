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
import com.google.protobuf.timestamp.Timestamp as PbTimestamp
import scalapb.TypeMapper

import scala.language.implicitConversions

/** The type `google.protobuf.Timestamp` fields map to (via the scalapb `field_transformation`), so
  * the raw value is reachable only through `ProtoValidation.validateTimestamp`. Its seconds and
  * nanos are unchecked wire input: converting them to an `Instant` by hand throws when they are out
  * of range.
  */
final class ProtoUnvalidatedTimestamp(private val timestamp: PbTimestamp)
    extends AnyVal
    with ProtoUnvalidated[PbTimestamp]
    with PrettyPrintingFromCompanion {

  override private[validation] def unvalidated: PbTimestamp = timestamp

  override def prettyCompanion: PrettyPrintingCompanion[ProtoUnvalidatedTimestamp] =
    ProtoUnvalidatedTimestamp
}

object ProtoUnvalidatedTimestamp extends PrettyPrintingCompanion[ProtoUnvalidatedTimestamp] {
  def apply(timestamp: PbTimestamp): ProtoUnvalidatedTimestamp =
    new ProtoUnvalidatedTimestamp(timestamp)

  implicit val typeMapper: TypeMapper[PbTimestamp, ProtoUnvalidatedTimestamp] =
    TypeMapper(new ProtoUnvalidatedTimestamp(_))(_.timestamp)

  /** Writing a trusted timestamp out is safe, so `toProto` builders may pass the proto class. */
  implicit def fromTimestamp(timestamp: PbTimestamp): ProtoUnvalidatedTimestamp = apply(timestamp)

  /** Prints the instant, or names the violation if the value does not fit one. */
  override protected val pretty: Pretty[ProtoUnvalidatedTimestamp] = prettyOfString { inst =>
    ProtoConverter.InstantConverter
      .fromProtoPrimitive(inst.timestamp)
      .map(_.toString)
      .valueOr(err => s"<invalid timestamp: ${err.message}>")
  }
}
