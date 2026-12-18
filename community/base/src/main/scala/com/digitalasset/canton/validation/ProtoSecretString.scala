// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.validation

import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import scalapb.TypeMapper

import scala.language.implicitConversions

/** The type a sensitive proto `string` field (a password, say) maps to, in place of
  * [[ProtoUnvalidatedString]]. Opt in per field with `[(scalapb.field).type =
  * "com.digitalasset.canton.validation.ProtoSecretString"]`.
  *
  * Like [[ProtoUnvalidatedString]], the raw value is reachable only through `ProtoValidation`
  * `validate`. The value never shows up in `toString`, `show` or any pretty-printed message
  * containing the field, so it cannot leak through a log line or an error message. An empty value
  * (field not set) prints as empty, so that "no password" remains distinguishable.
  */
final class ProtoSecretString(private val str: String)
    extends AnyVal
    with ProtoUnvalidated[String]
    with PrettyPrintingFromCompanion {

  override private[validation] def unvalidated: String = str

  override def prettyCompanion: PrettyPrintingCompanion[ProtoSecretString] = ProtoSecretString
}

object ProtoSecretString extends PrettyPrintingCompanion[ProtoSecretString] {
  def apply(str: String): ProtoSecretString = new ProtoSecretString(str)

  implicit val typeMapper: TypeMapper[String, ProtoSecretString] =
    TypeMapper(new ProtoSecretString(_))(_.str)

  /** Writing a string out is safe, so `toProto` builders may pass a plain `String`. */
  implicit def fromString(str: String): ProtoSecretString = apply(str)

  override protected val pretty: Pretty[ProtoSecretString] =
    prettyOfString(inst => if (inst.str.isEmpty) "" else "<redacted>")
}
