// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.util

import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.daml.lf.data.Time.Timestamp as LfTimestamp
import com.google.protobuf.timestamp.Timestamp as ProtoTimestamp

import java.time.Instant

object TimestampConversion {
  val MIN = Instant.parse("0001-01-01T00:00:00Z")
  val MAX = Instant.parse("9999-12-31T23:59:59.999999Z")

  def toInstant(protoTimestamp: ProtoTimestamp): ParsingResult[Instant] =
    ProtoConverter.InstantConverter.fromProtoPrimitive(protoTimestamp)

  def fromInstant(instant: Instant): ProtoTimestamp =
    ProtoConverter.InstantConverter.toProtoPrimitive(instant)

  def fromLf(timestamp: LfTimestamp): ProtoTimestamp =
    fromInstant(timestamp.toInstant)

  sealed trait ConversionMode
  object ConversionMode {

    /** Return an error if the input can not be represented in microsecond resolution */
    case object Exact extends ConversionMode

    /** Round to the nearest microsecond */
    case object HalfUp extends ConversionMode
  }
}
