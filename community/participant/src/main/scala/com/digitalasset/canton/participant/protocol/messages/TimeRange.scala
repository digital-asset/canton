// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.messages

import cats.syntax.either.*
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.config.RequireTypes
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.messages.CommitmentPeriod
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult

final case class TimeRange(startExclusive: CantonTimestamp, endInclusive: CantonTimestamp) {
  def toProtoV30: v30.TimeRange = v30.TimeRange(
    Some(startExclusive.toProtoTimestamp),
    Some(endInclusive.toProtoTimestamp),
  )

  private def toCommitmentPeriod: Either[RequireTypes.InvariantViolation, CommitmentPeriod] =
    CommitmentPeriod.create(startExclusive, endInclusive)

  private[canton] def tryToCommitmentPeriod: CommitmentPeriod =
    toCommitmentPeriod.valueOr(err => throw new IllegalArgumentException(err.message))
}

object TimeRange {
  def fromProtoV30(
      protoMsg: v30.TimeRange
  ): ParsingResult[TimeRange] = for {
    fromExclusive <-
      ProtoConverter.parseRequired(
        CantonTimestamp.fromProtoTimestamp,
        "from_exclusive",
        protoMsg.fromExclusive,
      )
    toInclusive <-
      ProtoConverter.parseRequired(
        CantonTimestamp.fromProtoTimestamp,
        "from_inclusive",
        protoMsg.toInclusive,
      )
  } yield TimeRange(fromExclusive, toInclusive)
}
