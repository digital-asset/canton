// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.messages

import cats.syntax.either.*
import cats.syntax.option.*
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.topology.ParticipantId
import com.google.protobuf.ByteString

final case class ComputedAcsDigest(
    counterparticipantId: ParticipantId,
    validity: TimeRange,
    isIntermediateCheckpoint: Boolean,
    digestHash: ByteString,
) {
  def toProtoV30: v30.ComputedAcsDigest = v30.ComputedAcsDigest(
    counterparticipantId = counterparticipantId.toProtoPrimitive,
    validity = validity.toProtoV30.some,
    isIntermediateCheckpoint = isIntermediateCheckpoint,
    digestHash = digestHash,
  )
}

object ComputedAcsDigest {
  def fromProtoV30(proto: v30.ComputedAcsDigest): Either[String, ComputedAcsDigest] = for {
    counterparticipantId <- ParticipantId
      .fromProtoPrimitive(proto.counterparticipantId, "counterparticipant_id")
      .leftMap(_.toString)
    validity <- ProtoConverter
      .parseRequired(
        TimeRange.fromProtoV30,
        "validity",
        proto.validity,
      )
      .leftMap(_.toString)
  } yield ComputedAcsDigest(
    counterparticipantId = counterparticipantId,
    validity = validity,
    isIntermediateCheckpoint = proto.isIntermediateCheckpoint,
    digestHash = proto.digestHash,
  )
}
