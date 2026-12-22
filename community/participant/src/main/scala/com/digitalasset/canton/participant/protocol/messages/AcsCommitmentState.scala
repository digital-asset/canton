// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.messages

import cats.syntax.option.*
import com.digitalasset.canton.ProtoDeserializationError.UnrecognizedEnum
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.ParticipantId
import com.google.protobuf.ByteString

final case class AcsCommitmentState(
    counterparticipantId: ParticipantId,
    validity: TimeRange,
    state: AcsCommitmentState.State,
) {
  def toProtoV30 = v30.AcsCommitmentState(
    counterparticipantId = counterparticipantId.toProtoPrimitive,
    validity = validity.toProtoV30.some,
    state = state.toProtoV30,
  )
}

object AcsCommitmentState {
  def fromProtoV30(proto: v30.AcsCommitmentState): ParsingResult[AcsCommitmentState] = for {
    counterparticipantId <- ParticipantId
      .fromProtoPrimitive(proto.counterparticipantId, "counterparticipant_id")
    validity <- ProtoConverter
      .parseRequired(
        TimeRange.fromProtoV30,
        "validity",
        proto.validity,
      )
    state <- State.fromProtoV30(proto.state)
  } yield AcsCommitmentState(counterparticipantId, validity, state)

  sealed trait State extends Product with Serializable {
    def toProtoV30: v30.AcsCommitmentState.State
  }

  object State {
    final case class Outstanding(expectedDigestHash: ByteString) extends State {
      override def toProtoV30: v30.AcsCommitmentState.State =
        v30.AcsCommitmentState.State.Outstanding(
          v30.AcsCommitmentState.Outstanding(expectedDigestHash)
        )
    }

    final case class Mismatch(expectedDigestHash: ByteString, receivedDigestHash: ByteString)
        extends State {

      override def toProtoV30: v30.AcsCommitmentState.State = v30.AcsCommitmentState.State.Mismatch(
        v30.AcsCommitmentState.Mismatch(expectedDigestHash, receivedDigestHash)
      )
    }

    final case class Match(digestHash: ByteString) extends State {
      override def toProtoV30: v30.AcsCommitmentState.State = v30.AcsCommitmentState.State.Match(
        v30.AcsCommitmentState.Match(digestHash)
      )
    }

    final case class Unexpected(receivedDigestHash: ByteString) extends State {
      override def toProtoV30: v30.AcsCommitmentState.State =
        v30.AcsCommitmentState.State.Unexpected(
          v30.AcsCommitmentState.Unexpected(receivedDigestHash)
        )
    }

    def fromProtoV30(proto: v30.AcsCommitmentState.State): ParsingResult[State] = proto match {
      case v30.AcsCommitmentState.State.Outstanding(outstanding) =>
        Right(State.Outstanding(outstanding.expectedDigestHash))
      case v30.AcsCommitmentState.State.Mismatch(mismatch) =>
        Right(State.Mismatch(mismatch.expectedDigestHash, mismatch.receivedDigestHash))
      case v30.AcsCommitmentState.State.Match(stateMatch) =>
        Right(State.Match(stateMatch.digestHash))
      case v30.AcsCommitmentState.State.Unexpected(unexpected) =>
        Right(State.Unexpected(unexpected.receivedDigestHash))
      case protoState => Left(UnrecognizedEnum("state", protoState.number))
    }
  }
}
