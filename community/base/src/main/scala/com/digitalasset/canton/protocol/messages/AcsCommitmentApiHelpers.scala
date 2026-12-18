// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.Eq
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError.UnrecognizedEnum
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.data.{BufferedAcsCommitment, CantonTimestamp}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.IndexedSynchronizer
import com.digitalasset.canton.topology.{ParticipantId, SynchronizerId}
import slick.jdbc.{GetResult, SetParameter}

final case class SynchronizerSearchCommitmentPeriod(
    indexedSynchronizer: IndexedSynchronizer,
    fromExclusive: CantonTimestamp,
    toInclusive: CantonTimestamp,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SynchronizerSearchCommitmentPeriod] =
    SynchronizerSearchCommitmentPeriod
}

object SynchronizerSearchCommitmentPeriod
    extends PrettyPrintingCompanion[SynchronizerSearchCommitmentPeriod] {
  override protected val pretty: Pretty[SynchronizerSearchCommitmentPeriod] =
    prettyOfClass(
      param("synchronizerId", _.indexedSynchronizer.synchronizerId),
      param("fromExclusive", _.fromExclusive),
      param("toInclusive", _.toInclusive),
    )
}

sealed trait CommitmentPeriodState
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def toInt: Int

  def toReceivedCommitmentStateProtoV30: v30.ReceivedCommitmentState =
    this match {
      case CommitmentPeriodState.Matched =>
        v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_MATCH
      case CommitmentPeriodState.Mismatched =>
        v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_MISMATCH
      case CommitmentPeriodState.Buffered =>
        v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_BUFFERED
      case CommitmentPeriodState.Outstanding =>
        v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_OUTSTANDING
      case CommitmentPeriodState.NotCompared =>
        v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_UNSPECIFIED
    }

  override def prettyCompanion: PrettyPrintingCompanion[CommitmentPeriodState] =
    CommitmentPeriodState
}

sealed trait ValidSentPeriodState extends CommitmentPeriodState {
  def toSentCommitmentStateProtoV30: v30.SentCommitmentState =
    this match {
      case CommitmentPeriodState.Matched => v30.SentCommitmentState.SENT_COMMITMENT_STATE_MATCH
      case CommitmentPeriodState.Mismatched =>
        v30.SentCommitmentState.SENT_COMMITMENT_STATE_MISMATCH
      case _ =>
        v30.SentCommitmentState.SENT_COMMITMENT_STATE_NOT_COMPARED
    }
}

object CommitmentPeriodState extends PrettyPrintingCompanion[CommitmentPeriodState] {

  implicit val eqCommitmentPeriodState: Eq[CommitmentPeriodState] = Eq.fromUniversalEquals

  implicit val eqValidSentPeriodState: Eq[ValidSentPeriodState] = Eq.fromUniversalEquals

  implicit val eqCommitmentPeriodStateInOutstanding: Eq[CommitmentPeriodStateInOutstanding] =
    Eq.fromUniversalEquals

  override protected val pretty: Pretty[CommitmentPeriodState] =
    prettyOfClass(
      param("state", _.toInt)
    )

  sealed trait CommitmentPeriodStateInOutstanding
      extends CommitmentPeriodState
      with ValidSentPeriodState

  case object NotCompared extends ValidSentPeriodState { val toInt = 1 }
  case object Matched extends CommitmentPeriodStateInOutstanding { val toInt = 2 }
  case object Mismatched extends CommitmentPeriodStateInOutstanding { val toInt = 3 }
  case object Buffered extends CommitmentPeriodState { val toInt = 4 }
  case object Outstanding extends CommitmentPeriodStateInOutstanding { val toInt = 5 }

  private val states: Map[Int, CommitmentPeriodState] =
    Seq(NotCompared, Matched, Mismatched, Buffered, Outstanding).map(x => (x.toInt, x)).toMap

  private val validSentStates: Map[Int, ValidSentPeriodState] =
    Seq(NotCompared, Matched, Mismatched, Outstanding).map(x => (x.toInt, x)).toMap

  def fromInt(i: Int): CommitmentPeriodState =
    states.getOrElse(i, NotCompared)

  def fromIntValidSentPeriodState(i: Int): Option[ValidSentPeriodState] =
    validSentStates.get(i)

  implicit val getCommitmentPeriodState: GetResult[CommitmentPeriodState] =
    GetResult(r => fromInt(r.nextInt()))

  implicit val setCommitmentPeriodState: SetParameter[CommitmentPeriodState] =
    (c, pp) => pp >> c.toInt

  def fromProtoV30(state: v30.SentCommitmentState): ParsingResult[CommitmentPeriodState] =
    state match {
      case v30.SentCommitmentState.SENT_COMMITMENT_STATE_MATCH =>
        Right(CommitmentPeriodState.Matched)
      case v30.SentCommitmentState.SENT_COMMITMENT_STATE_MISMATCH =>
        Right(CommitmentPeriodState.Mismatched)
      case v30.SentCommitmentState.SENT_COMMITMENT_STATE_NOT_COMPARED =>
        Right(CommitmentPeriodState.NotCompared)
      case _ => Left(UnrecognizedEnum.apply("sent_commitment_state", state.value))
    }

  def fromProtoV30(state: v30.ReceivedCommitmentState): ParsingResult[CommitmentPeriodState] =
    state match {
      case v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_MATCH =>
        Right(CommitmentPeriodState.Matched)
      case v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_MISMATCH =>
        Right(CommitmentPeriodState.Mismatched)
      case v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_BUFFERED =>
        Right(CommitmentPeriodState.Buffered)
      case v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_OUTSTANDING =>
        Right(CommitmentPeriodState.Outstanding)
      case v30.ReceivedCommitmentState.RECEIVED_COMMITMENT_STATE_UNSPECIFIED =>
        Right(CommitmentPeriodState.NotCompared)
      case _ => Left(UnrecognizedEnum.apply("received_commitment_state", state.value))
    }
}

final case class SentAcsCommitment(
    synchronizerId: SynchronizerId,
    interval: LegacyCommitmentPeriod,
    counterParticipant: ParticipantId,
    sentCommitment: Option[Digest.HashedDigestType],
    counterCommitment: Option[Digest.HashedDigestType],
    state: ValidSentPeriodState,
)

object SentAcsCommitment {

  def compare(
      synchronizerId: SynchronizerId,
      computed: Iterable[
        (LegacyCommitmentPeriod, ParticipantId, Digest.HashedDigestType)
      ],
      received: Iterable[LegacyAcsCommitment],
      outstanding: Iterable[(LegacyCommitmentPeriod, ParticipantId, ValidSentPeriodState)],
      verbose: Boolean,
  ): Iterable[SentAcsCommitment] =
    for {
      (period, participant, commitment) <- computed
      state = outstanding
        .find { case (outstandingPeriod, counterParticipant, _) =>
          counterParticipant === participant &&
          period.overlaps(outstandingPeriod)
        }
        .map { case (_period, _participant, state) =>
          if (state =!= CommitmentPeriodState.Outstanding)
            state
          else CommitmentPeriodState.NotCompared
        }
        .getOrElse(CommitmentPeriodState.NotCompared)

      receivedCommitment =
        if (verbose)
          received
            .find(received =>
              received.sender === participant &&
                received.period.overlaps(period)
            )
            .map(_.commitment)
        else None

    } yield {
      SentAcsCommitment(
        synchronizerId = synchronizerId,
        interval = period,
        counterParticipant = participant,
        sentCommitment = Option.when(verbose)(commitment),
        counterCommitment = if (verbose) receivedCommitment else None,
        state = state,
      )
    }

  def toProtoV30(sents: Iterable[SentAcsCommitment]): Seq[v30.SentAcsCommitmentPerSynchronizer] = {
    sents.groupBy(_.synchronizerId).map { case (synchronizer, commitment) =>
      v30.SentAcsCommitmentPerSynchronizer(
        synchronizer.toProtoPrimitive,
        commitment.map { comm =>
          v30.SentAcsCommitment(
            Some(
              v30.Interval(
                Some(comm.interval.fromExclusive.toProtoTimestamp),
                Some(comm.interval.toInclusive.toProtoTimestamp),
              )
            ),
            comm.counterParticipant.toProtoPrimitive,
            comm.sentCommitment.map(Digest.hashedDigestTypeToProto),
            comm.counterCommitment.map(Digest.hashedDigestTypeToProto),
            comm.state.toSentCommitmentStateProtoV30,
          )
        }.toSeq,
      )
    }
  }.toSeq
}

final case class ReceivedAcsCommitment(
    synchronizerId: SynchronizerId,
    interval: LegacyCommitmentPeriod,
    originCounterParticipant: ParticipantId,
    receivedCommitment: Option[Digest.HashedDigestType],
    ownCommitment: Option[Digest.HashedDigestType],
    state: CommitmentPeriodState,
)

object ReceivedAcsCommitment {

  def compare(
      synchronizerId: SynchronizerId,
      received: Iterable[LegacyAcsCommitment],
      computed: Iterable[
        (LegacyCommitmentPeriod, ParticipantId, Digest.HashedDigestType)
      ],
      buffering: Iterable[BufferedAcsCommitment],
      outstanding: Iterable[(LegacyCommitmentPeriod, ParticipantId, CommitmentPeriodState)],
      verbose: Boolean,
  ): Iterable[ReceivedAcsCommitment] = {
    (for {
      recCmt <- received

      (_, _, state) = outstanding
        .find { case (period, counterParticipant, _) =>
          counterParticipant === recCmt.sender &&
          recCmt.period.overlaps(period)
        }
        .getOrElse(
          (
            recCmt.period,
            recCmt.sender,
            if (
              buffering.exists(b => b.sender === recCmt.sender && recCmt.period.overlaps(b.period))
            )
              CommitmentPeriodState.Buffered
            else
              CommitmentPeriodState.NotCompared,
          )
        )
      computedCommitment =
        if (verbose)
          computed
            .find { case (compPeriod, compCounterParticipant, _) =>
              compCounterParticipant === recCmt.sender &&
              recCmt.period.overlaps(compPeriod)
            }
            .map { case (_, _, commitment) => commitment }
        else None
    } yield {
      ReceivedAcsCommitment(
        synchronizerId = synchronizerId,
        interval = recCmt.period,
        originCounterParticipant = recCmt.sender,
        receivedCommitment = Option.when(verbose)(recCmt.commitment),
        ownCommitment = if (verbose) computedCommitment else None,
        state = state,
      )
    }) ++ buffering.map(cmt =>
      ReceivedAcsCommitment(
        synchronizerId = cmt.synchronizerId,
        interval = cmt.period,
        originCounterParticipant = cmt.sender,
        receivedCommitment = Option.when(verbose)(cmt.commitment),
        ownCommitment = None,
        state = CommitmentPeriodState.Buffered,
      )
    ) ++ outstanding
      .collect { case (period, counterParticipantId, CommitmentPeriodState.Outstanding) =>
        val computedCommitment =
          if (verbose)
            computed
              .collectFirst {
                case (compPeriod, `counterParticipantId`, commitment)
                    if compPeriod.overlaps(period) =>
                  commitment
              }
          else None
        ReceivedAcsCommitment(
          synchronizerId = synchronizerId,
          interval = period,
          originCounterParticipant = counterParticipantId,
          receivedCommitment = None,
          ownCommitment = computedCommitment,
          state = CommitmentPeriodState.Outstanding,
        )
      }
  }.toSeq
    .sortBy { case ReceivedAcsCommitment(_, interval, _, _, _, _) => interval.fromExclusive }

  def toProtoV30(
      received: Iterable[ReceivedAcsCommitment]
  ): Seq[v30.ReceivedAcsCommitmentPerSynchronizer] = {
    received.groupBy(_.synchronizerId).map { case (synchronizer, commitment) =>
      v30.ReceivedAcsCommitmentPerSynchronizer(
        synchronizer.toProtoPrimitive,
        commitment.map { cmt =>
          v30.ReceivedAcsCommitment(
            Some(
              v30.Interval(
                Some(cmt.interval.fromExclusive.toProtoTimestamp),
                Some(cmt.interval.toInclusive.toProtoTimestamp),
              )
            ),
            cmt.originCounterParticipant.toProtoPrimitive,
            cmt.receivedCommitment.map(Digest.hashedDigestTypeToProto),
            cmt.ownCommitment.map(Digest.hashedDigestTypeToProto),
            cmt.state.toReceivedCommitmentStateProtoV30,
          )
        }.toSeq,
      )
    }
  }.toSeq
}
