// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.ProtoDeserializationError.{InvariantViolation, OtherError}
import com.digitalasset.canton.error.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.v30
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{ProtoUnvalidatedSeq, ProtoValidation}
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.empty
import pprint.Tree

import scala.annotation.unused

/** Verdicts sent from the mediator to the participants inside the [[ConfirmationResultMessage]] */
sealed trait Verdict
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion
    with HasProtocolVersionedWrapper[Verdict] {

  def isApprove: Boolean = false

  /** Whether the verdict represents a timeout that the mediator has determined. */
  def isTimeoutDeterminedByMediator: Boolean

  @transient override protected lazy val companionObj: Verdict.type = Verdict

  private[messages] def toProtoV30: v30.Verdict
}

object Verdict
    extends VersioningCompanion[Verdict]
    with ProtocolVersionedCompanionDbHelpers[Verdict] {

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.Verdict)(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  final case class Approve private ()(
      override val representativeProtocolVersion: RepresentativeProtocolVersion[Verdict.type]
  ) extends Verdict {

    override def isApprove: Boolean = true

    override def isTimeoutDeterminedByMediator: Boolean = false

    private[messages] override def toProtoV30: v30.Verdict =
      v30.Verdict(someVerdict = v30.Verdict.SomeVerdict.Approve(empty.Empty()))

    override def prettyCompanion: PrettyPrintingCompanion[Approve] = Approve
  }

  object Approve extends PrettyPrintingCompanion[Approve] {

    override protected val pretty: Pretty[Approve] = prettyOfString(_ => "Approve")

    def create(protocolVersion: ProtocolVersion): Approve = Approve()(
      Verdict.protocolVersionRepresentativeFor(protocolVersion)
    )

    private[messages] def fromProtoV30(
        @unused approveP: empty.Empty,
        rpv: RepresentativeProtocolVersion[Verdict.type],
    ): ParsingResult[Approve] = Right(Approve()(rpv))
  }

  final case class MediatorReject private (
      reason: com.google.rpc.status.Status,
      isMalformed: Boolean,
  )(
      override val representativeProtocolVersion: RepresentativeProtocolVersion[Verdict.type]
  ) extends Verdict {

    private[messages] override def toProtoV30: v30.Verdict =
      v30.Verdict(v30.Verdict.SomeVerdict.MediatorReject(toProtoMediatorRejectV30))

    def toProtoMediatorRejectV30: v30.MediatorReject =
      v30.MediatorReject(reason = Some(reason), isMalformed = isMalformed)

    override def prettyCompanion: PrettyPrintingCompanion[MediatorReject] = MediatorReject

    override def isTimeoutDeterminedByMediator: Boolean =
      DecodedCantonError.fromGrpcStatus(reason).exists(_.code.id === MediatorError.Timeout.id)

    def errorDetails: ErrorDetails = ErrorDetails(reason, isMalformed)
  }

  object MediatorReject extends PrettyPrintingCompanion[MediatorReject] {

    override protected val pretty: Pretty[MediatorReject] = prettyOfClass(
      unnamedParam(_.reason),
      param("isMalformed", _.isMalformed),
    )

    /** Creates a mediator rejection, unless `status` has the code OK. */
    def create(
        status: com.google.rpc.status.Status,
        isMalformed: Boolean,
        protocolVersion: ProtocolVersion,
    ): Either[String, MediatorReject] =
      createInternal(status, isMalformed)(Verdict.protocolVersionRepresentativeFor(protocolVersion))
        .leftMap(_.message)

    /** Creates the mediator rejection for a mediator error, whose status never has the code OK. */
    def fromMediatorError(error: MediatorError, protocolVersion: ProtocolVersion): MediatorReject =
      MediatorReject(error.rpcStatusWithoutLoggingContext(), error.isMalformed)(
        Verdict.protocolVersionRepresentativeFor(protocolVersion)
      )

    private def createInternal(status: com.google.rpc.status.Status, isMalformed: Boolean)(
        rpv: RepresentativeProtocolVersion[Verdict.type]
    ): ParsingResult[MediatorReject] =
      Either.cond(
        status.code =!= com.google.rpc.Code.OK_VALUE,
        MediatorReject(status, isMalformed)(rpv),
        InvariantViolation(None, "Rejection must not use status code OK"),
      )

    private[messages] def fromProtoV30(
        mediatorRejectP: v30.MediatorReject
    ): ParsingResult[MediatorReject] = {
      val v30.MediatorReject(statusO, isMalformed) = mediatorRejectP
      for {
        status <- ProtoConverter.required("rejection_reason", statusO)
        rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
        reject <- createInternal(status, isMalformed)(rpv)
      } yield reject
    }
  }

  /** @param reasons
    *   Mapping from the parties of a
    *   [[com.digitalasset.canton.protocol.messages.ConfirmationResponse]] to the rejection reason
    *   from the [[com.digitalasset.canton.protocol.messages.ConfirmationResponse]]
    */
  final case class ParticipantReject private (
      reasons: NonEmpty[List[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)]]
  )(
      override val representativeProtocolVersion: RepresentativeProtocolVersion[Verdict.type]
  ) extends Verdict {

    private[messages] override def toProtoV30: v30.Verdict = {
      val reasonsP =
        v30.ParticipantReject(reasons.map { case (parties, participantId, message) =>
          v30.RejectionReason(
            parties.toSeq.map(_.toProtoUnvalidated),
            Some(message.toProtoV30),
            participantId.toProtoPrimitive,
          )
        })
      v30.Verdict(someVerdict = v30.Verdict.SomeVerdict.ParticipantReject(reasonsP))
    }

    override def prettyCompanion: PrettyPrintingCompanion[ParticipantReject] = ParticipantReject

    /** Returns the first error by enriching the reason with the confirming parties and participant
      * ID who reported it.
      */
    def keyErrorDetails(implicit
        loggingContext: ErrorLoggingContext
    ): ErrorDetails = {
      if (reasons.lengthCompare(1) > 0) {
        val message = show"Request was rejected with multiple reasons. $reasons"
        loggingContext.info(message)
      }
      val (parties, participantId, localReject) = reasons.head1

      val newReason = DecodedCantonError
        .fromGrpcStatus(localReject.reason)
        .map(previous =>
          previous
            .copy(
              context = previous.context ++ Seq(
                "reported_by_participant_id" -> participantId.toProtoPrimitive,
                "confirming_parties" -> parties.mkString(", "),
              )
            )
            .rpcStatus()
        )
        .getOrElse(localReject.reason)

      ErrorDetails(newReason, reasons.head1._3.isMalformed)
    }

    override def isTimeoutDeterminedByMediator: Boolean = false
  }

  object ParticipantReject extends PrettyPrintingCompanion[ParticipantReject] {

    override protected val pretty: Pretty[ParticipantReject] = {
      import Pretty.PrettyOps

      prettyOfClass(
        unnamedParam(
          _.reasons.map { case (parties, participantId, reason) =>
            Tree.Infix(reason.toTree, s"- reported by $participantId for:", parties.toTree)
          }
        )
      )
    }

    def create(
        reasons: NonEmpty[List[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)]],
        protocolVersion: ProtocolVersion,
    ): ParticipantReject =
      ParticipantReject(reasons)(Verdict.protocolVersionRepresentativeFor(protocolVersion))

    private def fromProtoRejectionReasonsV30(
        reasonsP: ProtoUnvalidatedSeq[v30.RejectionReason],
        pv: RepresentativeProtocolVersion[Verdict.type],
        pvv: ProtocolVersionValidation,
    ): ParsingResult[ParticipantReject] =
      for {
        reasons <- ProtoValidation
          .validateLengthThen(reasonsP, "reasons", pvv, ProtoValidation.MaxCollectionSize)(
            (element, _) => fromProtoReasonV30(element, pvv)
          )
        reasonsNE <- NonEmpty
          .from(reasons.toList)
          .toRight(InvariantViolation("reasons", "must not be empty!"))
      } yield ParticipantReject(reasonsNE)(pv)

    def fromProtoV30(
        participantRejectP: v30.ParticipantReject,
        pv: RepresentativeProtocolVersion[Verdict.type],
        pvv: ProtocolVersionValidation,
    ): ParsingResult[ParticipantReject] = {
      val v30.ParticipantReject(reasonsP) = participantRejectP
      fromProtoRejectionReasonsV30(reasonsP, pv, pvv)
    }
  }

  override def name: String = "verdict"

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      verdictP: v30.Verdict,
  ): ParsingResult[Verdict] = {
    val v30.Verdict(someVerdictP) = verdictP
    import v30.Verdict.SomeVerdict as V

    protocolVersionRepresentativeFor(ProtoVersion(30)).flatMap { rpv =>
      someVerdictP match {
        case V.Approve(approveP) => Approve.fromProtoV30(approveP, rpv)
        case V.MediatorReject(mediatorRejectP) =>
          MediatorReject.fromProtoV30(mediatorRejectP)
        case V.ParticipantReject(participantRejectP) =>
          ParticipantReject.fromProtoV30(participantRejectP, rpv, pvv)
        case V.Empty => Left(OtherError("empty verdict type"))
      }
    }
  }

  private def fromProtoReasonV30(
      protoReason: v30.RejectionReason,
      pvv: ProtocolVersionValidation,
  ): ParsingResult[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)] = {
    val v30.RejectionReason(partiesP, rejectP, participantIdP) = protoReason
    for {
      parties <- ProtoValidation
        .validateThen(partiesP, "parties", pvv, ProtoValidation.MaxCollectionSize)(
          ProtoConverter.parseLfPartyId
        )
        .map(_.toSet)
      localVerdict <- ProtoConverter.parseRequired(LocalVerdict.fromProtoV30, "reject", rejectP)
      nonPositiveVerdict <- localVerdict match {
        case localReject: LocalReject => Right(localReject)
        case LocalApprove() =>
          Left(InvariantViolation("reject", "must not be approve"))
        case abstain: LocalAbstain =>
          Right(abstain)
      }
      participantId <- ProtoValidation.validateThen(
        participantIdP,
        "participant_id",
        pvv,
      )(ParticipantId.fromProtoPrimitive)
    } yield (parties, participantId, nonPositiveVerdict)
  }
}
