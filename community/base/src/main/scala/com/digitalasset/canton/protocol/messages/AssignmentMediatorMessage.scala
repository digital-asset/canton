// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError.{OtherError, ValueConversionError}
import com.digitalasset.canton.crypto.{HashOps, Signature}
import com.digitalasset.canton.data.{AssignmentCommonData, AssignmentViewTree, ViewType}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.util.ReassignmentTag.Target
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContext,
}

import java.util.UUID

/** Message sent to the mediator as part of an assignment request
  *
  * @param tree
  *   The assignment view tree blinded for the mediator
  * @param psid
  *   The physical id of the target synchronizer of the tree, checked by
  *   [[AssignmentMediatorMessage.create]]
  * @throws java.lang.IllegalArgumentException
  *   if the common data is blinded or the view is not blinded
  */
final case class AssignmentMediatorMessage private (
    tree: AssignmentViewTree,
    override val submittingParticipantSignature: Signature,
    override val psid: PhysicalSynchronizerId,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      AssignmentMediatorMessage.type
    ]
) extends ReassignmentMediatorMessage
    with HasProtocolVersionedWrapper[AssignmentMediatorMessage] {

  require(tree.commonData.isFullyUnblinded, "The assignment common data must be unblinded")
  require(tree.view.isBlinded, "The assignment view must be blinded")

  override def submittingParticipant: ParticipantId = tree.submittingParticipant

  protected[this] val commonData: AssignmentCommonData = tree.commonData.tryUnwrap

  override def mediator: MediatorGroupRecipient = commonData.targetMediatorGroup

  override def requestUuid: UUID = commonData.uuid

  override def toProtoSomeEnvelopeContentV32: v32.EnvelopeContent.SomeEnvelopeContent =
    v32.EnvelopeContent.SomeEnvelopeContent.AssignmentMediatorMessage(toProtoV30)

  def toProtoV30: v30.AssignmentMediatorMessage =
    v30.AssignmentMediatorMessage(
      tree = Some(tree.toProtoV30),
      submittingParticipantSignature = Some(submittingParticipantSignature.toProtoV30),
    )

  override def rootHash: RootHash = tree.rootHash

  override def viewType: ViewType = ViewType.AssignmentViewType

  override def prettyCompanion: PrettyPrintingCompanion[AssignmentMediatorMessage] =
    AssignmentMediatorMessage

  @transient override protected lazy val companionObj: AssignmentMediatorMessage.type =
    AssignmentMediatorMessage
}

object AssignmentMediatorMessage
    extends VersioningCompanionContext[
      AssignmentMediatorMessage,
      HashOps,
    ]
    with PrettyPrintingCompanion[AssignmentMediatorMessage] {

  override protected val pretty: Pretty[AssignmentMediatorMessage] = prettyOfClass(
    unnamedParam(_.tree)
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.AssignmentMediatorMessage)(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  /** Creates the message after checking that `psid` is the target synchronizer of `tree`. */
  def create(
      tree: AssignmentViewTree,
      submittingParticipantSignature: Signature,
      psid: PhysicalSynchronizerId,
  )(
      representativeProtocolVersion: RepresentativeProtocolVersion[AssignmentMediatorMessage.type]
  ): Either[String, AssignmentMediatorMessage] = {
    val treeTargetSynchronizerId = tree.commonData.unwrap.value.targetSynchronizerId.unwrap
    Either.cond(
      psid.opaque === treeTargetSynchronizerId,
      AssignmentMediatorMessage(tree, submittingParticipantSignature, psid)(
        representativeProtocolVersion
      ),
      s"The physical synchronizer id $psid is not the target synchronizer $treeTargetSynchronizerId of the tree",
    )
  }

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      assignmentMediatorMessageP: v30.AssignmentMediatorMessage,
  ): ParsingResult[AssignmentMediatorMessage] = {
    val v30.AssignmentMediatorMessage(treePO, submittingParticipantSignaturePO) =
      assignmentMediatorMessageP
    for {
      tree <- ProtoConverter
        .required("AssignmentMediatorMessage.tree", treePO)
        .flatMap(AssignmentViewTree.fromProtoV30((hashOps, Target(pvv))))
      commonData <- tree.commonData.unwrap.leftMap(_ =>
        OtherError(s"Assignment common data is blinded in request ${tree.rootHash}")
      )
      _ <- Either.cond(
        tree.view.isBlinded,
        (),
        OtherError(s"Assignment view data is not blinded in request ${tree.rootHash}"),
      )
      targetPsid <- commonData.targetSynchronizerId.unwrap
        .parseAsPhysical()
        .leftMap(ValueConversionError("target_physical_synchronizer_id", _))
      submittingParticipantSignature <- ProtoConverter
        .required(
          "AssignmentMediatorMessage.submittingParticipantSignature",
          submittingParticipantSignaturePO,
        )
        .flatMap(Signature.fromProtoV30(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      message <- create(tree, submittingParticipantSignature, targetPsid)(rpv)
        .leftMap(OtherError(_))
    } yield message
  }

  override def name: String = "AssignmentMediatorMessage"
}
