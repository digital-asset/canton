// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.syntax.either.*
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
  * @throws java.lang.IllegalArgumentException
  *   if the common data is blinded, the view is not blinded, or the target synchronizer runs an
  *   unsupported protocol version
  */
final case class AssignmentMediatorMessage(
    tree: AssignmentViewTree,
    override val submittingParticipantSignature: Signature,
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

  override val psid: PhysicalSynchronizerId = commonData.targetSynchronizerId.unwrap.tryAsPhysical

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
      _ <- Either.cond(
        tree.commonData.isFullyUnblinded,
        (),
        OtherError(s"Assignment common data is blinded in request ${tree.rootHash}"),
      )
      _ <- Either.cond(
        tree.view.isBlinded,
        (),
        OtherError(s"Assignment view data is not blinded in request ${tree.rootHash}"),
      )
      _ <- tree.commonData.tryUnwrap.targetSynchronizerId.unwrap
        .parseAsPhysical()
        .leftMap(ValueConversionError("target_physical_synchronizer_id", _))
      submittingParticipantSignature <- ProtoConverter
        .required(
          "AssignmentMediatorMessage.submittingParticipantSignature",
          submittingParticipantSignaturePO,
        )
        .flatMap(Signature.fromProtoV30(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
    } yield AssignmentMediatorMessage(tree, submittingParticipantSignature)(rpv)
  }

  override def name: String = "AssignmentMediatorMessage"
}
