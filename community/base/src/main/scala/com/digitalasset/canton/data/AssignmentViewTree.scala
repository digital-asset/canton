// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functor.*
import com.digitalasset.canton.ProtoDeserializationError.{InvariantViolation, OtherError}
import com.digitalasset.canton.crypto.{CryptoPureApi, HashOps, HashPurpose, Salt, Signature}
import com.digitalasset.canton.data.MerkleTree.RevealSubtree
import com.digitalasset.canton.data.ReassignmentRef.ReassignmentIdRef
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.messages.AssignmentMediatorMessage
import com.digitalasset.canton.protocol.{ReassignmentId, RootHash, Stakeholders, ViewHash, v30, v31}
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.{
  OpaquePhysicalSynchronizerId,
  ParticipantId,
  PhysicalSynchronizerId,
}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{
  ProtoUnvalidatedSeq,
  ProtoUnvalidatedString,
  ProtoUnvalidatedTimestamp,
  ProtoValidation,
}
import com.digitalasset.canton.version.{
  EmptyOptionExactlyUntilExclusive,
  HasProtocolVersionedWrapper,
  HasToByteString,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContext,
  VersioningCompanionContextMemoization,
}
import com.google.protobuf.ByteString

import java.util.UUID

/** an assignment request embedded in a Merkle tree. The view may or may not be blinded. */
final case class AssignmentViewTree(
    commonData: MerkleTreeLeaf[AssignmentCommonData],
    view: MerkleTree[AssignmentView],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      AssignmentViewTree.type
    ],
    hashOps: HashOps,
) extends GenReassignmentViewTree[
      AssignmentCommonData,
      AssignmentView,
      AssignmentViewTree,
    ](commonData, view)(hashOps)
    with HasProtocolVersionedWrapper[AssignmentViewTree]
    with ReassignmentViewTree {

  override private[data] def withBlindedSubtrees(
      optimizedBlindingPolicy: PartialFunction[RootHash, MerkleTree.BlindingCommand]
  ): MerkleTree[AssignmentViewTree] = {

    if (
      optimizedBlindingPolicy.applyOrElse(
        commonData.rootHash,
        (_: RootHash) => RevealSubtree,
      ) =!= RevealSubtree
    )
      throw new IllegalArgumentException("Blinding of common data is not supported.")

    AssignmentViewTree(
      commonData,
      view.doBlind(optimizedBlindingPolicy),
    )(representativeProtocolVersion, hashOps)
  }

  /** Creates the mediator message for the assignment: the `commonData` remains revealed and the
    * `view` is blinded. Fails if the protocol version of the target synchronizer is not supported.
    */
  def mediatorMessage(
      submittingParticipantSignature: Signature
  ): Either[String, AssignmentMediatorMessage] =
    commonData.unwrap.value.targetPsid.flatMap { targetPsid =>
      AssignmentMediatorMessage.create(
        AssignmentViewTree(commonData, view.blindFully)(representativeProtocolVersion, hashOps),
        submittingParticipantSignature,
        targetPsid.unwrap,
      )(
        AssignmentMediatorMessage.protocolVersionRepresentativeFor(
          targetPsid.unwrap.protocolVersion
        )
      )
    }

  override def prettyCompanion: PrettyPrintingCompanion[AssignmentViewTree] = AssignmentViewTree

  @transient override protected lazy val companionObj: AssignmentViewTree.type =
    AssignmentViewTree
}

object AssignmentViewTree
    extends VersioningCompanionContext[
      AssignmentViewTree,
      (HashOps, Target[ProtocolVersionValidation]),
    ]
    with PrettyPrintingCompanion[AssignmentViewTree] {

  override protected val pretty: Pretty[AssignmentViewTree] = prettyOfClass(
    param("common data", _.commonData),
    param("view", _.view),
  )

  override val name: String = "AssignmentViewTree"

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.ReassignmentViewTree)(
      supportedProtoVersion(_)((context, proto) => fromProtoV30(context)(proto)),
      _.toProtoV30,
    )
  )

  def apply(
      commonData: MerkleTreeLeaf[AssignmentCommonData],
      view: MerkleTree[AssignmentView],
      targetProtocolVersion: Target[ProtocolVersion],
      hashOps: HashOps,
  ): AssignmentViewTree =
    AssignmentViewTree(commonData, view)(
      AssignmentViewTree.protocolVersionRepresentativeFor(targetProtocolVersion.unwrap),
      hashOps,
    )

  def fromProtoV30(context: (HashOps, Target[ProtocolVersionValidation]))(
      assignmentViewTreeP: v30.ReassignmentViewTree
  ): ParsingResult[AssignmentViewTree] = {
    val (hashOps, targetPVV) = context
    for {
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      res <- GenReassignmentViewTree.fromProtoV30(
        AssignmentCommonData.fromByteString(targetPVV.unwrap, hashOps, _),
        AssignmentView.fromByteString(targetPVV.unwrap, hashOps, _),
      )((commonData, view) => AssignmentViewTree(commonData, view)(rpv, hashOps))(
        assignmentViewTreeP
      )
    } yield res
  }
}

/** Aggregates the data of an assignment request that is sent to the mediator and the involved
  * participants.
  *
  * @param salt
  *   Salt for blinding the Merkle hash
  * @param sourceSynchronizerId
  *   The synchronizer from which the contract is reassigned. Its protocol version is not validated,
  *   as participants that are not connected to it may not support it.
  * @param targetSynchronizerId
  *   The synchronizer on which the contract is assigned
  * @param targetMediatorGroup
  *   The mediator that coordinates the assignment request on the target synchronizer
  * @param stakeholders
  *   The stakeholders of the reassigned contract
  * @param uuid
  *   The uuid of the assignment request
  * @param submitterMetadata
  *   information about the submission
  * @param reassigningParticipants
  *   The list of reassigning participants
  */
final case class AssignmentCommonData private (
    override val salt: Salt,
    sourceSynchronizerId: Source[OpaquePhysicalSynchronizerId],
    targetSynchronizerId: Target[OpaquePhysicalSynchronizerId],
    targetMediatorGroup: MediatorGroupRecipient,
    stakeholders: Stakeholders,
    uuid: UUID,
    submitterMetadata: ReassignmentSubmitterMetadata,
    reassigningParticipants: Set[ParticipantId],
    unassignmentTs: CantonTimestamp,
)(
    hashOps: HashOps,
    override val deserializedFrom: Option[ByteString],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      AssignmentCommonData.type
    ]
) extends MerkleTreeLeaf[AssignmentCommonData](hashOps)
    with HasProtocolVersionedWrapper[AssignmentCommonData]
    with ReassignmentCommonData {

  @transient override protected lazy val companionObj: AssignmentCommonData.type =
    AssignmentCommonData

  // Ensures the invariants hold
  validateInstance().valueOr(err => throw new IllegalArgumentException(err))

  protected def toProtoV30: v30.AssignmentCommonData =
    v30.AssignmentCommonData(
      salt = Some(salt.toProtoV30),
      sourcePhysicalSynchronizerId = sourceSynchronizerId.unwrap.toProtoPrimitive,
      targetPhysicalSynchronizerId = targetSynchronizerId.unwrap.toProtoPrimitive,
      targetMediatorGroup = targetMediatorGroup.group.value,
      stakeholders = Some(stakeholders.toProtoV30),
      uuid = ProtoConverter.UuidConverter.toProtoPrimitive(uuid),
      submitterMetadata = Some(submitterMetadata.toProtoV30),
      reassigningParticipantUids =
        reassigningParticipants.map(_.uid.toProtoPrimitive.toProtoUnvalidated).toSeq,
      unassignmentTs = Some(unassignmentTs.toProtoTimestamp),
    )

  protected def toProtoV31: v31.AssignmentCommonData =
    v31.AssignmentCommonData(
      salt = Some(salt.toProtoV30),
      sourcePhysicalSynchronizerId = sourceSynchronizerId.unwrap.toProtoPrimitive,
      targetPhysicalSynchronizerId = targetSynchronizerId.unwrap.toProtoPrimitive,
      targetMediatorGroup = targetMediatorGroup.group.value,
      stakeholders = Some(stakeholders.toProtoV30),
      uuid = ProtoConverter.UuidConverter.toProtoPrimitive(uuid),
      submitterMetadata = Some(submitterMetadata.toProtoV31),
      reassigningParticipantUids =
        reassigningParticipants.map(_.uid.toProtoPrimitive.toProtoUnvalidated).toSeq,
      unassignmentTs = Some(unassignmentTs.toProtoTimestamp),
    )

  /** The target synchronizer, or an error if its protocol version is not supported. */
  def targetPsid: Either[String, Target[PhysicalSynchronizerId]] =
    targetSynchronizerId.unwrap.parseAsPhysical().map(Target(_))

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  override def hashPurpose: HashPurpose = HashPurpose.AssignmentCommonData

  override def prettyCompanion: PrettyPrintingCompanion[AssignmentCommonData] =
    AssignmentCommonData
}

object AssignmentCommonData
    extends VersioningCompanionContextMemoization[AssignmentCommonData, HashOps]
    with PrettyPrintingCompanion[AssignmentCommonData] {
  override val name: String = "AssignmentCommonData"

  override protected val pretty: Pretty[AssignmentCommonData] = prettyOfClass(
    param("submitter metadata", _.submitterMetadata),
    param("target synchronizer id", _.targetSynchronizerId),
    param("target mediator group", _.targetMediatorGroup),
    param("stakeholders", _.stakeholders),
    param("reassigning participants", _.reassigningParticipants),
    param("uuid", _.uuid),
    param("salt", _.salt),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.AssignmentCommonData)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV30),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.v38)(
      v31.AssignmentCommonData
    )(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV31),
      _.toProtoV31,
    ),
  )

  private[data] val maxSequencingTimeInvariant = EmptyOptionExactlyUntilExclusive[
    AssignmentCommonData,
    AssignmentCommonData.type,
    CantonTimestamp,
  ](
    _.submitterMetadata.maxSequencingTime,
    "submitterMetadata.maxSequencingTime",
    protocolVersionRepresentativeFor(ProtocolVersion.v38),
  )

  override val invariants = Seq(maxSequencingTimeInvariant)

  def create(hashOps: HashOps)(
      salt: Salt,
      sourcePsid: Source[OpaquePhysicalSynchronizerId],
      targetPsid: Target[PhysicalSynchronizerId],
      targetMediatorGroup: MediatorGroupRecipient,
      stakeholders: Stakeholders,
      uuid: UUID,
      submitterMetadata: ReassignmentSubmitterMetadata,
      reassigningParticipants: Set[ParticipantId],
      unassignmentTs: CantonTimestamp,
  ): AssignmentCommonData = AssignmentCommonData(
    salt = salt,
    sourceSynchronizerId = sourcePsid,
    targetSynchronizerId = targetPsid.map(_.opaque),
    targetMediatorGroup = targetMediatorGroup,
    stakeholders = stakeholders,
    uuid = uuid,
    submitterMetadata = submitterMetadata,
    reassigningParticipants = reassigningParticipants,
    unassignmentTs = unassignmentTs,
  )(hashOps, None)(
    AssignmentCommonData.protocolVersionRepresentativeFor(targetPsid.unwrap.protocolVersion)
  )

  private[this] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      assignmentCommonDataP: v30.AssignmentCommonData,
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentCommonData] = {
    val v30.AssignmentCommonData(
      saltP,
      sourceSynchronizerP,
      targetSynchronizerP,
      unassignmentTsP,
      stakeholdersP,
      uuidP,
      targetMediatorGroupP,
      submitterMetadataPO,
      reassigningParticipantsP,
    ) = assignmentCommonDataP

    for {
      submitterMetadata <- ProtoConverter
        .required("submitter_metadata", submitterMetadataPO)
        .flatMap(ReassignmentSubmitterMetadata.fromProtoV30(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      assignmentCommonData <- fromProto(
        pvv,
        hashOps,
        saltP,
        sourceSynchronizerP,
        targetSynchronizerP,
        unassignmentTsP,
        stakeholdersP,
        uuidP,
        targetMediatorGroupP,
        submitterMetadata,
        reassigningParticipantsP,
        rpv,
      )(bytes)
    } yield assignmentCommonData
  }

  private[this] def fromProtoV31(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      assignmentCommonDataP: v31.AssignmentCommonData,
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentCommonData] = {
    val v31.AssignmentCommonData(
      saltP,
      sourceSynchronizerP,
      targetSynchronizerP,
      unassignmentTsP,
      stakeholdersP,
      uuidP,
      targetMediatorGroupP,
      submitterMetadataPO,
      reassigningParticipantsP,
    ) = assignmentCommonDataP

    for {
      submitterMetadata <- ProtoConverter
        .required("submitter_metadata", submitterMetadataPO)
        .flatMap(ReassignmentSubmitterMetadata.fromProtoV31(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(31))
      assignmentCommonData <- fromProto(
        pvv,
        hashOps,
        saltP,
        sourceSynchronizerP,
        targetSynchronizerP,
        unassignmentTsP,
        stakeholdersP,
        uuidP,
        targetMediatorGroupP,
        submitterMetadata,
        reassigningParticipantsP,
        rpv,
      )(bytes)
    } yield assignmentCommonData
  }

  private[this] def fromProto(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      saltP: Option[com.digitalasset.canton.crypto.v30.Salt],
      sourceSynchronizerP: ProtoUnvalidatedString,
      targetSynchronizerP: ProtoUnvalidatedString,
      unassignmentTsP: Option[ProtoUnvalidatedTimestamp],
      stakeholdersP: Option[v30.Stakeholders],
      uuidP: ProtoUnvalidatedString,
      targetMediatorGroupP: Int,
      submitterMetadata: ReassignmentSubmitterMetadata,
      reassigningParticipantsP: ProtoUnvalidatedSeq[ProtoUnvalidatedString],
      rpv: RepresentativeProtocolVersion[AssignmentCommonData.type],
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentCommonData] =
    for {
      salt <- ProtoConverter.parseRequired(Salt.fromProtoV30, "salt", saltP)
      sourceSynchronizerId <- ProtoValidation
        .validateThen(
          sourceSynchronizerP,
          "source_physical_synchronizer_id",
          pvv,
        )(OpaquePhysicalSynchronizerId.fromProtoPrimitive)
        .map(Source(_))
      targetSynchronizerId <- ProtoValidation
        .validateThen(
          targetSynchronizerP,
          "target_physical_synchronizer_id",
          pvv,
        )(OpaquePhysicalSynchronizerId.fromProtoPrimitive)
        .map(Target(_))
      targetMediatorGroup <- ProtoConverter.parseNonNegativeInt(
        "target_mediator_group",
        targetMediatorGroupP,
      )
      stakeholders <- ProtoConverter.parseRequired(
        Stakeholders.fromProtoV30(pvv, _),
        "stakeholders",
        stakeholdersP,
      )
      uuid <- ProtoValidation.validateThen(uuidP, "uuid", pvv)(
        ProtoConverter.UuidConverter.fromProtoPrimitive
      )
      reassigningParticipants <- ProtoValidation
        .validateThen(
          reassigningParticipantsP,
          "reassigning_participant_uids",
          pvv,
          ProtoValidation.MaxCollectionSize,
        )(
          ParticipantId.fromProtoPrimitiveUid
        )
      unassignmentTs <- ProtoConverter
        .required("unassignment_ts", unassignmentTsP)
        .flatMap(CantonTimestamp.fromProtoTimestamp(pvv, "unassignment_ts", _))
    } yield AssignmentCommonData(
      salt,
      sourceSynchronizerId,
      targetSynchronizerId,
      MediatorGroupRecipient(targetMediatorGroup),
      stakeholders = stakeholders,
      uuid,
      submitterMetadata,
      reassigningParticipants = reassigningParticipants.toSet,
      unassignmentTs,
    )(hashOps, Some(bytes))(rpv)
}

/** Aggregates the data of an assignment request that is only sent to the involved participants
  *
  * @param salt
  *   The salt to blind the Merkle hash
  * @param reassignmentId
  *   The reassignment id read from input. Must be validated against data from the tree.
  * @param contracts
  *   The contracts to be reassigned including the instance
  */
final case class AssignmentView private (
    override val salt: Salt,
    reassignmentId: ReassignmentId,
    contracts: ContractsReassignmentBatch,
)(
    hashOps: HashOps,
    override val representativeProtocolVersion: RepresentativeProtocolVersion[AssignmentView.type],
    override val deserializedFrom: Option[ByteString],
) extends MerkleTreeLeaf[AssignmentView](hashOps)
    with HasProtocolVersionedWrapper[AssignmentView]
    with ReassignmentView {

  @transient override protected lazy val companionObj: AssignmentView.type = AssignmentView

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  def hashPurpose: HashPurpose = HashPurpose.AssignmentView

  protected def toProtoV30: v30.AssignmentView =
    v30.AssignmentView(
      salt = Some(salt.toProtoV30),
      contracts = contracts.contracts.map(_.toProtoV30),
      reassignmentId = Some(reassignmentId.toProtoV30),
    )

  protected def toProtoV31: v31.AssignmentView =
    v31.AssignmentView(
      salt = Some(salt.toProtoV30),
      contracts = contracts.contracts.map(_.toProtoV31),
      reassignmentId = Some(reassignmentId.toProtoV30),
    )

  override def prettyCompanion: PrettyPrintingCompanion[AssignmentView] = AssignmentView
}

object AssignmentView
    extends VersioningCompanionContextMemoization[AssignmentView, HashOps]
    with PrettyPrintingCompanion[AssignmentView] {
  override val name: String = "AssignmentView"

  override protected val pretty: Pretty[AssignmentView] = prettyOfClass(
    param("reassignment id", _.reassignmentId),
    param(
      "contract ids and counters",
      _.contracts.contractIdCounters,
    ), // do not log contract details because it contains confidential data
    param("salt", _.salt),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.AssignmentView)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV30),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.v37)(v31.AssignmentView)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV31),
      _.toProtoV31,
    ),
  )

  def create(hashOps: HashOps)(
      salt: Salt,
      reassignmentId: ReassignmentId,
      contracts: ContractsReassignmentBatch,
      targetProtocolVersion: Target[ProtocolVersion],
  ): Either[String, AssignmentView] = Either
    .catchOnly[IllegalArgumentException](
      AssignmentView(
        salt,
        reassignmentId,
        contracts,
      )(hashOps, protocolVersionRepresentativeFor(targetProtocolVersion.unwrap), None)
    )
    .leftMap(_.getMessage)

  private[this] def fromProto[P](
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      protoVersion: ProtoVersion,
      saltP: Option[com.digitalasset.canton.crypto.v30.Salt],
      contractsP: ProtoUnvalidatedSeq[P],
      reassignmentIdP: Option[v30.ReassignmentId],
      parseContract: P => ParsingResult[ContractReassignment],
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentView] =
    for {
      salt <- ProtoConverter.parseRequired(Salt.fromProtoV30, "salt", saltP)
      reassignmentId <- ProtoConverter
        .parseRequired(
          ReassignmentId.fromProtoV30(pvv, _),
          "reassignment_id",
          reassignmentIdP,
        )
      contracts <- ProtoValidation
        .validateLengthThen(contractsP, "contracts", pvv, ProtoValidation.MaxCollectionSize) {
          case (contractP, _) => parseContract(contractP)
        }
        .flatMap(
          ContractsReassignmentBatch
            .create(_)
            .leftMap(err => InvariantViolation(Some("contracts"), err.toString))
        )
      rpv <- protocolVersionRepresentativeFor(protoVersion)
    } yield AssignmentView(
      salt,
      reassignmentId,
      contracts,
    )(hashOps, rpv, Some(bytes))

  private[this] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      assignmentViewP: v30.AssignmentView,
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentView] =
    fromProto(
      pvv,
      hashOps,
      ProtoVersion(30),
      assignmentViewP.salt,
      assignmentViewP.contracts,
      assignmentViewP.reassignmentId,
      ContractReassignment.fromProtoV30,
    )(bytes)

  private[this] def fromProtoV31(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      assignmentViewP: v31.AssignmentView,
  )(
      bytes: ByteString
  ): ParsingResult[AssignmentView] =
    fromProto(
      pvv,
      hashOps,
      ProtoVersion(31),
      assignmentViewP.salt,
      assignmentViewP.contracts,
      assignmentViewP.reassignmentId,
      ContractReassignment.fromProtoV31(pvv),
    )(bytes)

}

/** A fully unblinded [[AssignmentViewTree]]
  *
  * @throws java.lang.IllegalArgumentException
  *   if the [[tree]] is not fully unblinded
  */
final case class FullAssignmentTree(tree: AssignmentViewTree)
    extends FullReassignmentViewTree
    with HasToByteString {
  require(tree.isFullyUnblinded, "an assignment request must be fully unblinded")

  protected[this] val commonData: AssignmentCommonData = tree.commonData.tryUnwrap
  protected[this] val view: AssignmentView = tree.view.tryUnwrap

  def reassignmentId: ReassignmentId = view.reassignmentId

  override def reassignmentRef: ReassignmentIdRef = ReassignmentIdRef(reassignmentId)

  def unassignmentTs: CantonTimestamp = commonData.unassignmentTs

  def isReassignmentIdValid: Boolean = {
    val expected = reassignmentId match {
      case _: ReassignmentId.V0 =>
        ReassignmentId.V0(
          sourceSynchronizer.map(_.logical),
          targetSynchronizer.map(_.logical),
          unassignmentTs,
          contracts.contractIdCounters.toMap.forgetNE,
        )
    }
    reassignmentId === expected
  }

  def mediatorMessage(
      submittingParticipantSignature: Signature
  ): Either[String, AssignmentMediatorMessage] =
    tree.mediatorMessage(submittingParticipantSignature)

  // Synchronizers
  def sourceSynchronizer: Source[OpaquePhysicalSynchronizerId] =
    commonData.sourceSynchronizerId
  def targetSynchronizer: Target[OpaquePhysicalSynchronizerId] = commonData.targetSynchronizerId

  override def psid: OpaquePhysicalSynchronizerId = commonData.targetSynchronizerId.unwrap
  override def mediator: MediatorGroupRecipient = commonData.targetMediatorGroup

  override def toBeSigned: Option[RootHash] = Some(tree.rootHash)

  override def viewHash: ViewHash = tree.viewHash

  override def rootHash: RootHash = tree.rootHash

  override def prettyCompanion: PrettyPrintingCompanion[FullAssignmentTree] = FullAssignmentTree

  override def toByteString: ByteString = tree.toByteString
}

object FullAssignmentTree extends PrettyPrintingCompanion[FullAssignmentTree] {

  override protected val pretty: Pretty[FullAssignmentTree] = prettyOfClass(unnamedParam(_.tree))

  def fromByteString(
      crypto: CryptoPureApi,
      targetPVV: Target[ProtocolVersionValidation],
  )(bytes: ByteString): ParsingResult[FullAssignmentTree] =
    for {
      tree <- AssignmentViewTree.fromByteString(
        targetPVV.value,
        (crypto, targetPVV),
        bytes,
      )
      _ <- Either.cond(
        tree.isFullyUnblinded,
        (),
        OtherError(s"Assignment request ${tree.rootHash} is not fully unblinded"),
      )
    } yield FullAssignmentTree(tree)
}
