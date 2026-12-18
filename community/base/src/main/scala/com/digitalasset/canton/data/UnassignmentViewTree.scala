// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError.{InvariantViolation, OtherError}
import com.digitalasset.canton.crypto.{CryptoPureApi, HashOps, HashPurpose, Salt, Signature}
import com.digitalasset.canton.data.MerkleTree.RevealSubtree
import com.digitalasset.canton.data.ReassignmentRef.ContractIdRef
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.messages.UnassignmentMediatorMessage
import com.digitalasset.canton.protocol.{RootHash, Stakeholders, ViewHash, v30, v31}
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

/** An unassignment request embedded in a Merkle tree. The view may or may not be blinded. */
final case class UnassignmentViewTree(
    commonData: MerkleTreeLeaf[UnassignmentCommonData],
    view: MerkleTree[UnassignmentView],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      UnassignmentViewTree.type
    ],
    hashOps: HashOps,
) extends GenReassignmentViewTree[
      UnassignmentCommonData,
      UnassignmentView,
      UnassignmentViewTree,
    ](commonData, view)(hashOps)
    with HasProtocolVersionedWrapper[UnassignmentViewTree]
    with ReassignmentViewTree {

  override private[data] def withBlindedSubtrees(
      optimizedBlindingPolicy: PartialFunction[RootHash, MerkleTree.BlindingCommand]
  ): MerkleTree[UnassignmentViewTree] = {

    if (
      optimizedBlindingPolicy.applyOrElse(
        commonData.rootHash,
        (_: RootHash) => RevealSubtree,
      ) =!= RevealSubtree
    )
      throw new IllegalArgumentException("Blinding of common data is not supported.")

    UnassignmentViewTree(
      commonData,
      view.doBlind(optimizedBlindingPolicy),
    )(representativeProtocolVersion, hashOps)
  }

  /** Creates the mediator message for the unassignment: the `commonData` remains revealed and the
    * `view` is blinded.
    */
  def mediatorMessage(
      submittingParticipantSignature: Signature,
      protocolVersion: ProtocolVersion,
  ): UnassignmentMediatorMessage =
    UnassignmentMediatorMessage(
      UnassignmentViewTree(commonData, view.blindFully)(representativeProtocolVersion, hashOps),
      submittingParticipantSignature,
    )(
      UnassignmentMediatorMessage.protocolVersionRepresentativeFor(protocolVersion)
    )

  override def prettyCompanion: PrettyPrintingCompanion[UnassignmentViewTree] =
    UnassignmentViewTree

  @transient override protected lazy val companionObj: UnassignmentViewTree.type =
    UnassignmentViewTree
}

object UnassignmentViewTree
    extends VersioningCompanionContext[
      UnassignmentViewTree,
      (HashOps, Source[ProtocolVersionValidation]),
    ]
    with PrettyPrintingCompanion[UnassignmentViewTree] {

  override val name: String = "UnassignmentViewTree"

  override protected val pretty: Pretty[UnassignmentViewTree] = prettyOfClass(
    param("common data", _.commonData),
    param("view", _.view),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.ReassignmentViewTree)(
      supportedProtoVersion(_)((context, proto) => fromProtoV30(context)(proto)),
      _.toProtoV30,
    )
  )

  def apply(
      commonData: MerkleTreeLeaf[UnassignmentCommonData],
      view: MerkleTree[UnassignmentView],
      sourceProtocolVersion: Source[ProtocolVersion],
      hashOps: HashOps,
  ): UnassignmentViewTree =
    UnassignmentViewTree(commonData, view)(
      UnassignmentViewTree.protocolVersionRepresentativeFor(sourceProtocolVersion.unwrap),
      hashOps,
    )

  def fromProtoV30(context: (HashOps, Source[ProtocolVersionValidation]))(
      unassignmentViewTreeP: v30.ReassignmentViewTree
  ): ParsingResult[UnassignmentViewTree] = {
    val (hashOps, expectedProtocolVersion) = context

    for {
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      res <- GenReassignmentViewTree.fromProtoV30(
        UnassignmentCommonData.fromByteString(expectedProtocolVersion.unwrap, hashOps, _),
        UnassignmentView.fromByteString(expectedProtocolVersion.unwrap, hashOps, _),
      )((commonData, view) =>
        UnassignmentViewTree(commonData, view)(
          rpv,
          hashOps,
        )
      )(unassignmentViewTreeP)
    } yield res

  }
}

/** Aggregates the data of an unassignment request that is sent to the mediator and the involved
  * participants.
  *
  * @param salt
  *   Salt for blinding the Merkle hash
  * @param sourceSynchronizerId
  *   The synchronizer to which the unassignment request is sent
  * @param sourceMediatorGroup
  *   The mediator that coordinates the unassignment request on the source synchronizer
  * @param stakeholders
  *   Information about the stakeholders and signatories
  * @param reassigningParticipants
  *   The list of reassigning participants
  * @param uuid
  *   The request UUID of the unassignment
  * @param submitterMetadata
  *   information about the submission
  */
final case class UnassignmentCommonData private (
    override val salt: Salt,
    sourceSynchronizerId: Source[PhysicalSynchronizerId],
    sourceMediatorGroup: MediatorGroupRecipient,
    stakeholders: Stakeholders,
    reassigningParticipants: Set[ParticipantId],
    uuid: UUID,
    submitterMetadata: ReassignmentSubmitterMetadata,
)(
    hashOps: HashOps,
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      UnassignmentCommonData.type
    ],
    override val deserializedFrom: Option[ByteString],
) extends MerkleTreeLeaf[UnassignmentCommonData](hashOps)
    with ReassignmentCommonData
    with HasProtocolVersionedWrapper[UnassignmentCommonData] {

  @transient override protected lazy val companionObj: UnassignmentCommonData.type =
    UnassignmentCommonData

  // Ensures the invariants hold
  validateInstance().valueOr(err => throw new IllegalArgumentException(err))

  protected def toProtoV30: v30.UnassignmentCommonData =
    v30.UnassignmentCommonData(
      salt = Some(salt.toProtoV30),
      sourcePhysicalSynchronizerId = sourceSynchronizerId.unwrap.toProtoPrimitive,
      sourceMediatorGroup = sourceMediatorGroup.group.value,
      stakeholders = Some(stakeholders.toProtoV30),
      uuid = ProtoConverter.UuidConverter.toProtoPrimitive(uuid),
      submitterMetadata = Some(submitterMetadata.toProtoV30),
      reassigningParticipantUids =
        reassigningParticipants.toSeq.map(p => p.uid.toProtoPrimitive.toProtoUnvalidated),
    )

  protected def toProtoV31: v31.UnassignmentCommonData =
    v31.UnassignmentCommonData(
      salt = Some(salt.toProtoV30),
      sourcePhysicalSynchronizerId = sourceSynchronizerId.unwrap.toProtoPrimitive,
      sourceMediatorGroup = sourceMediatorGroup.group.value,
      stakeholders = Some(stakeholders.toProtoV30),
      uuid = ProtoConverter.UuidConverter.toProtoPrimitive(uuid),
      submitterMetadata = Some(submitterMetadata.toProtoV31),
      reassigningParticipantUids =
        reassigningParticipants.toSeq.map(p => p.uid.toProtoPrimitive.toProtoUnvalidated),
    )

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  override def hashPurpose: HashPurpose = HashPurpose.UnassignmentCommonData

  override def prettyCompanion: PrettyPrintingCompanion[UnassignmentCommonData] =
    UnassignmentCommonData
}

object UnassignmentCommonData
    extends VersioningCompanionContextMemoization[
      UnassignmentCommonData,
      HashOps,
    ]
    with PrettyPrintingCompanion[UnassignmentCommonData] {
  override val name: String = "UnassignmentCommonData"

  override protected val pretty: Pretty[UnassignmentCommonData] = prettyOfClass(
    param("submitter metadata", _.submitterMetadata),
    param("source synchronizer id", _.sourceSynchronizerId),
    param("source mediator group", _.sourceMediatorGroup),
    param("stakeholders", _.stakeholders),
    param("reassigning participants", _.reassigningParticipants),
    param("uuid", _.uuid),
    param("salt", _.salt),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.UnassignmentCommonData)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV30),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.v38)(
      v31.UnassignmentCommonData
    )(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV31),
      _.toProtoV31,
    ),
  )

  private[data] val maxSequencingTimeInvariant = EmptyOptionExactlyUntilExclusive[
    UnassignmentCommonData,
    UnassignmentCommonData.type,
    CantonTimestamp,
  ](
    _.submitterMetadata.maxSequencingTime,
    "submitterMetadata.maxSequencingTime",
    protocolVersionRepresentativeFor(ProtocolVersion.v38),
  )

  override val invariants = Seq(maxSequencingTimeInvariant)

  def create(hashOps: HashOps)(
      salt: Salt,
      sourceSynchronizer: Source[PhysicalSynchronizerId],
      sourceMediatorGroup: MediatorGroupRecipient,
      stakeholders: Stakeholders,
      reassigningParticipants: Set[ParticipantId],
      uuid: UUID,
      submitterMetadata: ReassignmentSubmitterMetadata,
      sourceProtocolVersion: Source[ProtocolVersion],
  ): UnassignmentCommonData = UnassignmentCommonData(
    salt = salt,
    sourceSynchronizerId = sourceSynchronizer,
    sourceMediatorGroup = sourceMediatorGroup,
    stakeholders = stakeholders,
    reassigningParticipants = reassigningParticipants,
    uuid = uuid,
    submitterMetadata = submitterMetadata,
  )(hashOps, protocolVersionRepresentativeFor(sourceProtocolVersion.value), None)

  private[this] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      unassignmentCommonDataP: v30.UnassignmentCommonData,
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentCommonData] = {
    val v30.UnassignmentCommonData(
      saltP,
      sourceSynchronizerP,
      stakeholdersP,
      reassigningParticipantUidsP,
      uuidP,
      sourceMediatorGroupP,
      submitterMetadataPO,
    ) = unassignmentCommonDataP

    for {
      submitterMetadata <- ProtoConverter
        .required("submitter_metadata", submitterMetadataPO)
        .flatMap(ReassignmentSubmitterMetadata.fromProtoV30(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
      unassignmentCommonData <- fromProto(
        pvv,
        hashOps,
        saltP,
        sourceSynchronizerP,
        stakeholdersP,
        reassigningParticipantUidsP,
        uuidP,
        sourceMediatorGroupP,
        submitterMetadata,
        rpv,
      )(bytes)
    } yield unassignmentCommonData
  }

  private[this] def fromProtoV31(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      unassignmentCommonDataP: v31.UnassignmentCommonData,
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentCommonData] = {
    val v31.UnassignmentCommonData(
      saltP,
      sourceSynchronizerP,
      stakeholdersP,
      reassigningParticipantUidsP,
      uuidP,
      sourceMediatorGroupP,
      submitterMetadataPO,
    ) = unassignmentCommonDataP

    for {
      submitterMetadata <- ProtoConverter
        .required("submitter_metadata", submitterMetadataPO)
        .flatMap(ReassignmentSubmitterMetadata.fromProtoV31(pvv, _))
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(31))
      unassignmentCommonData <- fromProto(
        pvv,
        hashOps,
        saltP,
        sourceSynchronizerP,
        stakeholdersP,
        reassigningParticipantUidsP,
        uuidP,
        sourceMediatorGroupP,
        submitterMetadata,
        rpv,
      )(bytes)
    } yield unassignmentCommonData
  }

  private[this] def fromProto(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      saltP: Option[com.digitalasset.canton.crypto.v30.Salt],
      sourceSynchronizerP: ProtoUnvalidatedString,
      stakeholdersP: Option[v30.Stakeholders],
      reassigningParticipantUidsP: ProtoUnvalidatedSeq[ProtoUnvalidatedString],
      uuidP: ProtoUnvalidatedString,
      sourceMediatorGroupP: Int,
      submitterMetadata: ReassignmentSubmitterMetadata,
      rpv: RepresentativeProtocolVersion[UnassignmentCommonData.type],
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentCommonData] =
    for {
      salt <- ProtoConverter.parseRequired(Salt.fromProtoV30, "salt", saltP)
      sourceSynchronizerId <- ProtoValidation
        .validateThen(
          sourceSynchronizerP,
          "source_physical_synchronizer_id",
          pvv,
        )(PhysicalSynchronizerId.fromProtoPrimitive)
        .map(Source(_))
      sourceMediatorGroup <- ProtoConverter.parseNonNegativeInt(
        "source_mediator_group",
        sourceMediatorGroupP,
      )

      stakeholders <- ProtoConverter.parseRequired(
        Stakeholders.fromProtoV30(pvv, _),
        "stakeholders",
        stakeholdersP,
      )
      reassigningParticipants <- ProtoValidation
        .validateThen(
          reassigningParticipantUidsP,
          "reassigning_participant_uids",
          pvv,
          ProtoValidation.MaxCollectionSize,
        )(
          ParticipantId.fromProtoPrimitiveUid
        )

      uuid <- ProtoValidation.validateThen(uuidP, "uuid", pvv)(
        ProtoConverter.UuidConverter.fromProtoPrimitive
      )
    } yield UnassignmentCommonData(
      salt,
      sourceSynchronizerId,
      MediatorGroupRecipient(sourceMediatorGroup),
      stakeholders = stakeholders,
      reassigningParticipants = reassigningParticipants.toSet,
      uuid,
      submitterMetadata,
    )(hashOps, rpv, Some(bytes))
}

/** Aggregates the data of an unassignment request that is only sent to the involved participants
  */
/** @param salt
  *   The salt used to blind the Merkle hash.
  * @param contracts
  *   The contracts being reassigned
  * @param targetSynchronizerId
  *   The synchronizer to which the contract is reassigned. Its protocol version is not validated,
  *   as participants that are not connected to it may not support it.
  * @param submitterTargetTimestamp
  *   The timestamp of the topology on the target synchronizer that the submitter picked.
  */
final case class UnassignmentView private (
    override val salt: Salt,
    contracts: ContractsReassignmentBatch,
    targetSynchronizerId: Target[OpaquePhysicalSynchronizerId],
    submitterTargetTimestamp: Target[CantonTimestamp],
)(
    hashOps: HashOps,
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      UnassignmentView.type
    ],
    override val deserializedFrom: Option[ByteString],
) extends MerkleTreeLeaf[UnassignmentView](hashOps)
    with HasProtocolVersionedWrapper[UnassignmentView]
    with ReassignmentView {

  @transient override protected lazy val companionObj: UnassignmentView.type = UnassignmentView

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  def hashPurpose: HashPurpose = HashPurpose.UnassignmentView

  protected def toProtoV30: v30.UnassignmentView =
    v30.UnassignmentView(
      salt = Some(salt.toProtoV30),
      targetPhysicalSynchronizerId = targetSynchronizerId.unwrap.toProtoPrimitive,
      targetTimestamp = submitterTargetTimestamp.unwrap.toProtoPrimitive,
      contracts = contracts.contracts.map(_.toProtoV30),
    )

  protected def toProtoV31: v31.UnassignmentView =
    v31.UnassignmentView(
      salt = Some(salt.toProtoV30),
      targetPhysicalSynchronizerId = targetSynchronizerId.unwrap.toProtoPrimitive,
      targetTimestamp = submitterTargetTimestamp.unwrap.toProtoPrimitive,
      contracts = contracts.contracts.map(_.toProtoV31),
    )

  override def prettyCompanion: PrettyPrintingCompanion[UnassignmentView] = UnassignmentView
}

object UnassignmentView
    extends VersioningCompanionContextMemoization[UnassignmentView, HashOps]
    with PrettyPrintingCompanion[UnassignmentView] {
  override val name: String = "UnassignmentView"

  override protected val pretty: Pretty[UnassignmentView] = prettyOfClass(
    param("template ids", _.contracts.contracts.map(_.templateId).toSet),
    param("target synchronizer id", _.targetSynchronizerId),
    param("submitter target timestamp", _.submitterTargetTimestamp),
    param(
      "contracts",
      _.contracts.contractIds,
    ), // do not log contract details because it contains confidential data
    param("salt", _.salt),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(v30.UnassignmentView)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV30),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.v37)(v31.UnassignmentView)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV31),
      _.toProtoV31,
    ),
  )

  def create(hashOps: HashOps)(
      salt: Salt,
      contracts: ContractsReassignmentBatch,
      targetSynchronizer: Target[OpaquePhysicalSynchronizerId],
      submitterTargetTimestamp: Target[CantonTimestamp],
      sourceProtocolVersion: Source[ProtocolVersion],
  ): UnassignmentView =
    UnassignmentView(
      salt,
      contracts,
      targetSynchronizer,
      submitterTargetTimestamp,
    )(hashOps, protocolVersionRepresentativeFor(sourceProtocolVersion.unwrap), None)

  private[this] def fromProto[P](
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      protoVersion: ProtoVersion,
      saltP: Option[com.digitalasset.canton.crypto.v30.Salt],
      targetSynchronizerIdP: ProtoUnvalidatedString,
      targetTimestampP: Long,
      contractsP: ProtoUnvalidatedSeq[P],
      parseContract: P => ParsingResult[ContractReassignment],
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentView] =
    for {
      salt <- ProtoConverter.parseRequired(Salt.fromProtoV30, "salt", saltP)
      targetSynchronizerId <- ProtoValidation.validateThen(
        targetSynchronizerIdP,
        "target_physical_synchronizer_id",
        pvv,
      )(OpaquePhysicalSynchronizerId.fromProtoPrimitive)
      targetTimestamp <- CantonTimestamp.fromProtoPrimitive(targetTimestampP)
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
    } yield UnassignmentView(
      salt,
      contracts,
      Target(targetSynchronizerId),
      Target(targetTimestamp),
    )(
      hashOps,
      rpv,
      Some(bytes),
    )

  private[this] def fromProtoV30(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      unassignmentViewP: v30.UnassignmentView,
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentView] =
    fromProto(
      pvv,
      hashOps,
      ProtoVersion(30),
      unassignmentViewP.salt,
      unassignmentViewP.targetPhysicalSynchronizerId,
      unassignmentViewP.targetTimestamp,
      unassignmentViewP.contracts,
      ContractReassignment.fromProtoV30,
    )(bytes)

  private[this] def fromProtoV31(
      pvv: ProtocolVersionValidation,
      hashOps: HashOps,
      unassignmentViewP: v31.UnassignmentView,
  )(
      bytes: ByteString
  ): ParsingResult[UnassignmentView] =
    fromProto(
      pvv,
      hashOps,
      ProtoVersion(31),
      unassignmentViewP.salt,
      unassignmentViewP.targetPhysicalSynchronizerId,
      unassignmentViewP.targetTimestamp,
      unassignmentViewP.contracts,
      ContractReassignment.fromProtoV31(pvv),
    )(bytes)
}

/** A fully unblinded [[UnassignmentViewTree]]
  *
  * @throws java.lang.IllegalArgumentException
  *   if the [[tree]] is not fully unblinded
  */
final case class FullUnassignmentTree(tree: UnassignmentViewTree)
    extends FullReassignmentViewTree
    with HasToByteString {
  require(tree.isFullyUnblinded, "An unassignment request must be fully unblinded")

  protected[this] val commonData: UnassignmentCommonData = tree.commonData.tryUnwrap
  protected[this] val view: UnassignmentView = tree.view.tryUnwrap

  override def reassignmentRef: ContractIdRef = ContractIdRef(contracts.contractIds.toSet)

  // Synchronizers
  override def psid: OpaquePhysicalSynchronizerId = commonData.sourceSynchronizerId.unwrap.opaque
  def sourceSynchronizer: Source[PhysicalSynchronizerId] = commonData.sourceSynchronizerId
  def targetSynchronizer: Target[OpaquePhysicalSynchronizerId] = view.targetSynchronizerId
  def submitterTargetTimestamp: Target[CantonTimestamp] = view.submitterTargetTimestamp

  def mediatorMessage(
      submittingParticipantSignature: Signature,
      protocolVersion: Source[ProtocolVersion],
  ): UnassignmentMediatorMessage =
    tree.mediatorMessage(submittingParticipantSignature, protocolVersion.value)

  override def mediator: MediatorGroupRecipient = commonData.sourceMediatorGroup

  override def toBeSigned: Option[RootHash] = Some(tree.rootHash)

  override def viewHash: ViewHash = tree.viewHash

  override def rootHash: RootHash = tree.rootHash

  override def prettyCompanion: PrettyPrintingCompanion[FullUnassignmentTree] =
    FullUnassignmentTree

  override def toByteString: ByteString = tree.toByteString
}

object FullUnassignmentTree extends PrettyPrintingCompanion[FullUnassignmentTree] {

  override protected val pretty: Pretty[FullUnassignmentTree] = prettyOfClass(
    unnamedParam(_.tree)
  )

  def fromByteString(
      crypto: CryptoPureApi,
      expectedProtocolVersion: Source[ProtocolVersionValidation],
  )(bytes: ByteString): ParsingResult[FullUnassignmentTree] =
    for {
      tree <- UnassignmentViewTree.fromByteString(
        expectedProtocolVersion.value,
        (crypto, expectedProtocolVersion),
        bytes,
      )
      _ <- Either.cond(
        tree.isFullyUnblinded,
        (),
        OtherError(s"Unassignment request ${tree.rootHash} is not fully unblinded"),
      )
    } yield FullUnassignmentTree(tree)
}
