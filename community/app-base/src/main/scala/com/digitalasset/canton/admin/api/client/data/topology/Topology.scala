// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data.topology

import cats.syntax.either.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError.RefinedDurationConversionError
import com.digitalasset.canton.admin.api.client.AdminApiResponseValidation
import com.digitalasset.canton.admin.api.client.data.SequencingParameters
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Fingerprint, Hash}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.{DynamicSynchronizerParameters, SynchronizerLimits}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreId
import com.digitalasset.canton.topology.admin.v30
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.TopologyTransaction.TxHash
import com.digitalasset.canton.topology.{ParticipantId, PartyId}
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{ProtoDeserializationError, protocol}
import com.digitalasset.nonempty.NonEmpty

import java.time.Instant
import scala.annotation.nowarn

sealed trait TopologyResult[M <: TopologyMapping] {
  def context: BaseResult
  def item: M

  /** Convert to a topology transaction TODO(i25529): ideally this would be returned by the gRPC
    * server and not be done in the console macro
    */
  def toTopologyTransaction: TopologyTransaction[TopologyChangeOp, M] =
    TopologyTransaction
      .create[TopologyChangeOp, M](
        context.operation,
        context.serial,
        item,
        ProtocolVersion.latest,
      ) // This is only used in a doc snippet. The alternative is to return the `Either` but break backwards compatibility.
      .valueOr(err => throw new IllegalStateException(s"Transaction cannot be serialized: $err"))
}

final case class BaseResult(
    storeId: TopologyStoreId,
    validFrom: Instant,
    validUntil: Option[Instant],
    sequenced: Instant,
    operation: TopologyChangeOp,
    transactionHash: TxHash,
    serial: PositiveInt,
    signedBy: NonEmpty[Seq[Fingerprint]],
)

object BaseResult {
  def fromProtoV30(value: v30.BaseResult): ParsingResult[BaseResult] = {
    val v30.BaseResult(
      storeId,
      sequenced,
      validFrom,
      validUntil,
      operation,
      transactionHash,
      serial,
      signedByFingerprints,
    ) = value
    for {
      protoValidFrom <- ProtoConverter.required("valid_from", validFrom)
      validFrom <- ProtoValidation.validateTimestamp(
        protoValidFrom,
        "valid_from",
        AdminApiResponseValidation.Trusted,
      )
      validUntil <- validUntil.traverse(
        ProtoValidation.validateTimestamp(_, "valid_until", AdminApiResponseValidation.Trusted)
      )
      protoSequenced <- ProtoConverter.required("sequenced", sequenced)
      sequenced <- ProtoValidation.validateTimestamp(
        protoSequenced,
        "sequenced",
        AdminApiResponseValidation.Trusted,
      )
      operation <- ProtoConverter.parseEnum(
        TopologyChangeOp.fromProtoV30,
        "operation",
        operation,
      )
      serial <- PositiveInt
        .create(serial)
        .leftMap(e => RefinedDurationConversionError("serial", e.message))
      signedByFingerprints <- ProtoValidation.validateThen(
        signedByFingerprints,
        "signed_by_fingerprints",
        AdminApiResponseValidation.Trusted,
        AdminApiResponseValidation.NoLengthLimit,
      )(Fingerprint.fromProtoPrimitive)
      signedBy <- NonEmpty
        .from(signedByFingerprints)
        .toRight(
          ProtoDeserializationError.FieldNotSet("Sequence signed_by_fingerprints not set or empty")
        )
      store <- ProtoConverter.parseRequired(
        TopologyStoreId.fromProtoV30(_, "store"),
        "store",
        storeId,
      )
      txHash <- Hash
        .fromByteString(transactionHash)
        .leftMap(ProtoDeserializationError.CryptoDeserializationError(_))
    } yield BaseResult(
      store,
      validFrom,
      validUntil,
      sequenced,
      operation,
      TxHash(txHash),
      serial,
      signedBy,
    )
  }
}

final case class ListNamespaceDelegationResult(
    context: BaseResult,
    item: NamespaceDelegation,
) extends TopologyResult[NamespaceDelegation]

object ListNamespaceDelegationResult {
  def fromProtoV30(
      value: v30.ListNamespaceDelegationResponse.Result
  ): ParsingResult[ListNamespaceDelegationResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      item <- value.item match {
        case v30.ListNamespaceDelegationResponse.Result.Item.V30(i) =>
          NamespaceDelegation.fromProtoV30(AdminApiResponseValidation.Trusted, i)
        case v30.ListNamespaceDelegationResponse.Result.Item.Empty =>
          ProtoConverter.required("item", None)
      }
    } yield ListNamespaceDelegationResult(context, item)
}

final case class ListDecentralizedNamespaceDefinitionResult(
    context: BaseResult,
    item: DecentralizedNamespaceDefinition,
) extends TopologyResult[DecentralizedNamespaceDefinition]

object ListDecentralizedNamespaceDefinitionResult {
  def fromProtoV30(
      value: v30.ListDecentralizedNamespaceDefinitionResponse.Result
  ): ParsingResult[ListDecentralizedNamespaceDefinitionResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- DecentralizedNamespaceDefinition.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        SynchronizerLimits.default.topologyLimitsView,
        itemProto,
      )
    } yield ListDecentralizedNamespaceDefinitionResult(context, item)
}

final case class ListOwnerToKeyMappingResult(
    context: BaseResult,
    item: OwnerToKeyMapping,
) extends TopologyResult[OwnerToKeyMapping]

object ListOwnerToKeyMappingResult {
  def fromProtoV30(
      value: v30.ListOwnerToKeyMappingResponse.Result
  ): ParsingResult[ListOwnerToKeyMappingResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      item <- value.item match {
        case v30.ListOwnerToKeyMappingResponse.Result.Item.V30(i) =>
          OwnerToKeyMapping.fromProtoV30(
            AdminApiResponseValidation.Trusted,
            SynchronizerLimits.default.topologyLimitsView,
            i,
          )
        case v30.ListOwnerToKeyMappingResponse.Result.Item.Empty =>
          ProtoConverter.required("item", None)
      }
    } yield ListOwnerToKeyMappingResult(context, item)
}

final case class ListPartyToKeyMappingResult(
    context: BaseResult,
    item: PartyToKeyMapping,
) extends TopologyResult[PartyToKeyMapping]

object ListPartyToKeyMappingResult {
  @nowarn("msg=PartyToKeyMapping in package v30 is deprecated")
  def fromProtoV30(
      value: v30.ListPartyToKeyMappingResponse.Result
  ): ParsingResult[ListPartyToKeyMappingResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      item <- value.item match {
        case v30.ListPartyToKeyMappingResponse.Result.Item.V30(i) =>
          PartyToKeyMapping.fromProtoV30(
            AdminApiResponseValidation.Trusted,
            SynchronizerLimits.default.topologyLimitsView,
            i,
          )
        case v30.ListPartyToKeyMappingResponse.Result.Item.Empty =>
          ProtoConverter.required("item", None)
      }
    } yield ListPartyToKeyMappingResult(context, item)
}

final case class ListSynchronizerTrustCertificateResult(
    context: BaseResult,
    item: SynchronizerTrustCertificate,
) extends TopologyResult[SynchronizerTrustCertificate]

object ListSynchronizerTrustCertificateResult {
  def fromProtoV30(
      value: v30.ListSynchronizerTrustCertificateResponse.Result
  ): ParsingResult[ListSynchronizerTrustCertificateResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- SynchronizerTrustCertificate.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        itemProto,
      )
    } yield ListSynchronizerTrustCertificateResult(context, item)
}

final case class ListParticipantSynchronizerPermissionResult(
    context: BaseResult,
    item: ParticipantSynchronizerPermission,
) extends TopologyResult[ParticipantSynchronizerPermission]

object ListParticipantSynchronizerPermissionResult {
  def fromProtoV30(
      value: v30.ListParticipantSynchronizerPermissionResponse.Result
  ): ParsingResult[ListParticipantSynchronizerPermissionResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- ParticipantSynchronizerPermission.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        itemProto,
      )
    } yield ListParticipantSynchronizerPermissionResult(context, item)
}

final case class ListPartyHostingLimitsResult(
    context: BaseResult,
    item: PartyHostingLimits,
) extends TopologyResult[PartyHostingLimits]

object ListPartyHostingLimitsResult {
  def fromProtoV30(
      value: v30.ListPartyHostingLimitsResponse.Result
  ): ParsingResult[ListPartyHostingLimitsResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- PartyHostingLimits.fromProtoV30(AdminApiResponseValidation.Trusted, itemProto)
    } yield ListPartyHostingLimitsResult(context, item)
}

final case class ListVettedPackagesResult(
    context: BaseResult,
    item: VettedPackages,
) extends TopologyResult[VettedPackages]

object ListVettedPackagesResult {
  def fromProtoV30(
      value: v30.ListVettedPackagesResponse.Result
  ): ParsingResult[ListVettedPackagesResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- VettedPackages.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        SynchronizerLimits.default.topologyLimitsView,
        itemProto,
      )
    } yield ListVettedPackagesResult(context, item)
}

final case class ListPartyToParticipantResult(
    context: BaseResult,
    item: PartyToParticipant,
) extends TopologyResult[PartyToParticipant]

object ListPartyToParticipantResult {
  def fromProtoV30(
      value: v30.ListPartyToParticipantResponse.Result
  ): ParsingResult[ListPartyToParticipantResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      item <- value.item match {
        case v30.ListPartyToParticipantResponse.Result.Item.V30(mappingP) =>
          PartyToParticipant.fromProtoV30(
            AdminApiResponseValidation.Trusted,
            SynchronizerLimits.default.topologyLimitsView,
            mappingP,
          )
        case v30.ListPartyToParticipantResponse.Result.Item.V31(mappingP) =>
          PartyToParticipant.fromProtoV31(
            AdminApiResponseValidation.Trusted,
            SynchronizerLimits.default.topologyLimitsView,
            mappingP,
          )
        case v30.ListPartyToParticipantResponse.Result.Item.Empty =>
          ProtoConverter.required("item", None)
      }
    } yield ListPartyToParticipantResult(context, item)
}

/** Console API class to conveniently represent a party to participant proposals
  *
  * @param txHash
  *   the hash of the proposal, required to approve it
  * @param party
  *   the party to be hosted
  * @param permission
  *   the permission for the currently selected participant
  * @param otherParticipants
  *   the other participants involved in the hosting relationship
  * @param threshold
  *   the signing threshold in case this is a multi-sig party
  */
final case class ListMultiHostingProposal(
    txHash: TxHash,
    party: PartyId,
    permission: ParticipantPermission,
    otherParticipants: Seq[HostingParticipant],
    threshold: PositiveInt,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[ListMultiHostingProposal] =
    ListMultiHostingProposal
}

object ListMultiHostingProposal extends PrettyPrintingCompanion[ListMultiHostingProposal] {
  override protected val pretty: Pretty[ListMultiHostingProposal] =
    prettyOfClass(
      param("txHash", _.txHash.hash),
      param("party", _.party),
      param("permission", _.permission.showType),
      param("others", _.otherParticipants.map(x => (x.participantId, x.permission.showType)).toMap),
      param("threshold", _.threshold),
    )

  def mapFilter(participantId: ParticipantId)(
      result: ListPartyToParticipantResult
  ): Option[ListMultiHostingProposal] =
    result.item.participants.find(_.participantId == participantId).map { res =>
      ListMultiHostingProposal(
        txHash = result.context.transactionHash,
        party = result.item.partyId,
        permission = res.permission,
        otherParticipants = result.item.participants.filter(_.participantId != participantId),
        threshold = result.item.threshold,
      )
    }

}

final case class ListSynchronizerParametersStateResult(
    context: BaseResult,
    item: DynamicSynchronizerParameters,
)

object ListSynchronizerParametersStateResult {
  def fromProtoV30(
      value: v30.ListSynchronizerParametersStateResponse.Result
  ): ParsingResult[ListSynchronizerParametersStateResult] =
    for {
      context <- ProtoConverter.parseRequired(BaseResult.fromProtoV30, "context", value.context)
      item <- ProtoConverter.parseRequired(
        DynamicSynchronizerParameters.fromProtoV30(AdminApiResponseValidation.Trusted, _),
        "item",
        value.item,
      )
    } yield ListSynchronizerParametersStateResult(context, item)
}

final case class ListSequencingParametersStateResult(
    context: BaseResult,
    item: SequencingParameters,
)

object ListSequencingParametersStateResult {
  def fromProtoV30(
      value: v30.ListSequencingParametersStateResponse.Result
  ): ParsingResult[ListSequencingParametersStateResult] =
    for {
      context <- ProtoConverter.parseRequired(BaseResult.fromProtoV30, "context", value.context)
      item <- ProtoConverter.parseRequired(
        protocol.SequencingParameters.fromProtoV30,
        "item",
        value.item,
      )
    } yield ListSequencingParametersStateResult(context, SequencingParameters(item.payload))
}

final case class ListMediatorSynchronizerStateResult(
    context: BaseResult,
    item: MediatorSynchronizerState,
) extends TopologyResult[MediatorSynchronizerState]

object ListMediatorSynchronizerStateResult {
  def fromProtoV30(
      value: v30.ListMediatorSynchronizerStateResponse.Result
  ): ParsingResult[ListMediatorSynchronizerStateResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- MediatorSynchronizerState.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        SynchronizerLimits.default.topologyLimitsView,
        itemProto,
      )
    } yield ListMediatorSynchronizerStateResult(context, item)
}

final case class ListSequencerSynchronizerStateResult(
    context: BaseResult,
    item: SequencerSynchronizerState,
) extends TopologyResult[SequencerSynchronizerState]

object ListSequencerSynchronizerStateResult {
  def fromProtoV30(
      value: v30.ListSequencerSynchronizerStateResponse.Result
  ): ParsingResult[ListSequencerSynchronizerStateResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- SequencerSynchronizerState.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        SynchronizerLimits.default.topologyLimitsView,
        itemProto,
      )
    } yield ListSequencerSynchronizerStateResult(context, item)
}

final case class ListLsuAnnouncementResult(
    context: BaseResult,
    item: LsuAnnouncement,
) extends TopologyResult[LsuAnnouncement]

object ListLsuAnnouncementResult {
  def fromProtoV30(
      value: v30.ListLsuAnnouncementResponse.Result
  ): ParsingResult[ListLsuAnnouncementResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- LsuAnnouncement.fromProtoV30(AdminApiResponseValidation.Trusted, itemProto)
    } yield ListLsuAnnouncementResult(context, item)
}

final case class ListLsuSequencerConnectionSuccessorResult(
    context: BaseResult,
    item: LsuSequencerConnectionSuccessor,
) extends TopologyResult[LsuSequencerConnectionSuccessor]

object ListLsuSequencerConnectionSuccessorResult {
  def fromProtoV30(
      value: v30.ListLsuSequencerConnectionSuccessorResponse.Result
  ): ParsingResult[ListLsuSequencerConnectionSuccessorResult] =
    for {
      contextProto <- ProtoConverter.required("context", value.context)
      context <- BaseResult.fromProtoV30(contextProto)
      itemProto <- ProtoConverter.required("item", value.item)
      item <- LsuSequencerConnectionSuccessor.fromProtoV30(
        AdminApiResponseValidation.Trusted,
        SynchronizerLimits.default.topologyLimitsView,
        itemProto,
      )
    } yield ListLsuSequencerConnectionSuccessorResult(context, item)
}
