// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.SupportedVersions
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.EpochStore.Epoch
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.EpochInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  OrderedBlock,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.Membership
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  MessageFrom,
  SignedMessage,
  SignedMessageContentParser,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusStatus.ConsensusStatusDeserializationContext
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.ConsensusModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{Env, Module}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.DeserializingOnlyCompanion
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.{
  v30 as v30,
  v31 as v31,
}
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.*
import com.google.protobuf.ByteString

object Consensus {

  sealed trait Message[+E] extends Product

  sealed trait Init extends Message[Nothing]
  object Init {
    case object KickOff extends Init

    final case class LatestEpochsLoaded(
        latestCompletedEpoch: EpochStore.Epoch,
        latestEpoch: EpochStore.Epoch,
    ) extends Init

    final case class EpochInitDataLoaded(
        latestCompletedEpoch: Epoch,
        latestEpoch: Epoch,
        epochInProgress: EpochStore.EpochInProgress,
        completedBlocks: Seq[EpochStore.Block],
    ) extends Init
  }

  case object Start extends Message[Nothing]

  sealed trait ProtocolMessage extends Message[Nothing]

  sealed trait LocalAvailability extends ProtocolMessage
  object LocalAvailability {
    case object NoProposalAvailableYet extends LocalAvailability
    final case class ProposalCreated(
        forBlock: BlockNumber,
        orderingBlock: OrderingBlock,
    ) extends LocalAvailability
  }

  /** The networked consensus protocol for ISS running on top of PBFT
    */
  sealed trait ConsensusMessage extends ProtocolMessage
  object ConsensusMessage {
    final case class PbftUnverifiedNetworkMessage(
        underlyingNetworkMessage: SignedMessage[
          ConsensusSegment.ConsensusMessage.PbftNetworkMessage
        ]
    ) extends ConsensusMessage

    final case class PbftVerifiedNetworkMessage(
        underlyingNetworkMessage: SignedMessage[
          ConsensusSegment.ConsensusMessage.PbftNetworkMessage
        ]
    ) extends ConsensusMessage

    final case class BlockOrdered(
        block: OrderedBlock,
        commitCertificate: CommitCertificate,
        hasCompletedLedSegment: Boolean,
    ) extends ConsensusMessage

    final case class EarlyFetchPrePrepare(prePrepare: ConsensusSegment.ConsensusMessage.PrePrepare)
        extends ConsensusMessage

    final case class CompleteEpochStored(epoch: Epoch, commitCertificates: Seq[CommitCertificate])
        extends ConsensusMessage

    final case class SegmentCompletedEpoch(
        segmentFirstBlockNumber: BlockNumber,
        epochNumber: EpochNumber,
    ) extends ConsensusMessage

    final case class AsyncException(e: Throwable) extends ConsensusMessage
  }

  sealed trait RetransmissionsMessage extends ProtocolMessage
  object RetransmissionsMessage {
    case object PeriodicStatusBroadcast extends RetransmissionsMessage
    final case class SegmentStatus(
        epochNumber: EpochNumber,
        segmentIndex: Int,
        status: ConsensusStatus.SegmentStatus,
    ) extends RetransmissionsMessage

    final case class UnverifiedNetworkMessage(message: RetransmissionsNetworkMessage)
        extends RetransmissionsMessage
    final case class VerifiedNetworkMessage(message: RetransmissionsNetworkMessage)
        extends RetransmissionsMessage

    sealed trait RetransmissionsNetworkMessage extends MessageFrom {
      def toProtoV30: v30.RetransmissionMessage
    }

    final case class RetransmissionRequest(
        signedEpochStatus: SignedMessage[ConsensusStatus.EpochStatus]
    ) extends RetransmissionsNetworkMessage {
      def toProtoV30: v30.RetransmissionMessage =
        v30.RetransmissionMessage(
          v30.RetransmissionMessage.Message.RetransmissionRequest(
            signedEpochStatus.toProtoV30
          )
        )
      override def from: BftNodeId = signedEpochStatus.from
    }

    object RetransmissionRequest {
      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          limits: BftOrdererLimitsView,
          sentBy: BftNodeId,
          request: v30.SignedMessage,
      ): ParsingResult[RetransmissionRequest] = {
        val context = ConsensusStatusDeserializationContext(sentBy, limits)
        SignedMessage
          .fromProtoV30(
            pvv,
            // The epoch status encodes its own origin, so the claimed origin in the wrapper is ignored.
            SignedMessageContentParser.fromCompanion(ConsensusStatus.EpochStatus)(_ => context),
          )(request)
          .map(Consensus.RetransmissionsMessage.RetransmissionRequest.apply)
      }
    }

    final case class RetransmissionResponse(
        from: BftNodeId,
        commitCertificates: Seq[CommitCertificate],
    ) extends RetransmissionsNetworkMessage {
      def toProtoV30: v30.RetransmissionMessage =
        v30.RetransmissionMessage(
          v30.RetransmissionMessage.Message.RetransmissionResponse(
            v30.RetransmissionResponse(commitCertificates.map(_.toProtoV30))
          )
        )
    }

    object RetransmissionResponse {
      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          limits: BftOrdererLimitsView,
          sentBy: BftNodeId,
          protoRetransmissionResponse: v30.RetransmissionResponse,
      ): ParsingResult[RetransmissionResponse] =
        for {
          commitCertificates <- ProtoValidation.validateLengthThen(
            protoRetransmissionResponse.commitCertificates,
            "commit_certificates",
            pvv,
            ValidationParam(ProtocolVersion.v38 -> limits.maxCommitCertificates),
          )((commitCertificate, _) =>
            CommitCertificate.fromProtoV30(pvv, limits, commitCertificate)
          )
        } yield RetransmissionResponse(from = sentBy, commitCertificates)
    }
  }

  sealed trait StateTransferMessage extends ProtocolMessage

  object StateTransferMessage {
    sealed trait StateTransferNetworkMessage
        extends HasRepresentativeProtocolVersion
        with ProtocolVersionedMemoizedEvidence
        with MessageFrom

    /** Deserialization-only versioning companion for [[StateTransferMessage]] trait: it dispatches
      * to the concrete message companions based on the message case.
      */
    object StateTransferNetworkMessage
        extends VersioningCompanionContextMemoization[
          StateTransferNetworkMessage,
          ConsensusDeserializationContext,
        ]
        with DeserializingOnlyCompanion {

      override def name: String = "StateTransferNetworkMessage"

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData31 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v31.StateTransferMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoStateTransferMessageV31),
            serializationNotSupported(SupportedVersions.ProtoData31),
          )
      )

      private def fromProtoStateTransferMessageV31(
          pvv: ProtocolVersionValidation,
          context: ConsensusDeserializationContext,
          message: v31.StateTransferMessage,
      )(originalByteString: OriginalByteString): ParsingResult[StateTransferNetworkMessage] =
        message.message match {
          case v31.StateTransferMessage.Message.BlockRequest(value) =>
            BlockTransferRequest.fromProtoV30(context.from, value, SupportedVersions.ProtoData31)(
              originalByteString
            )
          case v31.StateTransferMessage.Message.BlockResponse(value) =>
            BlockTransferResponse31.fromProtoV30(pvv, context, value)(originalByteString)
          case v31.StateTransferMessage.Message.Empty =>
            Left(ProtoDeserializationError.FieldNotSet("block request/response"))
        }
    }

    final case class BlockTransferRequest private (
        epoch: EpochNumber,
        from: BftNodeId,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[
          BlockTransferRequest.type
        ],
        override val deserializedFrom: Option[ByteString],
    ) extends StateTransferNetworkMessage
        with HasProtocolVersionedWrapper[BlockTransferRequest] {

      def toProtoV31: v31.StateTransferMessage =
        v31.StateTransferMessage(
          v31.StateTransferMessage.Message.BlockRequest(
            v30.BlockTransferRequest(epoch)
          )
        )

      override protected val companionObj: BlockTransferRequest.type = BlockTransferRequest

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object BlockTransferRequest
        extends VersioningCompanionContextMemoization[
          BlockTransferRequest,
          BftNodeId,
        ] {

      override def name: String = "BlockTransferRequest"

      def create(
          epoch: EpochNumber,
          from: BftNodeId,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): BlockTransferRequest =
        BlockTransferRequest(epoch, from)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )

      def fromProtoV30(
          from: BftNodeId,
          request: v30.BlockTransferRequest,
          protoVersion: ProtoVersion,
      )(
          originalByteString: ByteString
      ): ParsingResult[BlockTransferRequest] =
        for {
          rpv <- protocolVersionRepresentativeFor(protoVersion)
        } yield BlockTransferRequest(EpochNumber(request.epoch), from)(
          rpv,
          Some(originalByteString),
        )

      private def fromProtoStateTransferMessage31(from: BftNodeId, value: v31.StateTransferMessage)(
          originalByteString: ByteString
      ): ParsingResult[BlockTransferRequest] =
        for {
          protoBlockTransferRequest <- value.message.blockRequest.toRight(
            ProtoDeserializationError.OtherError(s"Not a $name message")
          )
          result <- fromProtoV30(from, protoBlockTransferRequest, SupportedVersions.ProtoData31)(
            originalByteString
          )
        } yield result

      override val versioningTable: VersioningTable =
        VersioningTable(
          SupportedVersions.ProtoData31 ->
            VersionedProtoCodec(ProtocolVersion.minimum)(v31.StateTransferMessage)(
              supportedProtoVersionMemoized(_)(fromProtoStateTransferMessage31),
              _.toProtoV31,
            )
        )
    }

    /** Common supertype for the different protobuf versions of a block transfer response.
      *
      * [[BlockTransferResponse31]] reuses the retransmission response message and can carry
      * multiple commit certificates per message.
      */
    sealed trait BlockTransferResponse extends StateTransferNetworkMessage {
      def commitCertificates: Seq[CommitCertificate]
    }

    /** Deserialization context for BFT orderer consensus structures */
    final case class ConsensusDeserializationContext(
        from: BftNodeId,
        limits: BftOrdererLimitsView,
    )

    final case class BlockTransferResponse31 private (
        commitCertificates: Seq[CommitCertificate],
        from: BftNodeId,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[
          BlockTransferResponse31.type
        ],
        override val deserializedFrom: Option[ByteString],
    ) extends BlockTransferResponse
        with HasProtocolVersionedWrapper[BlockTransferResponse31] {

      def toProtoV31: v31.StateTransferMessage =
        v31.StateTransferMessage(
          v31.StateTransferMessage.Message.BlockResponse(
            v30.RetransmissionResponse(commitCertificates.map(_.toProtoV30))
          )
        )
      override protected val companionObj: BlockTransferResponse31.type = BlockTransferResponse31

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object BlockTransferResponse31
        extends VersioningCompanionContextMemoization[
          BlockTransferResponse31,
          ConsensusDeserializationContext,
        ] {

      override def name: String = "BlockTransferResponse"

      def create(
          commitCertificates: Seq[CommitCertificate],
          from: BftNodeId,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): BlockTransferResponse31 =
        BlockTransferResponse31(
          commitCertificates,
          from,
        )(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )

      private def fromProtoStateTransferMessageV31(
          pvv: ProtocolVersionValidation,
          context: ConsensusDeserializationContext,
          value: v31.StateTransferMessage,
      )(
          originalByteString: ByteString
      ): ParsingResult[BlockTransferResponse31] = for {
        protoBlockTransferResponse <- value.message.blockResponse.toRight(
          ProtoDeserializationError.OtherError(s"Not a $name message")
        )
        blockTransferResponse <- fromProtoV30(pvv, context, protoBlockTransferResponse)(
          originalByteString
        )
      } yield blockTransferResponse

      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          context: ConsensusDeserializationContext,
          protoResponse: v30.RetransmissionResponse,
      )(
          originalByteString: ByteString
      ): ParsingResult[BlockTransferResponse31] = {
        val ConsensusDeserializationContext(from, limits) = context

        for {
          commitCerts <- ProtoValidation.validateLengthThen(
            protoResponse.commitCertificates,
            "commit_certificates",
            pvv,
            ValidationParam(ProtocolVersion.v38 -> limits.maxCommitCertificates),
          )((commitCertificate, _) =>
            CommitCertificate.fromProtoV30(pvv, limits, commitCertificate)
          )
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData31)
        } yield BlockTransferResponse31(commitCerts, from)(rpv, Some(originalByteString))
      }

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData31 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v31.StateTransferMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoStateTransferMessageV31),
            _.toProtoV31,
          )
      )
    }

    final case class UnverifiedStateTransferMessage(
        signedMessage: SignedMessage[StateTransferMessage.StateTransferNetworkMessage]
    ) extends StateTransferMessage

    final case class VerifiedStateTransferMessage(message: StateTransferNetworkMessage)
        extends StateTransferMessage

    sealed trait StateTransferTimeout extends StateTransferMessage {
      def timeoutIsForEpoch: EpochNumber
    }

    final case class RetryBlockTransferRequest(
        request: SignedMessage[BlockTransferRequest],
        nodeThatTimedOut: Option[BftNodeId],
    ) extends StateTransferTimeout {
      override def timeoutIsForEpoch: EpochNumber = request.message.epoch
    }

    final case class InitiateSendBlockTransferRequest[E <: Env[E]](
        newEpochNumber: EpochNumber,
        nodesThatTimedOut: Seq[BftNodeId],
        reason: String,
    ) extends StateTransferTimeout {
      override def timeoutIsForEpoch: EpochNumber = newEpochNumber
    }

    final case class BlockVerified[E <: Env[E]](
        commitCertificate: CommitCertificate,
        currentEpochInfo: EpochInfo,
        from: BftNodeId,
        isForFutureEpoch: Boolean,
    ) extends StateTransferMessage

    final case class BlockStored[E <: Env[E]](
        commitCertificate: CommitCertificate,
        currentEpochInfo: EpochInfo,
        from: BftNodeId,
    ) extends StateTransferMessage
  }

  final case class StateTransferCompleted[E <: Env[E]](
      newEpochTopologyMessage: Consensus.NewEpochMembership[E]
  ) extends Message[E]

  final case class NewEpochMembership[E <: Env[E]](
      epochNumber: EpochNumber,
      membership: Membership,
      cryptoProvider: CryptoProvider[E],
  ) extends Message[E]

  final case class NewEpochStored[E <: Env[E]](
      newEpochInfo: EpochInfo,
      membership: Membership,
      cryptoProvider: CryptoProvider[E],
  ) extends Message[E]

  case object SegmentCancelledEpoch extends Message[Nothing]

  sealed trait Internal extends Message[Nothing]
  object Internal {
    case object WarnWaitingForNewEpochMembership extends Internal
  }
}

trait Consensus[E <: Env[E]] extends Module[E, Consensus.Message[E]] {
  val dependencies: ConsensusModuleDependencies[E]
}
