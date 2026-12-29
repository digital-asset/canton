// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules

import cats.Eq
import cats.syntax.eq.*
import cats.syntax.functor.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{ProtoConverter, ProtocolVersionedMemoizedEvidence}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.SupportedVersions
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  FutureId,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  ConsensusCertificate,
  OrderedBlock,
  PrepareCertificate,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  MessageFrom,
  SignedMessage,
  SignedMessageContentParser,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.DeserializingOnlyCompanion
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.validation.ProtoUnvalidatedString.fromString
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  HasRepresentativeProtocolVersion,
  OriginalByteString,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContextMemoization,
}
import com.google.protobuf.ByteString

import java.time.Instant

import ConsensusSegment.ConsensusMessage.PbftNetworkMessage.headerFromProtoV30

object ConsensusSegment {

  sealed trait Message extends Product with Serializable

  case object Start extends Message

  case object StartModuleClosingBehaviour extends Message

  /** Messages only sent to itself via pipe-to-self
    */
  sealed trait Internal extends Message
  object Internal {
    final case class PreparesStoredSendCommit(
        commit: SignedMessage[ConsensusMessage.Commit]
    ) extends Internal

    final case class OrderedBlockStored(
        commitCertificate: CommitCertificate
    ) extends Message {
      private val prePrepare = commitCertificate.prePrepare
      val orderedBlock: OrderedBlock =
        OrderedBlock(
          prePrepare.message.blockMetadata,
          prePrepare.message.block.proofs,
          prePrepare.message.canonicalCommitSet,
        )
    }

    final case class AsyncException(e: Throwable) extends Message

    final case object BlockInactivityTimeout extends Message
  }

  sealed trait RetransmissionsMessage extends Message
  object RetransmissionsMessage {
    final case class StatusRequest(segmentIndex: Int) extends RetransmissionsMessage
    final case class RetransmissionRequest(
        from: BftNodeId,
        fromStatus: ConsensusStatus.SegmentStatus.Incomplete,
    ) extends RetransmissionsMessage
  }

  sealed trait ConsensusMessage extends Message
  object ConsensusMessage {
    final case class LocalAvailability(message: Consensus.LocalAvailability)
        extends ConsensusMessage

    /** A PBFT internal processing event
      */
    sealed trait PbftEvent extends ConsensusMessage {
      def blockMetadata: BlockMetadata
      def viewNumber: ViewNumber
    }

    sealed trait PbftTimeout extends PbftEvent
    final case class PbftNormalTimeout(blockMetadata: BlockMetadata, viewNumber: ViewNumber)
        extends PbftTimeout
    final case class PbftNestedViewChangeTimeout(
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
    ) extends PbftTimeout

    sealed trait PbftMessagesStored extends PbftEvent {
      def blockMetadata: BlockMetadata
      def viewNumber: ViewNumber
    }
    final case class PrePrepareStored(blockMetadata: BlockMetadata, viewNumber: ViewNumber)
        extends PbftMessagesStored
    final case class PreparesStored(blockMetadata: BlockMetadata, viewNumber: ViewNumber)
        extends PbftMessagesStored
    final case class NewViewStored(blockMetadata: BlockMetadata, viewNumber: ViewNumber)
        extends PbftMessagesStored

    final case class RetransmittedCommitCertificate(
        from: BftNodeId,
        commitCertificate: CommitCertificate,
    ) extends PbftEvent {
      override def blockMetadata: BlockMetadata = commitCertificate.prePrepare.message.blockMetadata
      override def viewNumber: ViewNumber =
        commitCertificate.commits.headOption.map(_.message.viewNumber).getOrElse(ViewNumber.First)
    }

    /** Pbft consensus messages coming from the network The order of messages below correspond to
      * the protocol steps
      */
    sealed trait PbftNetworkMessage
        extends HasRepresentativeProtocolVersion
        with ProtocolVersionedMemoizedEvidence
        with MessageFrom
        with Product
        with Serializable {
      def blockMetadata: BlockMetadata
      def viewNumber: ViewNumber
      def toProtoV30: v30.ConsensusMessage

      /** The actual sender differs from the underlying message's original sender in cases a node
        * retransmitted another node's old messages. It is supposed to be used for properly
        * "charging" sender nodes in bounded queues and rate limiting. Can be empty when a message
        * is created locally or loaded from a store, as in these cases, it's not directly received
        * from another node. See usages for more context.
        */
      def actualSender: Option[BftNodeId]
    }

    /** A Signed Pbft consensus message that is an actual event that the consensus module will act
      * upon
      */
    final case class PbftSignedNetworkMessage(message: SignedMessage[PbftNetworkMessage])
        extends PbftEvent {
      override def blockMetadata: BlockMetadata = message.message.blockMetadata

      override def viewNumber: ViewNumber = message.message.viewNumber
    }

    final case class MessageFromPipeToSelf(
        event: Option[Message],
        futureId: FutureId,
    ) extends Message

    sealed trait PbftNormalCaseMessage extends PbftNetworkMessage {
      def hash: Hash
    }
    sealed trait PbftViewChangeMessage extends PbftNetworkMessage

    /** Deserialization-only versioning companion for [[PbftNetworkMessage]] trait: it dispatches to
      * the concrete message companions based on the message case.
      */
    object PbftNetworkMessage
        extends VersioningCompanionContextMemoization[
          PbftNetworkMessage,
          ConsensusSegmentDeserializationContext,
        ]
        with DeserializingOnlyCompanion {
      override def name: String = "PbftNetworkMessage"

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoConsensusMessageV30),
            serializationNotSupported(SupportedVersions.ProtoData30),
          )
      )

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          context: ConsensusSegmentDeserializationContext,
          message: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[PbftNetworkMessage] = {
        val claimedOriginatorAndActualSender = (context.claimedOriginator, context.actualSender)
        message.message match {
          case v30.ConsensusMessage.Message.PrePrepare(_) =>
            PrePrepare.fromProtoConsensusMessageV30(pvv, context, message)(originalByteString)
          case v30.ConsensusMessage.Message.Prepare(_) =>
            Prepare.fromProtoConsensusMessageV30(pvv, claimedOriginatorAndActualSender, message)(
              originalByteString
            )
          case v30.ConsensusMessage.Message.Commit(_) =>
            Commit.fromProtoConsensusMessageV30(pvv, claimedOriginatorAndActualSender, message)(
              originalByteString
            )
          case v30.ConsensusMessage.Message.ViewChange(_) =>
            ViewChange.fromProtoConsensusMessageV30(pvv, context, message)(originalByteString)
          case v30.ConsensusMessage.Message.NewView(_) =>
            NewView.fromProtoConsensusMessageV30(pvv, context, message)(originalByteString)
          case v30.ConsensusMessage.Message.Empty =>
            Left(ProtoDeserializationError.FieldNotSet("message"))
        }
      }

      final case class Header(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          from: BftNodeId,
      )
      def headerFromProtoV30(
          pvv: ProtocolVersionValidation,
          message: v30.ConsensusMessage,
      ): ParsingResult[Header] =
        for {
          protoBlockMetadata <- ProtoConverter
            .required("blockMetadata", message.blockMetadata)
          blockMetadata <- BlockMetadata.fromProtoV30(protoBlockMetadata)
          viewNumber = ViewNumber(message.viewNumber)
          from <- ProtoValidation.validateAfter(
            message.from,
            "ConsensusMessage.from",
            pvv,
            ProtocolVersion.v38,
          )
        } yield Header(blockMetadata, viewNumber, BftNodeId(from))
    }

    final case class PrePrepare private (
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        block: OrderingBlock,
        canonicalCommitSet: CanonicalCommitSet,
        from: BftNodeId,
        actualSender: Option[BftNodeId],
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[PrePrepare.type],
        override val deserializedFrom: Option[ByteString],
    ) extends PbftNormalCaseMessage
        with HasProtocolVersionedWrapper[PrePrepare] {

      lazy val stored: PrePrepareStored = PrePrepareStored(blockMetadata, viewNumber)

      /** The hash of the PrePrepare covers all fields of the message, including both the:
        *   - originating node's chosen content (e.g., OrderingBlock, CanonicalCommitSet)
        *   - common block metadata (e.g., BlockNumber, EpochNumber, ViewNumber)
        *
        * While only the originating node's chosen content is required, it is safe and convenient to
        * use a hash over the entire PrePrepare because we (a) ensure that the content of the
        * PrePrepare does not change across views (if the PrePrepare is bound), and (b) can leverage
        * the `getCryptographicEvidence` paradigm for efficiency and determinism.
        */
      lazy val hash: Hash = {
        val builder = Hash
          .build(HashPurpose.BftOrderingPbftBlock, HashAlgorithm.Sha256)
          .addByteString(getCryptographicEvidence)
        builder.finish()
      }

      override def toProtoV30: v30.ConsensusMessage =
        v30.ConsensusMessage(
          Some(blockMetadata.toProtoV30),
          viewNumber,
          from,
          v30.ConsensusMessage.Message.PrePrepare(
            v30.PrePrepare(
              Some(block.toProtoV30),
              Some(canonicalCommitSet.toProtoV30),
            )
          ),
        )

      override protected val companionObj: PrePrepare.type = PrePrepare

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    /** Deserialization context for BFT orderer consensus segment structures. The claimed originator
      * is the node that signed the message and the actual sender is the node that delivered it, if
      * known (it is `None` for nested messages).
      */
    final case class ConsensusSegmentDeserializationContext(
        claimedOriginator: BftNodeId,
        actualSender: Option[BftNodeId],
        limits: BftOrdererLimitsView,
    )

    object PrePrepare
        extends VersioningCompanionContextMemoization[
          PrePrepare,
          ConsensusSegmentDeserializationContext,
        ] {
      implicit val eqPrePrepare: Eq[PrePrepare] = Eq.fromUniversalEquals

      override def name: String = "PrePrepare"

      def create(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          block: OrderingBlock,
          canonicalCommitSet: CanonicalCommitSet,
          from: BftNodeId,
          actualSender: Option[BftNodeId] = None,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): PrePrepare =
        PrePrepare(blockMetadata, viewNumber, block, canonicalCommitSet, from, actualSender)(
          protocolVersionRepresentativeFor(
            synchronizerProtocolVersion
          ): RepresentativeProtocolVersion[
            PrePrepare.this.type
          ],
          None,
        )

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          context: ConsensusSegmentDeserializationContext,
          value: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[PrePrepare] = {
        val ConsensusSegmentDeserializationContext(claimedOriginator, actualSender, limits) =
          context
        for {
          header <- headerFromProtoV30(pvv, value)
          _ <- validateClaimedOriginatorIsMessageOriginator(claimedOriginator, header, actualSender)
          protoPrePrepare <- value.message.prePrepare.toRight(
            ProtoDeserializationError.OtherError("Not a PrePrepare message")
          )
          prePrepare <- ConsensusSegment.ConsensusMessage.PrePrepare.fromProtoV30(
            pvv,
            limits,
            header.blockMetadata,
            header.viewNumber,
            protoPrePrepare,
            header.from,
            actualSender,
          )(originalByteString)
        } yield prePrepare
      }

      private def fromProtoV30(
          pvv: ProtocolVersionValidation,
          limits: BftOrdererLimitsView,
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          prePrepare: v30.PrePrepare,
          from: BftNodeId,
          actualSender: Option[BftNodeId],
      )(
          originalByteString: OriginalByteString
      ): ParsingResult[PrePrepare] =
        for {
          protoCanonicalCommitSet <- ProtoConverter
            .required("bftTimeCanonicalCommitSet", prePrepare.bftTimeCanonicalCommitSet)
          canonicalCommitSet <- CanonicalCommitSet.fromProtoV30(
            pvv,
            limits,
            protoCanonicalCommitSet,
          )
          proofs <- prePrepare.block match {
            case Some(block) =>
              ProtoValidation.validateLengthThen(
                block.proofs,
                "proofs",
                pvv,
                ValidationParam(ProtocolVersion.v38 -> limits.maxProofs),
              )((proof, _) => ProofOfAvailability.fromProtoV30(pvv, limits, proof))
            case None =>
              Left(ProtoDeserializationError.OtherError("Pre-prepare with no ordering block"))
          }
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
        } yield ConsensusSegment.ConsensusMessage.PrePrepare(
          blockMetadata,
          viewNumber,
          OrderingBlock(proofs),
          canonicalCommitSet,
          from,
          actualSender,
        )(rpv, Some(originalByteString))

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoConsensusMessageV30),
            _.toProtoV30,
          )
      )
    }

    final case class Prepare private (
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        hash: Hash,
        from: BftNodeId,
        actualSender: Option[BftNodeId],
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[Prepare.type],
        override val deserializedFrom: Option[ByteString],
    ) extends PbftNormalCaseMessage
        with HasProtocolVersionedWrapper[Prepare] {
      override def toProtoV30: v30.ConsensusMessage =
        v30.ConsensusMessage(
          Some(blockMetadata.toProtoV30),
          viewNumber,
          from,
          v30.ConsensusMessage.Message.Prepare(
            v30.Prepare(
              hash.getCryptographicEvidence
            )
          ),
        )

      override protected val companionObj: Prepare.type = Prepare

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object Prepare
        extends VersioningCompanionContextMemoization[Prepare, (BftNodeId, Option[BftNodeId])] {
      override def name: String = "Prepare"
      implicit val ordering: Ordering[Prepare] = Ordering.by(prepare => prepare.from)

      /** Parser for signed prepares nested in other messages: the actual sender is set in the outer
        * message and is unused for nested messages, so it is set to `None`.
        */
      val nestedSignedMessageParser: SignedMessageContentParser[Prepare] =
        SignedMessageContentParser.fromCompanion(Prepare)(claimedOriginator =>
          (claimedOriginator, None)
        )

      def create(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          hash: Hash,
          from: BftNodeId,
          actualSender: Option[BftNodeId] = None,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): Prepare =
        Prepare(blockMetadata, viewNumber, hash, from, actualSender)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          claimedOriginatorAndActualSender: (BftNodeId, Option[BftNodeId]),
          value: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[Prepare] = {
        val (claimedOriginator, actualSender) = claimedOriginatorAndActualSender
        for {
          header <- headerFromProtoV30(pvv, value)
          _ <- validateClaimedOriginatorIsMessageOriginator(claimedOriginator, header, actualSender)
          protoPrepare <- value.message.prepare.toRight(
            ProtoDeserializationError.OtherError("Not a Prepare message")
          )
          prepare <- Prepare.fromProtoV30(
            header.blockMetadata,
            header.viewNumber,
            protoPrepare,
            header.from,
            actualSender,
          )(originalByteString)
        } yield prepare
      }

      private def fromProtoV30(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          prepare: v30.Prepare,
          from: BftNodeId,
          actualSender: Option[BftNodeId],
      )(
          originalByteString: OriginalByteString
      ): ParsingResult[Prepare] =
        for {
          hash <- Hash.fromProtoPrimitive(prepare.blockHash)
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
        } yield ConsensusSegment.ConsensusMessage.Prepare(
          blockMetadata,
          viewNumber,
          hash,
          from,
          actualSender,
        )(rpv, Some(originalByteString))

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(Prepare.fromProtoConsensusMessageV30),
            _.toProtoV30,
          )
      )
    }

    final case class Commit private (
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        hash: Hash,
        localTimestamp: CantonTimestamp,
        from: BftNodeId,
        actualSender: Option[BftNodeId],
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[Commit.type],
        override val deserializedFrom: Option[ByteString],
    ) extends PbftNormalCaseMessage
        with HasProtocolVersionedWrapper[Commit] {
      override def toProtoV30: v30.ConsensusMessage =
        v30.ConsensusMessage(
          Some(blockMetadata.toProtoV30),
          viewNumber,
          from,
          v30.ConsensusMessage.Message.Commit(
            v30.Commit(hash.getCryptographicEvidence, localTimestamp.toMicros)
          ),
        )

      override protected val companionObj: Commit.type = Commit

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object Commit
        extends VersioningCompanionContextMemoization[Commit, (BftNodeId, Option[BftNodeId])] {
      override def name: String = "Commit"
      implicit val ordering: Ordering[Commit] =
        Ordering.by(commit => (commit.from, commit.localTimestamp))

      /** Parser for signed commits nested in other messages: the actual sender is set in the outer
        * message and is unused for nested messages, so it is set to `None`.
        */
      val innerSignedMessageParser: SignedMessageContentParser[Commit] =
        SignedMessageContentParser.fromCompanion(Commit)(claimedOriginator =>
          (claimedOriginator, None)
        )

      def create(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          hash: Hash,
          localTimestamp: CantonTimestamp,
          from: BftNodeId,
          actualSender: Option[BftNodeId] = None,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): Commit =
        Commit(blockMetadata, viewNumber, hash, localTimestamp, from, actualSender)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          claimedOriginatorAndActualSender: (BftNodeId, Option[BftNodeId]),
          value: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[Commit] = {
        val (claimedOriginator, actualSender) = claimedOriginatorAndActualSender
        for {
          header <- headerFromProtoV30(pvv, value)
          _ <- validateClaimedOriginatorIsMessageOriginator(claimedOriginator, header, actualSender)
          protoCommit <- value.message.commit.toRight(
            ProtoDeserializationError.OtherError("Not a Commit message")
          )
          commit <- Commit.fromProtoV30(
            header.blockMetadata,
            header.viewNumber,
            protoCommit,
            header.from,
            actualSender,
          )(originalByteString)
        } yield commit
      }

      private def fromProtoV30(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          commit: v30.Commit,
          from: BftNodeId,
          actualSender: Option[BftNodeId],
      )(originalByteString: OriginalByteString): ParsingResult[Commit] =
        for {
          hash <- Hash.fromProtoPrimitive(commit.blockHash)
          timestamp <- CantonTimestamp.fromProtoPrimitive(commit.localTimestamp)
          rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
        } yield ConsensusSegment.ConsensusMessage.Commit(
          blockMetadata,
          viewNumber,
          hash,
          timestamp,
          from,
          actualSender,
        )(rpv, Some(originalByteString))

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(Commit.fromProtoConsensusMessageV30),
            _.toProtoV30,
          )
      )
    }

    private def validateClaimedOriginatorIsMessageOriginator(
        claimedOriginator: BftNodeId,
        header: PbftNetworkMessage.Header,
        actualSender: Option[BftNodeId],
    ) =
      Either.cond(
        // Retransmissions may be sent by a node other than the signed message's author,
        //  so `actualSender` may legitimately differ.
        header.from === claimedOriginator,
        (),
        ProtoDeserializationError.OtherError(
          s"Sender mismatch: claimed originator from SignedMessage is $claimedOriginator Vs. " +
            s"message header's `from` is ${header.from} " +
            s"(actual sender is $actualSender)"
        ),
      )

    final case class ViewChange private (
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        consensusCerts: Seq[ConsensusCertificate],
        from: BftNodeId,
        actualSender: Option[BftNodeId],
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[ViewChange.type],
        override val deserializedFrom: Option[ByteString],
    ) extends PbftViewChangeMessage
        with HasProtocolVersionedWrapper[ViewChange] {
      override def toProtoV30: v30.ConsensusMessage =
        v30.ConsensusMessage(
          Some(blockMetadata.toProtoV30),
          viewNumber,
          from,
          v30.ConsensusMessage.Message.ViewChange(
            v30.ViewChange(
              consensusCerts.map(certificate =>
                v30.ConsensusCertificate(certificate match {
                  case pc: PrepareCertificate =>
                    v30.ConsensusCertificate.Certificate.PrepareCertificate(pc.toProtoV30)
                  case cc: CommitCertificate =>
                    v30.ConsensusCertificate.Certificate.CommitCertificate(cc.toProtoV30)
                })
              )
            )
          ),
        )

      override protected val companionObj: ViewChange.type = ViewChange

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object ViewChange
        extends VersioningCompanionContextMemoization[
          ViewChange,
          ConsensusSegmentDeserializationContext,
        ] {
      override def name: String = "ViewChange"
      def create(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          consensusCerts: Seq[ConsensusCertificate],
          from: BftNodeId,
          actualSender: Option[BftNodeId] = None,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): ViewChange =
        ViewChange(blockMetadata, viewNumber, consensusCerts, from, actualSender)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          context: ConsensusSegmentDeserializationContext,
          value: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[ViewChange] = {
        val ConsensusSegmentDeserializationContext(claimedOriginator, actualSender, limits) =
          context
        for {
          header <- headerFromProtoV30(pvv, value)
          _ <- validateClaimedOriginatorIsMessageOriginator(claimedOriginator, header, actualSender)
          protoViewChange <- value.message.viewChange.toRight(
            ProtoDeserializationError.OtherError("Not a ViewChange message")
          )
          viewChange <- ViewChange.fromProtoV30(
            pvv,
            limits,
            header.blockMetadata,
            header.viewNumber,
            protoViewChange,
            header.from,
            actualSender,
          )(originalByteString)
        } yield viewChange
      }

      private def fromProtoV30(
          pvv: ProtocolVersionValidation,
          limits: BftOrdererLimitsView,
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          viewChange: v30.ViewChange,
          from: BftNodeId,
          actualSender: Option[BftNodeId],
      )(originalByteString: OriginalByteString): ParsingResult[ViewChange] =
        for {
          certs <- ProtoValidation.validateLengthThen(
            viewChange.consensusCerts,
            "consensus_certs",
            pvv,
            ValidationParam(ProtocolVersion.v38 -> limits.maxConsensusCerts),
          )((cert, _) => ConsensusCertificate.fromProtoV30(pvv, limits, cert))
          rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
        } yield ConsensusSegment.ConsensusMessage.ViewChange(
          blockMetadata,
          viewNumber,
          certs,
          from,
          actualSender,
        )(rpv, Some(originalByteString))

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoConsensusMessageV30),
            _.toProtoV30,
          )
      )
    }

    final case class NewView private (
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        viewChanges: Seq[SignedMessage[ViewChange]],
        prePrepares: Seq[SignedMessage[PrePrepare]],
        from: BftNodeId,
        actualSender: Option[BftNodeId],
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[NewView.type],
        override val deserializedFrom: Option[ByteString],
    ) extends PbftViewChangeMessage
        with HasProtocolVersionedWrapper[NewView] {
      import NewView.*

      private lazy val sortedViewChanges: Seq[SignedMessage[ViewChange]] = viewChanges.sorted

      def computedCertificatePerBlock(implicit
          synchronizerProtocolVersion: ProtocolVersion
      ): Map[BlockNumber, ConsensusCertificate] =
        computeCertificatePerBlock(viewChanges.map(_.message))

      lazy val stored = NewViewStored(blockMetadata, viewNumber)

      override def toProtoV30: v30.ConsensusMessage =
        v30.ConsensusMessage(
          Some(blockMetadata.toProtoV30),
          viewNumber,
          from,
          v30.ConsensusMessage.Message.NewView(
            v30.NewView(
              sortedViewChanges.map(_.toProtoV30),
              prePrepares.map(_.toProtoV30),
            )
          ),
        )

      override protected val companionObj: NewView.type = NewView

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString

    }

    @SuppressWarnings(Array("org.wartremover.warts.IterableOps"))
    object NewView
        extends VersioningCompanionContextMemoization[
          NewView,
          ConsensusSegmentDeserializationContext,
        ] {
      override def name: String = "NewView"
      def create(
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          viewChanges: Seq[SignedMessage[ViewChange]],
          prePrepares: Seq[SignedMessage[PrePrepare]],
          from: BftNodeId,
          actualSender: Option[BftNodeId] = None,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): NewView =
        NewView(
          blockMetadata,
          viewNumber,
          viewChanges.sorted, // we sort the view changes here to ensure that the order is deterministic and consistent across different nodes
          prePrepares,
          from,
          actualSender,
        )(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          None,
        )
      implicit val ordering: Ordering[ViewChange] = Ordering.by(viewChange => viewChange.from)

      def fromProtoConsensusMessageV30(
          pvv: ProtocolVersionValidation,
          context: ConsensusSegmentDeserializationContext,
          value: v30.ConsensusMessage,
      )(originalByteString: OriginalByteString): ParsingResult[NewView] = {
        val ConsensusSegmentDeserializationContext(claimedOriginator, actualSender, limits) =
          context
        for {
          header <- headerFromProtoV30(pvv, value)
          _ <- validateClaimedOriginatorIsMessageOriginator(claimedOriginator, header, actualSender)
          protoNewView <- value.message.newView.toRight(
            ProtoDeserializationError.OtherError(s"Not a $name message")
          )
          newView <- NewView.fromProtoV30(
            pvv,
            limits,
            header.blockMetadata,
            header.viewNumber,
            protoNewView,
            header.from,
            actualSender,
          )(originalByteString)
        } yield newView
      }

      private def fromProtoV30(
          pvv: ProtocolVersionValidation,
          limits: BftOrdererLimitsView,
          blockMetadata: BlockMetadata,
          viewNumber: ViewNumber,
          newView: v30.NewView,
          from: BftNodeId,
          actualSender: Option[BftNodeId],
      )(originalByteString: OriginalByteString): ParsingResult[NewView] = {
        // Sender of the nested messages is set to `None` as the sender is set
        // in the wrapper message and is unused for nested messages.
        val viewChangeParser =
          SignedMessageContentParser.fromCompanion(ViewChange)(nestedClaimedOriginator =>
            ConsensusSegmentDeserializationContext(nestedClaimedOriginator, None, limits)
          )
        val prePrepareParser =
          SignedMessageContentParser.fromCompanion(PrePrepare)(nestedClaimedOriginator =>
            ConsensusSegmentDeserializationContext(nestedClaimedOriginator, None, limits)
          )
        for {
          viewChanges <- ProtoValidation.validateLengthThen(
            newView.viewChanges,
            "view_changes",
            pvv,
            ValidationParam(ProtocolVersion.v38 -> limits.maxViewChanges),
          )((viewChange, _) => SignedMessage.fromProtoV30(pvv, viewChangeParser)(viewChange))
          prePrepares <- ProtoValidation.validateLengthThen(
            newView.prePrepares,
            "pre_prepares",
            pvv,
            ValidationParam(ProtocolVersion.v38 -> limits.maxPrePrepares),
          )((prePrepare, _) => SignedMessage.fromProtoV30(pvv, prePrepareParser)(prePrepare))
          rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))
        } yield ConsensusSegment.ConsensusMessage.NewView(
          blockMetadata,
          viewNumber,
          viewChanges,
          prePrepares,
          from,
          actualSender,
        )(rpv, Some(originalByteString))
      }

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.ConsensusMessage)(
            supportedProtoVersionMemoizedPVV(_)(fromProtoConsensusMessageV30),
            _.toProtoV30,
          )
      )

      /** For each block number across the view-change messages, we look for:
        *   - the highest view-numbered commit certificate if it exists
        *   - else the highest view-numbered prepare certificate if it exists
        *   - if none exists, the block entry won't be in this map.
        *
        * Certificates are validated to contain a non-empty quorum of votes with a common view.
        * Above PV 37, the certificate's view is the common view of its votes, rather than the
        * originating PrePrepare's view, as a PrePrepare can be carried unchanged into later views.
        *
        * Through PV 37, preserve the originating-view comparison for compatibility.
        */
      def computeCertificatePerBlock(
          viewChanges: Seq[ViewChange]
      )(implicit
          synchronizerProtocolVersion: ProtocolVersion
      ): Map[BlockNumber, ConsensusCertificate] = viewChanges
        .flatMap(_.consensusCerts)
        .groupBy(_.prePrepare.message.blockMetadata.blockNumber)
        .fmap[ConsensusCertificate] { certs =>
          certs
            .collect { case cc: CommitCertificate => cc }
            .maxByOption(cc =>
              if (synchronizerProtocolVersion > ProtocolVersion.v37)
                cc.commits.head.message.viewNumber
              else cc.prePrepare.message.viewNumber
            )
            .getOrElse[ConsensusCertificate](
              certs
                .collect { case pc: PrepareCertificate => pc }
                .maxBy(pc =>
                  if (synchronizerProtocolVersion > ProtocolVersion.v37)
                    pc.prepares.head.message.viewNumber
                  else pc.prePrepare.message.viewNumber
                )
            )
        }
    }

    sealed trait PbftViewChangeEvent extends PbftEvent

    final case class SignedPrePrepares(
        blockMetadata: BlockMetadata,
        viewNumber: ViewNumber,
        signedMessages: Seq[SignedMessage[PrePrepare]],
    ) extends PbftViewChangeEvent

    final case class BlockOrdered(
        metadata: BlockMetadata,
        isEmpty: Boolean,
    ) extends ConsensusMessage

    final case class CompletedLedSegment(epochNumber: EpochNumber, timeWhenItCompleted: Instant)
        extends ConsensusMessage
    final case class CompletedEpoch(epochNumber: EpochNumber) extends ConsensusMessage
    final case class CancelEpoch(epochNumber: EpochNumber) extends ConsensusMessage
  }
}
