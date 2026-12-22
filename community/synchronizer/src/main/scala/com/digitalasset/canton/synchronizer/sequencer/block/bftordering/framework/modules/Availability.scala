// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.crypto.Signature
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter.{ParsingResult, parseRequired}
import com.digitalasset.canton.serialization.ProtocolVersionedMemoizedEvidence
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.SupportedVersions
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.BatchesRequest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  BatchId,
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  OrderedBlockForOutput,
  OrderingMode,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.Membership
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  MessageFrom,
  OrderingRequest,
  OrderingRequestBatch,
  SignedMessage,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteDissemination.AvailabilityDeserializationContext
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.AvailabilityModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{Env, Module}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.DeserializingOnlyCompanion
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.tracing.Traced
import com.digitalasset.canton.version.*
import com.google.protobuf.ByteString

import java.time.Instant
import scala.concurrent.duration.FiniteDuration

object Availability {

  sealed trait Message[+E] extends Product

  final case object NoOp extends Message[Nothing]

  final case object Start extends Message[Nothing]

  final case object DelayedProposalResponse extends Message[Nothing]

  sealed trait RemoteProtocolMessage
      extends Message[Nothing]
      with HasRepresentativeProtocolVersion
      with ProtocolVersionedMemoizedEvidence
      with MessageFrom {
    protected def toProtoV30: v30.AvailabilityMessage
  }

  /** Deserialization-only versioning companion for the [[RemoteProtocolMessage]] trait type: it
    * dispatches to the concrete message companions based on the message case.
    */
  object RemoteProtocolMessage
      extends VersioningCompanionContextMemoization[
        RemoteProtocolMessage,
        AvailabilityDeserializationContext,
      ]
      with DeserializingOnlyCompanion {

    override def name: String = "RemoteProtocolMessage"

    override val versioningTable: VersioningTable = VersioningTable(
      SupportedVersions.ProtoData30 ->
        VersionedProtoCodec(ProtocolVersion.minimum)(v30.AvailabilityMessage)(
          supportedProtoVersionMemoizedPVV(_)(fromProtoAvailabilityMessage),
          serializationNotSupported(SupportedVersions.ProtoData30),
        )
    )

    def fromProtoAvailabilityMessage(
        pvv: ProtocolVersionValidation,
        context: AvailabilityDeserializationContext,
        message: v30.AvailabilityMessage,
    )(originalByteString: OriginalByteString): ParsingResult[RemoteProtocolMessage] =
      message.message match {
        case v30.AvailabilityMessage.Message.Empty =>
          Left(ProtoDeserializationError.FieldNotSet("inner message"))
        case v30.AvailabilityMessage.Message.Ping(_) =>
          Left(ProtoDeserializationError.OtherError("Ping received in AvailabilityMessage"))
        case v30.AvailabilityMessage.Message.StoreRequest(value) =>
          RemoteDissemination.RemoteBatch.fromProtoV30(pvv, context, value)(originalByteString)
        case v30.AvailabilityMessage.Message.StoreResponse(value) =>
          RemoteDissemination.RemoteBatchAcknowledged.fromProtoV30(pvv, context.from, value)(
            originalByteString
          )
        case v30.AvailabilityMessage.Message.BatchRequest(value) =>
          RemoteOutputFetch.FetchRemoteBatchData.fromProtoV30(context.from, value)(
            originalByteString
          )
        case v30.AvailabilityMessage.Message.BatchResponse(value) =>
          RemoteOutputFetch.RemoteBatchDataFetched.fromProtoV30(pvv, context, value)(
            originalByteString
          )
      }
  }

  final case class UnverifiedProtocolMessage(
      underlyingMessage: SignedMessage[RemoteProtocolMessage],
      sentBy: BftNodeId,
  ) extends Message[Nothing]

  sealed trait LocalProtocolMessage[+E] extends Message[E]

  /** Every replica runs the dissemination protocol and plays 2 roles:
    *
    *   - The availability module of a replica trying to disseminate a batch produced by the local
    *     mempool.
    *   - The availability module of a replica responding to store requests by originators.
    *
    * The order of messages below correspond to the protocol steps but some steps are carried out by
    * the availability storage module.
    */
  sealed trait LocalDissemination extends LocalProtocolMessage[Nothing]
  sealed trait RemoteDissemination extends RemoteProtocolMessage

  object LocalDissemination {

    final case class LocalBatchCreated(requests: Seq[Traced[OrderingRequest]])
        extends LocalDissemination

    final case class LocalBatchesStored(batches: Seq[(Traced[BatchId], OrderingRequestBatch)])
        extends LocalDissemination

    final case class LocalBatchStoredSigned(
        batchId: Traced[BatchId],
        batch: OrderingRequestBatch,
        signingMembership: Membership,
        // None if this message is just used to trigger further dissemination
        signature: Option[Signature],
    )

    final case class LocalBatchesStoredSigned(
        batches: Seq[LocalBatchStoredSigned]
    ) extends LocalDissemination

    final case class RemoteBatchStored(
        batchId: BatchId,
        epochNumber: EpochNumber,
        from: BftNodeId,
        addedToStore: Boolean,
    ) extends LocalDissemination

    final case class RemoteBatchStoredSigned(
        batchId: BatchId,
        from: BftNodeId,
        signature: Signature,
    ) extends LocalDissemination

    final case class RemoteBatchAcknowledgeVerified(
        batchId: BatchId,
        from: BftNodeId,
        signature: Signature,
    ) extends LocalDissemination
  }

  object RemoteDissemination {
    final case class RemoteBatch private (
        batchId: BatchId,
        batch: OrderingRequestBatch,
        from: BftNodeId,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[RemoteBatch.type],
        override val deserializedFrom: Option[ByteString],
    ) extends RemoteDissemination
        with HasProtocolVersionedWrapper[RemoteBatch] {
      override protected val companionObj: RemoteBatch.type = RemoteBatch

      protected override def toProtoV30: v30.AvailabilityMessage =
        v30.AvailabilityMessage(
          v30.AvailabilityMessage.Message.StoreRequest(
            v30.StoreRequest(batchId.hash.getCryptographicEvidence, Some(batch.toProtoV30))
          )
        )

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    /** Deserialization context for BFT orderer availability structures */
    final case class AvailabilityDeserializationContext(
        from: BftNodeId,
        limits: BftOrdererLimitsView,
    )

    object RemoteBatch
        extends VersioningCompanionContextMemoization[
          RemoteBatch,
          AvailabilityDeserializationContext,
        ] {

      override def name: String = "RemoteBatch"

      override val versioningTable: VersioningTable =
        VersioningTable(
          SupportedVersions.ProtoData30 -> {
            VersionedProtoCodec(ProtocolVersion.minimum)(v30.AvailabilityMessage)(
              supportedProtoVersionMemoizedPVV(_)(fromProtoAvailabilityMessage),
              _.toProtoV30,
            )
          }
        )

      private def fromProtoAvailabilityMessage(
          pvv: ProtocolVersionValidation,
          context: AvailabilityDeserializationContext,
          value: v30.AvailabilityMessage,
      )(
          bytes: ByteString
      ): ParsingResult[RemoteBatch] = for {
        protoStoreRequest <- value.message.storeRequest.toRight(
          ProtoDeserializationError.OtherError(s"Not a $name message")
        )
        storeRequest <- fromProtoV30(pvv, context, protoStoreRequest)(bytes)
      } yield storeRequest

      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          context: AvailabilityDeserializationContext,
          storeRequest: v30.StoreRequest,
      )(
          bytes: ByteString
      ): ParsingResult[RemoteBatch] = {
        val AvailabilityDeserializationContext(from, limits) = context

        for {
          id <- BatchId.fromProto(storeRequest.batchId)
          batch <- parseRequired(
            OrderingRequestBatch.fromProtoV30(pvv, limits, _),
            "batch",
            storeRequest.batch,
          )
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
        } yield Availability.RemoteDissemination.RemoteBatch(id, batch, from)(
          rpv,
          deserializedFrom = Some(bytes),
        )
      }

      def create(
          batchId: BatchId,
          batch: OrderingRequestBatch,
          from: BftNodeId,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): RemoteBatch =
        RemoteBatch(batchId, batch, from)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          deserializedFrom = None,
        )
    }

    final case class RemoteBatchAcknowledged private (
        batchId: BatchId,
        from: BftNodeId,
        signature: Signature,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[
          RemoteBatchAcknowledged.type
        ],
        override val deserializedFrom: Option[ByteString],
    ) extends RemoteDissemination
        with HasProtocolVersionedWrapper[RemoteBatchAcknowledged] {
      override protected val companionObj: RemoteBatchAcknowledged.type = RemoteBatchAcknowledged

      protected override def toProtoV30: v30.AvailabilityMessage =
        v30.AvailabilityMessage(
          v30.AvailabilityMessage.Message.StoreResponse(
            v30.StoreResponse(
              batchId.hash.getCryptographicEvidence,
              Some(signature.toProtoV30),
            )
          )
        )

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object RemoteBatchAcknowledged
        extends VersioningCompanionContextMemoization[
          RemoteBatchAcknowledged,
          BftNodeId,
        ] {

      override def name: String = "RemoteBatchAcknowledged"

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.AvailabilityMessage)(
            supportedProtoVersionMemoizedPVV(_)(RemoteBatchAcknowledged.fromAvailabilityMessage),
            _.toProtoV30,
          )
      )

      def fromAvailabilityMessage(
          pvv: ProtocolVersionValidation,
          from: BftNodeId,
          value: v30.AvailabilityMessage,
      )(
          bytes: ByteString
      ): ParsingResult[RemoteBatchAcknowledged] = for {
        protoStoreResponse <- value.message.storeResponse.toRight(
          ProtoDeserializationError.OtherError(s"Not a $name message")
        )
        storeResponse <- fromProtoV30(pvv, from, protoStoreResponse)(bytes)
      } yield storeResponse

      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          from: BftNodeId,
          value: v30.StoreResponse,
      )(bytes: ByteString): ParsingResult[RemoteBatchAcknowledged] =
        for {
          id <- BatchId.fromProto(value.batchId)
          signature <- Signature.fromProtoV30(pvv, value.getSignature)
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
        } yield Availability.RemoteDissemination.RemoteBatchAcknowledged(id, from, signature)(
          rpv,
          deserializedFrom = Some(bytes),
        )

      def create(
          batchId: BatchId,
          from: BftNodeId,
          signature: Signature,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): RemoteBatchAcknowledged =
        RemoteBatchAcknowledged(batchId, from, signature)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          deserializedFrom = None,
        )
    }
  }

  /** Every replica runs the output-fetch protocol initiated by the output module requesting batches
    * for a block; there are 2 cases:
    *
    *   - The availability module can provide all batches from local storage.
    *   - If not, the availability module will ask other nodes for the missing batches and then
    *     store them.
    *
    * In both cases, all the requested batches are fetched and returned to the output module.
    *
    * The order of messages below correspond to the protocol steps but some steps are carried out by
    * the availability storage module.
    */
  sealed trait LocalOutputFetch extends LocalProtocolMessage[Nothing]
  sealed trait RemoteOutputFetch extends RemoteProtocolMessage

  object LocalOutputFetch {

    final case class FetchBlockData(block: OrderedBlockForOutput) extends LocalOutputFetch

    final case class EarlyFetchBlockData(
        blockNumber: BlockNumber,
        originalLeader: BftNodeId,
        block: OrderingBlock,
    ) extends LocalOutputFetch

    final case class FetchedBlockDataFromStorage(
        request: BatchesRequest,
        result: AvailabilityStore.FetchBatchesResult,
    ) extends LocalOutputFetch

    final case class FetchBatchDataFromNodes(
        proofOfAvailability: ProofOfAvailability,
        orderingMode: OrderingMode,
    ) extends LocalOutputFetch

    final case class FetchRemoteBatchDataTimeout(
        nodesThatTimedOut: Seq[BftNodeId],
        batchId: BatchId,
        epochNumber: EpochNumber,
        timeout: FiniteDuration,
    ) extends LocalOutputFetch

    final case class AttemptedBatchDataLoadForNode(
        batchId: BatchId,
        batch: Option[OrderingRequestBatch],
    ) extends LocalOutputFetch

    /** Result of asynchronously validating a batch fetched from a remote node (i.e. checking that
      * its payload matches the requested `BatchId`). The (potentially expensive) hash computation
      * is performed off the actor thread, and this message carries the outcome back so that the
      * remaining, state-mutating handling runs on the actor thread.
      */
    final case class LocalFetchedBatchValidated(
        signedBatchId: BatchId,
        batch: OrderingRequestBatch,
        from: BftNodeId,
        computedBatchId: BatchId,
        isValid: Boolean,
        timeWeReceivedResponse: Instant,
    ) extends LocalOutputFetch

    final case class FetchedBatchStored(batchId: BatchId) extends LocalOutputFetch

    final case class PickedRecipientsForFetch(
        chosenRecipients: Seq[BftNodeId],
        batchId: BatchId,
        instantWhenDidRequest: Instant,
    ) extends LocalOutputFetch
  }

  object RemoteOutputFetch {
    final case class FetchRemoteBatchData private (
        batchId: BatchId,
        epochNumber: EpochNumber,
        from: BftNodeId,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[
          FetchRemoteBatchData.type
        ],
        override val deserializedFrom: Option[ByteString],
    ) extends RemoteOutputFetch
        with HasProtocolVersionedWrapper[FetchRemoteBatchData] {

      override protected val companionObj: FetchRemoteBatchData.type = FetchRemoteBatchData

      protected override def toProtoV30: v30.AvailabilityMessage =
        v30.AvailabilityMessage(
          v30.AvailabilityMessage.Message.BatchRequest(
            v30.BatchRequest(batchId.hash.getCryptographicEvidence, epochNumber)
          )
        )

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object FetchRemoteBatchData
        extends VersioningCompanionContextMemoization[
          FetchRemoteBatchData,
          BftNodeId,
        ] {

      override def name: String = "FetchRemoteBatchData"

      override val versioningTable: VersioningTable = VersioningTable(
        SupportedVersions.ProtoData30 ->
          VersionedProtoCodec(ProtocolVersion.minimum)(v30.AvailabilityMessage)(
            supportedProtoVersionMemoized(_)(
              FetchRemoteBatchData.fromAvailabilityMessage
            ),
            _.toProtoV30,
          )
      )

      def fromAvailabilityMessage(
          from: BftNodeId,
          value: v30.AvailabilityMessage,
      )(bytes: ByteString): ParsingResult[FetchRemoteBatchData] = for {
        protoFetchRemoteBatchData <- value.message.batchRequest.toRight(
          ProtoDeserializationError.OtherError(s"Not a $name message")
        )
        fetchRemoteBatchData <- fromProtoV30(from, protoFetchRemoteBatchData)(bytes)
      } yield fetchRemoteBatchData

      def fromProtoV30(
          from: BftNodeId,
          value: v30.BatchRequest,
      )(bytes: ByteString): ParsingResult[FetchRemoteBatchData] =
        for {
          id <- BatchId.fromProto(value.batchId)
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
          epochNumber = EpochNumber(value.epochNumber)
        } yield Availability.RemoteOutputFetch.FetchRemoteBatchData(
          id,
          epochNumber,
          from,
        )(
          rpv,
          deserializedFrom = Some(bytes),
        )

      def create(
          batchId: BatchId,
          epochNumber: EpochNumber,
          from: BftNodeId,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): FetchRemoteBatchData =
        FetchRemoteBatchData(batchId, epochNumber, from)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          deserializedFrom = None,
        )

    }

    final case class RemoteBatchDataFetched private (
        from: BftNodeId,
        batchId: BatchId,
        batch: OrderingRequestBatch,
    )(
        override val representativeProtocolVersion: RepresentativeProtocolVersion[
          RemoteBatchDataFetched.type
        ],
        override val deserializedFrom: Option[ByteString],
    ) extends RemoteOutputFetch
        with HasProtocolVersionedWrapper[RemoteBatchDataFetched] {
      override protected val companionObj: RemoteBatchDataFetched.type = RemoteBatchDataFetched

      protected override def toProtoV30: v30.AvailabilityMessage =
        v30.AvailabilityMessage(
          v30.AvailabilityMessage.Message.BatchResponse(
            v30.BatchResponse(batchId.hash.getCryptographicEvidence, Some(batch.toProtoV30))
          )
        )

      override protected[this] def toByteStringUnmemoized: ByteString =
        super[HasProtocolVersionedWrapper].toByteString
    }

    object RemoteBatchDataFetched
        extends VersioningCompanionContextMemoization[
          RemoteBatchDataFetched,
          AvailabilityDeserializationContext,
        ] {

      override def name: String = "RemoteBatchDataFetched"

      override val versioningTable: VersioningTable =
        VersioningTable(
          SupportedVersions.ProtoData30 ->
            VersionedProtoCodec(ProtocolVersion.minimum)(v30.AvailabilityMessage)(
              supportedProtoVersionMemoizedPVV(_)(fromProtoAvailabilityMessage),
              _.toProtoV30,
            )
        )

      private def fromProtoAvailabilityMessage(
          pvv: ProtocolVersionValidation,
          context: AvailabilityDeserializationContext,
          value: v30.AvailabilityMessage,
      )(bytes: ByteString): ParsingResult[RemoteBatchDataFetched] = for {
        protoRemoteBatchDataFetched <- value.message.batchResponse.toRight(
          ProtoDeserializationError.OtherError(s"Not a $name message")
        )
        remoteBatchDataFetched <- fromProtoV30(pvv, context, protoRemoteBatchDataFetched)(bytes)
      } yield remoteBatchDataFetched

      def fromProtoV30(
          pvv: ProtocolVersionValidation,
          context: AvailabilityDeserializationContext,
          value: v30.BatchResponse,
      )(bytes: ByteString): ParsingResult[RemoteBatchDataFetched] = {
        val AvailabilityDeserializationContext(from, limits) = context

        for {
          id <- BatchId.fromProto(value.batchId)
          batch <- value.batch match {
            case Some(batch) => OrderingRequestBatch.fromProtoV30(pvv, limits, batch)
            case None => Left(ProtoDeserializationError.FieldNotSet("batch"))
          }
          rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
        } yield Availability.RemoteOutputFetch.RemoteBatchDataFetched(from, id, batch)(
          rpv,
          deserializedFrom = Some(bytes),
        )
      }

      def create(
          thisNode: BftNodeId,
          batchId: BatchId,
          batch: OrderingRequestBatch,
      )(implicit synchronizerProtocolVersion: ProtocolVersion): RemoteBatchDataFetched =
        RemoteBatchDataFetched(thisNode, batchId, batch)(
          protocolVersionRepresentativeFor(synchronizerProtocolVersion),
          deserializedFrom = None,
        )
    }
  }

  sealed trait Consensus[+E] extends LocalProtocolMessage[E]
  object Consensus {
    final case class CreateProposal[E <: Env[E]](
        forBlock: BlockNumber,
        currentEpochNumber: EpochNumber,
        currentMembership: Membership,
        currentCryptoProvider: CryptoProvider[E],
        orderedBatchIds: Seq[BatchId] = Seq.empty,
    ) extends Consensus[E]

    // We always update Availability with the latest topology when transitioning epochs,
    //  whether that is during normal consensus or state transfer, so that the topology is up-to-date
    //  even if the node is blacklisted.
    final case class UpdateTopology[E <: Env[E]](
        currentMembership: Membership,
        currentEpochNumber: EpochNumber,
        currentCryptoProvider: CryptoProvider[E],
    ) extends Consensus[E]

    final case class Ordered(batchIds: Seq[BatchId]) extends Consensus[Nothing]
  }
}

trait Availability[E <: Env[E]] extends Module[E, Availability.Message[E]] {
  val dependencies: AvailabilityModuleDependencies[E]
}
