// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.RequireTypes.InvariantViolation
import com.digitalasset.canton.crypto.{HashOps, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.protocol.{SynchronizerLimits, v32, v33, v34}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{
  DeterministicEncoding,
  ProtoConverter,
  ProtocolVersionedMemoizedEvidence,
}
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContextMemoizationWithDependency,
}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString

import scala.math.Ordered.orderingToOrdered

/** @param aggregationRule
  *   If [[scala.Some$]], this submission request is aggregatable. Its envelopes will be delivered
  *   only when the rule's conditions are met. The receipt of delivery for an aggregatable
  *   submission will be delivered immediately to the sender even if the rule's conditions are not
  *   met.
  */
final case class SubmissionRequest private (
    sender: Member,
    messageId: MessageId,
    batch: Batch[ClosedEnvelope],
    maxSequencingTime: CantonTimestamp,
    aggregationRule: Option[AggregationRule],
    submissionCost: Option[SequencingSubmissionCost],
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      SubmissionRequest.type
    ],
    override val deserializedFrom: Option[ByteString],
) extends HasProtocolVersionedWrapper[SubmissionRequest]
    with ProtocolVersionedMemoizedEvidence {
  // Ensures the invariants related to default values hold
  validateInstance().valueOr(err => throw new IllegalArgumentException(err))

  @transient override protected lazy val companionObj: SubmissionRequest.type = SubmissionRequest

  def isConfirmationRequest: Boolean = requestType === SubmissionRequestType.ConfirmationRequest
  def isConfirmationResponse: Boolean = requestType === SubmissionRequestType.ConfirmationResponse

  lazy val requestType: SubmissionRequestType =
    SubmissionRequestType.submissionRequestType(batch.allRecipients, sender)

  val shouldHaveEmptyTopologyTimestamp: Boolean =
    representativeProtocolVersion >= SubmissionRequest.emptyCantonTimestampRpv

  // Caches the serialized request to be able to do checks on its size without re-serializing
  lazy val toProtoV32: v32.SubmissionRequest =
    v32.SubmissionRequest(
      sender = sender.toProtoPrimitive,
      messageId = messageId.toProtoPrimitive,
      batch = Some(batch.toProtoV32),
      maxSequencingTime = maxSequencingTime.toProtoPrimitive,
      topologyTimestamp = None,
      aggregationRule = aggregationRule.map(_.toProtoV30),
      submissionCost = submissionCost.map(_.toProtoV30),
    )

  lazy val toProtoV33: v33.SubmissionRequest =
    v33.SubmissionRequest(
      sender = sender.toProtoPrimitive,
      messageId = messageId.toProtoPrimitive,
      batch = Some(batch.toProtoV32),
      maxSequencingTime = maxSequencingTime.toProtoPrimitive,
      aggregationRule = aggregationRule.map(_.toProtoV30),
      submissionCost = submissionCost.map(_.toProtoV30),
    )

  lazy val toProtoV34: v34.SubmissionRequest =
    v34.SubmissionRequest(
      sender = sender.toProtoPrimitive,
      messageId = messageId.toProtoPrimitive,
      batch = Some(batch.toProtoV33),
      maxSequencingTime = maxSequencingTime.toProtoPrimitive,
      aggregationRule = aggregationRule.map(_.toProtoV30),
      submissionCost = submissionCost.map(_.toProtoV30),
    )

  def updateAggregationRule(aggregationRule: AggregationRule): SubmissionRequest =
    copy(aggregationRule = Some(aggregationRule))

  def updateMaxSequencingTime(maxSequencingTime: CantonTimestamp): SubmissionRequest =
    copy(maxSequencingTime = maxSequencingTime)

  /** Sets the policy for the deferred decompression of the batch's envelopes.
    */
  def withDecompressionPolicy(decompressionPolicy: DecompressionPolicy): SubmissionRequest =
    new SubmissionRequest(
      sender,
      messageId,
      Batch.withDecompressionPolicy(batch, decompressionPolicy),
      maxSequencingTime,
      aggregationRule,
      submissionCost,
    )(representativeProtocolVersion, deserializedFrom)

  @VisibleForTesting
  def copy(
      sender: Member = this.sender,
      messageId: MessageId = this.messageId,
      batch: Batch[ClosedEnvelope] = this.batch,
      maxSequencingTime: CantonTimestamp = this.maxSequencingTime,
      aggregationRule: Option[AggregationRule] = this.aggregationRule,
      submissionCost: Option[SequencingSubmissionCost] = this.submissionCost,
  ): SubmissionRequest = SubmissionRequest
    .create(
      sender,
      messageId,
      batch,
      maxSequencingTime,
      aggregationRule,
      submissionCost,
      representativeProtocolVersion,
    )
    .valueOr(err => throw new IllegalArgumentException(err.message))

  override protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  /** Returns the [[AggregationId]] and associated [[AggregationRule]] for grouping if this is an
    * aggregatable submission. The aggregation ID computationally authenticates the relevant
    * contents of the submission request, namely,
    *   - Envelope contents
    *     [[com.digitalasset.canton.sequencing.protocol.ClosedUncompressedEnvelope.bytes]], the
    *     recipients
    *     [[com.digitalasset.canton.sequencing.protocol.ClosedUncompressedEnvelope.recipients]] of
    *     the [[batch]], and whether there are signatures.
    *   - The [[maxSequencingTime]]
    *   - The [[aggregationRule]]
    *
    * The [[AggregationId]] does not authenticate the following pieces of a submission request:
    *   - The signatures
    *     [[com.digitalasset.canton.sequencing.protocol.ClosedUncompressedEnvelope.signatures]] on
    *     the closed envelopes because the signatures differ for each sender. Aggregating the
    *     signatures is the whole point of an aggregatable submission. In contrast, the presence of
    *     signatures is relevant for the ID because it determines how the
    *     [[com.digitalasset.canton.sequencing.protocol.ClosedUncompressedEnvelope.bytes]] are
    *     interpreted.
    *   - The [[sender]] and the [[messageId]], as they are specific to the sender of a particular
    *     submission request (except if the aggregation rule is SenderDedup)
    *   - The [[isConfirmationRequest]] flag because it is irrelevant for delivery or aggregation
    */
  def aggregationId(
      hashOps: HashOps,
      protocolVersion: ProtocolVersion,
  ): ParsingResult[Option[(AggregationId, AggregationRule)]] = {
    // TODO(#12075) Use a deterministic serialization scheme for the recipients
    val recipientsSerializerE: ParsingResult[Recipients => ByteString] =
      SubmissionRequest.converterFor(representativeProtocolVersion).map(_.dependencySerializer)
    aggregationRule.traverse { rule =>
      recipientsSerializerE.flatMap { recipientsSerializer =>
        aggregationIdInternal(hashOps, rule, sender, protocolVersion, recipientsSerializer).map(
          (_, rule)
        )
      }
    }
  }

  private def aggregationIdInternal(
      hashOps: HashOps,
      rule: AggregationRule,
      sender: Member,
      protocolVersion: ProtocolVersion,
      recipientsSerializer: Recipients => ByteString,
  ): ParsingResult[AggregationId] =
    batch.toClosedUncompressedBatchResult.map { uncompressedBatch =>
      val uncompressedEnvelopes = uncompressedBatch.envelopes
      val builder = hashOps.build(HashPurpose.AggregationId)
      builder.addInt(uncompressedEnvelopes.length)

      uncompressedEnvelopes.foreach { uncompressedEnvelope =>
        val ClosedUncompressedEnvelope(content, recipients, signatures, decompressedSize) =
          uncompressedEnvelope
        builder.addByteString(DeterministicEncoding.encodeBytes(content))
        builder.addByteString(
          DeterministicEncoding.encodeBytes(
            recipientsSerializer(recipients)
          )
        )
        builder.addByteString(
          DeterministicEncoding.encodeByte(if (signatures.isEmpty) 0x00 else 0x01)
        )
        if (protocolVersion >= ProtocolVersion.declaredViewDecompressedSize)
          builder.addInt(decompressedSize.unwrap)
      }
      builder.addLong(maxSequencingTime.underlying.micros)

      if (protocolVersion === ProtocolVersion.v36) {
        // For pv=36, for non-malicious senders, the topologyTimestamp is always empty
        // To preserve behavior across 3.6.0 snapshots, we add Long.MinvValue
        builder.addLong(Long.MinValue)
      }

      // For pv >= 37, nothing goes into the hash

      rule.input.appendForAggregationId(builder, sender)

      val hash = builder.finish()

      AggregationId(hash)
    }
}

object SubmissionRequest
    extends VersioningCompanionContextMemoizationWithDependency[
      SubmissionRequest,
      SubmissionRequestDeserializationContext,
      // Recipients is a dependency because its versioning scheme needs to be aligned with this one
      // such that SubmissionRequest and Recipients can be versioned independently
      Recipients,
    ] {

  val versioningTable: VersioningTable = VersioningTable(
    // TODO(#36148) When introducing a new proto version after v32, please drop the old aggregation rule
    ProtoVersion(32) -> VersionedProtoCodec.withDependency(
      ProtocolVersion.minimum
    )(v32.SubmissionRequest)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV32),
      _.toProtoV32, // Serialization of SubmissionRequest
      _.toProtoV30, // Serialization of Recipients
    ),
    ProtoVersion(33) -> VersionedProtoCodec.withDependency(
      ProtocolVersion.v37
    )(v33.SubmissionRequest)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV33),
      _.toProtoV33, // Serialization of SubmissionRequest
      _.toProtoV30, // Serialization of Recipients
    ),
    ProtoVersion(34) -> VersionedProtoCodec.withDependency(
      ProtocolVersion.declaredViewDecompressedSize
    )(v34.SubmissionRequest)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV34),
      _.toProtoV34, // Serialization of SubmissionRequest
      _.toProtoV30, // Serialization of Recipients
    ),
  )

  private lazy val emptyCantonTimestampRpv
      : RepresentativeProtocolVersion[SubmissionRequest.this.type] =
    protocolVersionRepresentativeFor(ProtocolVersion.v36)

  override def name: String = "submission request"

  def create(
      sender: Member,
      messageId: MessageId,
      batch: Batch[ClosedEnvelope],
      maxSequencingTime: CantonTimestamp,
      aggregationRule: Option[AggregationRule],
      submissionCost: Option[SequencingSubmissionCost],
      representativeProtocolVersion: RepresentativeProtocolVersion[SubmissionRequest.type],
  ): Either[InvariantViolation, SubmissionRequest] =
    Either
      .catchOnly[IllegalArgumentException](
        new SubmissionRequest(
          sender,
          messageId,
          batch,
          maxSequencingTime,
          aggregationRule,
          submissionCost,
        )(representativeProtocolVersion, deserializedFrom = None)
      )
      .leftMap(error => InvariantViolation(error.getMessage))

  def tryCreate(
      sender: Member,
      messageId: MessageId,
      batch: Batch[ClosedEnvelope],
      maxSequencingTime: CantonTimestamp,
      aggregationRule: Option[AggregationRule],
      submissionCost: Option[SequencingSubmissionCost],
      protocolVersion: ProtocolVersion,
  ): SubmissionRequest =
    create(
      sender,
      messageId,
      batch,
      maxSequencingTime,
      aggregationRule,
      submissionCost,
      protocolVersionRepresentativeFor(protocolVersion),
    ).valueOr(err => throw new IllegalArgumentException(err.message))

  sealed private trait ProtoSubmissionRequest {
    def batch: Option[ProtoBatch]
  }
  private final case class ProtoSubmissionRequestV32(wrapped: v32.SubmissionRequest)
      extends ProtoSubmissionRequest {
    def batch: Option[ProtoBatchV32] = wrapped.batch.map(ProtoBatchV32.apply)
  }
  private final case class ProtoSubmissionRequestV33(wrapped: v33.SubmissionRequest)
      extends ProtoSubmissionRequest {
    def batch: Option[ProtoBatchV32] = wrapped.batch.map(ProtoBatchV32.apply)
  }
  private final case class ProtoSubmissionRequestV34(wrapped: v34.SubmissionRequest)
      extends ProtoSubmissionRequest {
    def batch: Option[ProtoBatchV33] = wrapped.batch.map(ProtoBatchV33.apply)
  }

  def fromProtoV32(
      pvv: ProtocolVersionValidation,
      context: SubmissionRequestDeserializationContext,
      requestP: v32.SubmissionRequest,
  )(bytes: ByteString): ParsingResult[SubmissionRequest] =
    fromProtoGeneric(
      pvv,
      context,
      ProtoSubmissionRequestV32(requestP),
    )(bytes)

  private def fromProtoV33(
      pvv: ProtocolVersionValidation,
      context: SubmissionRequestDeserializationContext,
      requestP: v33.SubmissionRequest,
  )(bytes: ByteString): ParsingResult[SubmissionRequest] =
    fromProtoGeneric(
      pvv,
      context,
      ProtoSubmissionRequestV33(requestP),
    )(bytes)

  private def fromProtoV34(
      pvv: ProtocolVersionValidation,
      context: SubmissionRequestDeserializationContext,
      requestP: v34.SubmissionRequest,
  )(bytes: ByteString): ParsingResult[SubmissionRequest] =
    fromProtoGeneric(
      pvv,
      context,
      ProtoSubmissionRequestV34(requestP),
    )(bytes)

  private def fromProtoGeneric(
      pvv: ProtocolVersionValidation,
      context: SubmissionRequestDeserializationContext,
      protoSubmissionRequest: ProtoSubmissionRequest,
  )(bytes: ByteString): ParsingResult[SubmissionRequest] = {
    val SubmissionRequestDeserializationContext(decompressionPolicy, synchronizerLimits) = context
    val batchContext = BatchDeserializationContext(decompressionPolicy, synchronizerLimits)
    def batchFromProto: ParsingResult[Batch[ClosedEnvelope]] = protoSubmissionRequest match {
      case ProtoSubmissionRequestV32(wrapped) =>
        ProtoConverter.parseRequired(
          Batch.fromProtoV32(pvv, batchContext, _),
          "SubmissionRequest.batch",
          wrapped.batch,
        )
      case ProtoSubmissionRequestV33(wrapped) =>
        ProtoConverter.parseRequired(
          Batch.fromProtoV32(pvv, batchContext, _),
          "SubmissionRequest.batch",
          wrapped.batch,
        )
      case ProtoSubmissionRequestV34(wrapped) =>
        ProtoConverter.parseRequired(
          Batch.fromProtoV33(pvv, batchContext, _),
          "SubmissionRequest.batch",
          wrapped.batch,
        )
    }

    val (
      senderP,
      messageIdP,
      maxSequencingTimeP,
      aggregationRuleP,
      submissionCostP,
    ) = protoSubmissionRequest match {
      case ProtoSubmissionRequestV32(wrapped) =>
        (
          wrapped.sender,
          wrapped.messageId,
          wrapped.maxSequencingTime,
          wrapped.aggregationRule.traverse(AggregationRule.fromProtoV30(pvv, _)),
          wrapped.submissionCost,
        )
      case ProtoSubmissionRequestV33(wrapped) =>
        (
          wrapped.sender,
          wrapped.messageId,
          wrapped.maxSequencingTime,
          wrapped.aggregationRule.traverse(AggregationRule.fromProtoV30(pvv, _)),
          wrapped.submissionCost,
        )
      case ProtoSubmissionRequestV34(wrapped) =>
        (
          wrapped.sender,
          wrapped.messageId,
          wrapped.maxSequencingTime,
          wrapped.aggregationRule.traverse(AggregationRule.fromProtoV30(pvv, _)),
          wrapped.submissionCost,
        )
    }

    val protoVersion = protoSubmissionRequest match {
      case ProtoSubmissionRequestV32(_) => ProtoVersion(32)
      case ProtoSubmissionRequestV33(_) => ProtoVersion(33)
      case ProtoSubmissionRequestV34(_) => ProtoVersion(34)
    }

    for {
      sender <- ProtoValidation.validateThen(
        senderP,
        "sender",
        pvv,
      )(
        Member.fromProtoPrimitive
      )
      messageId <- ProtoValidation.validateThen(messageIdP, "message_id", pvv)(
        MessageId.fromProtoPrimitive
      )
      maxSequencingTime <- CantonTimestamp.fromProtoPrimitive(maxSequencingTimeP)
      batch <- batchFromProto
      rpv <- protocolVersionRepresentativeFor(protoVersion)
      aggregationRule <- aggregationRuleP
      submissionCost <- submissionCostP.traverse(SequencingSubmissionCost.fromProtoV30)
    } yield new SubmissionRequest(
      sender,
      messageId,
      batch,
      maxSequencingTime,
      aggregationRule,
      submissionCost,
    )(rpv, Some(bytes))
  }
}

/** Deserialization context for submission requests, carrying the decompression policy and
  * synchronizer limits.
  */
final case class SubmissionRequestDeserializationContext(
    decompressionPolicy: DecompressionPolicy,
    synchronizerLimits: SynchronizerLimits,
)
