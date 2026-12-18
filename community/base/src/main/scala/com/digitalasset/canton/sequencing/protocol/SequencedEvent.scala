// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.syntax.traverse.*
import cats.{Applicative, Eq}
import com.digitalasset.canton.*
import com.digitalasset.canton.ProtoDeserializationError.OtherError
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.crypto.HashOps
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.messages.{DefaultOpenEnvelope, ProtocolMessage}
import com.digitalasset.canton.protocol.{SynchronizerLimits, v32, v33}
import com.digitalasset.canton.sequencing.traffic.TrafficReceipt
import com.digitalasset.canton.sequencing.{EnvelopeBox, RawSignedContentEnvelopeBox}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{ProtoConverter, ProtocolVersionedMemoizedEvidence}
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.util.NoCopy
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContextMemoization2,
  VersioningCompanionMemoization2,
}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import com.google.rpc.status.Status

/** Deserialization context for sequenced events, carrying the decompression policy and synchronizer
  * limits.
  */
final case class SequencedEventDeserializationContext(
    decompressionPolicy: DecompressionPolicy,
    synchronizerLimits: SynchronizerLimits,
)

/** The Deliver events are received as a consequence of a '''Send''' command, received by the
  * recipients of the originating '''Send''' event.
  */
sealed trait SequencedEvent[+B <: GenBatch[?]]
    extends Product
    with Serializable
    with ProtocolVersionedMemoizedEvidence
    with PrettyPrintingFromCompanion
    with HasProtocolVersionedWrapper[SequencedEvent[GenBatch[?]]] {

  @transient override protected lazy val companionObj: SequencedEvent.type = SequencedEvent

  protected def toProtoV32: v32.SequencedEvent

  protected def toProtoV33: v33.SequencedEvent

  def trafficReceipt: Option[TrafficReceipt]

  /** Traffic cost charged for the ordering of the event.
    * @return
    *   the associated cost if the traffic receipt is set, 0 otherwise
    */
  def trafficCost: NonNegativeLong =
    trafficReceipt.map(_.consumedCost).getOrElse(NonNegativeLong.zero)

  /** The timestamp of the previous event in the member's subscription, or `None` if this event is
    * the first
    */
  val previousTimestamp: Option[CantonTimestamp]

  /** a timestamp defining the order (requestId)
    */
  val timestamp: CantonTimestamp

  /** The synchronizer which this deliver event belongs to */
  val synchronizerId: PhysicalSynchronizerId

  protected[this] def toByteStringUnmemoized: ByteString =
    super[HasProtocolVersionedWrapper].toByteString

  /** The timestamp when the sequencer's signature key on the event's signature must be valid */
  def timestampOfSigningKey: CantonTimestamp
}

object SequencedEvent
    extends VersioningCompanionContextMemoization2[
      SequencedEvent[GenBatch[?]],
      SequencedEventDeserializationContext,
      SequencedEvent[Batch[ClosedEnvelope]],
      Unit,
    ] {
  implicit def eqSequencedEvent[B <: GenBatch[?]]: Eq[SequencedEvent[B]] = Eq.fromUniversalEquals

  override def name: String = "SequencedEvent"

  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(32) -> VersionedProtoCodec(ProtocolVersion.minimum)(v32.SequencedEvent)(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV32),
      _.toProtoV32,
    ),
    ProtoVersion(33) -> VersionedProtoCodec(ProtocolVersion.declaredViewDecompressedSize)(
      v33.SequencedEvent
    )(
      supportedProtoVersionMemoizedPVV(_)(fromProtoV33),
      _.toProtoV33,
    ),
  )

  sealed private trait ProtoSequencedEvent {
    def batch: Option[ProtoBatch]
  }
  private final case class ProtoSequencedEventV32(wrapped: v32.SequencedEvent)
      extends ProtoSequencedEvent {
    def batch: Option[ProtoBatchV32] = wrapped.batch.map(ProtoBatchV32.apply)
  }
  private final case class ProtoSequencedEventV33(wrapped: v33.SequencedEvent)
      extends ProtoSequencedEvent {
    def batch: Option[ProtoBatchV33] = wrapped.batch.map(ProtoBatchV33.apply)
  }

  private[sequencing] def fromProtoV32(
      pvv: ProtocolVersionValidation,
      context: SequencedEventDeserializationContext,
      sequencedEventP: v32.SequencedEvent,
  )(
      bytes: ByteString
  ): ParsingResult[DecompressedSequencedEvent[ClosedEnvelope]] =
    for {
      rpv <- SequencedEvent.protocolVersionRepresentativeFor(ProtoVersion(32))
      parsed <- fromProtoGeneric(
        pvv,
        ProtoSequencedEventV32(sequencedEventP),
        decompressBatch(pvv, context),
        rpv,
      )(bytes)
    } yield parsed

  private[sequencing] def fromProtoV32Compressed(
      pvv: ProtocolVersionValidation,
      sequencedEventP: v32.SequencedEvent,
  )(bytes: ByteString): ParsingResult[SequencedEvent[CompressedBatch]] =
    for {
      rpv <- SequencedEvent.protocolVersionRepresentativeFor(ProtoVersion(32))
      parsed <- fromProtoGeneric(
        pvv,
        ProtoSequencedEventV32(sequencedEventP),
        pb => Right(CompressedBatch(pb)),
        rpv,
      )(bytes)
    } yield parsed

  private[sequencing] def fromProtoV33(
      pvv: ProtocolVersionValidation,
      context: SequencedEventDeserializationContext,
      sequencedEventP: v33.SequencedEvent,
  )(
      bytes: ByteString
  ): ParsingResult[DecompressedSequencedEvent[ClosedEnvelope]] =
    for {
      rpv <- SequencedEvent.protocolVersionRepresentativeFor(ProtoVersion(33))
      parsed <- fromProtoGeneric(
        pvv,
        ProtoSequencedEventV33(sequencedEventP),
        decompressBatch(pvv, context),
        rpv,
      )(bytes)
    } yield parsed

  private[sequencing] def fromProtoV33Compressed(
      pvv: ProtocolVersionValidation,
      sequencedEventP: v33.SequencedEvent,
  )(bytes: ByteString): ParsingResult[SequencedEvent[CompressedBatch]] =
    for {
      rpv <- SequencedEvent.protocolVersionRepresentativeFor(ProtoVersion(33))
      parsed <- fromProtoGeneric(
        pvv,
        ProtoSequencedEventV33(sequencedEventP),
        pb => Right(CompressedBatch(pb)),
        rpv,
      )(bytes)
    } yield parsed

  // toProtoV32 and toProtoV33 are protected on the trait, so expose them for CompressedSequencedEvent.
  private[sequencing] def serializeV32(event: SequencedEvent[GenBatch[?]]): v32.SequencedEvent =
    event.toProtoV32

  private[sequencing] def serializeV33(event: SequencedEvent[GenBatch[?]]): v33.SequencedEvent =
    event.toProtoV33

  private def decompressBatch(
      pvv: ProtocolVersionValidation,
      context: SequencedEventDeserializationContext,
  )(proto: ProtoBatch): ParsingResult[Batch[ClosedEnvelope]] =
    CompressedBatch(proto).decompress(
      pvv,
      BatchDeserializationContext(context.decompressionPolicy, context.synchronizerLimits),
    )

  /** Generic deserialization that delegates the batch decoding to `decodeBatch`. This allows either
    * eagerly decompressing the batch or keeping it compressed (see
    * [[fromTrustedByteStringCompressed]]).
    */
  private[sequencing] def fromProtoGeneric[B <: GenBatch[?]](
      pvv: ProtocolVersionValidation,
      protoSequencedEvent: ProtoSequencedEvent,
      decodeBatch: ProtoBatch => ParsingResult[B],
      representativeProtocolVersion: RepresentativeProtocolVersion[SequencedEvent.type],
  )(
      bytes: ByteString
  ): ParsingResult[SequencedEvent[B]] = {
    val (
      previousTimestampP,
      tsP,
      synchronizerIdP,
      mbMsgIdP,
      mbDeliverErrorReasonP,
      topologyTimestampP,
      trafficConsumedP,
    ) = protoSequencedEvent match {
      case ProtoSequencedEventV32(wrapped) =>
        (
          wrapped.previousTimestamp,
          wrapped.timestamp,
          wrapped.physicalSynchronizerId,
          wrapped.messageId,
          wrapped.deliverErrorReason,
          wrapped.topologyTimestamp,
          wrapped.trafficReceipt,
        )
      case ProtoSequencedEventV33(wrapped) =>
        (
          wrapped.previousTimestamp,
          wrapped.timestamp,
          wrapped.physicalSynchronizerId,
          wrapped.messageId,
          wrapped.deliverErrorReason,
          wrapped.topologyTimestamp,
          wrapped.trafficReceipt,
        )
    }

    for {
      previousTimestamp <- previousTimestampP.traverse(CantonTimestamp.fromProtoPrimitive)
      timestamp <- CantonTimestamp.fromProtoPrimitive(tsP)
      psid <- ProtoValidation.validateThen(
        synchronizerIdP,
        "SequencedEvent.physical_synchronizer_id",
        pvv,
      )(PhysicalSynchronizerId.fromProtoPrimitive)
      mbBatch <- protoSequencedEvent.batch.traverse(decodeBatch)
      trafficConsumed <- trafficConsumedP.traverse(TrafficReceipt.fromProtoV30)
      // errors have an error reason, delivers have a batch
      event <- ((mbDeliverErrorReasonP, mbBatch) match {
        case (Some(_), Some(_)) =>
          Left(OtherError("SequencedEvent cannot have both a deliver error and batch set"))
        case (None, None) =>
          Left(OtherError("SequencedEvent cannot have neither a deliver error nor a batch set"))
        case (Some(deliverErrorReason), None) =>
          for {
            msgId <- ProtoConverter
              .required("DeliverError", mbMsgIdP)
              .flatMap(
                ProtoValidation.validateThen(_, "message_id", pvv)(MessageId.fromProtoPrimitive)
              )
            _ <- Either.cond(
              topologyTimestampP.isEmpty,
              (),
              OtherError("topology_timestamp must not be set for DeliverError"),
            )
          } yield new DeliverError(
            previousTimestamp,
            timestamp,
            psid,
            msgId,
            deliverErrorReason,
            trafficConsumed,
          )(Some(bytes))(representativeProtocolVersion) {}
        case (None, Some(batch)) =>
          for {
            msgIdO <- ProtoValidation.validateThen(mbMsgIdP, "message_id", pvv)(
              MessageId.fromProtoPrimitive
            )
          } yield Deliver(
            previousTimestamp,
            timestamp,
            psid,
            msgIdO,
            batch,
            trafficConsumed,
          )(
            Some(bytes)
          )(representativeProtocolVersion)
      }): ParsingResult[SequencedEvent[B]]
    } yield event
  }

  def fromByteStringOpen(
      decompressionPolicy: DecompressionPolicy,
      hashOps: HashOps,
      synchronizerLimits: SynchronizerLimits,
      protocolVersion: ProtocolVersion,
  )(
      bytes: ByteString
  ): ParsingResult[DecompressedSequencedEvent[DefaultOpenEnvelope]] =
    fromTrustedByteString(
      SequencedEventDeserializationContext(decompressionPolicy, synchronizerLimits)
    )(bytes).flatMap {
      case deliver: Deliver[Batch[ClosedEnvelope]] =>
        deliver.traverse[ParsingResult, ClosedEnvelope, DefaultOpenEnvelope](
          _.toOpenEnvelope(hashOps, synchronizerLimits, protocolVersion)
        )
      case err: DeliverError => Right(err)
    }

  /** Deserializes a [[SequencedEvent]] without decompressing its batch, allowing for later
    * decompression.
    */
  private[canton] def fromTrustedByteStringCompressed(
      bytes: ByteString
  ): ParsingResult[SequencedEvent[CompressedBatch]] =
    CompressedSequencedEvent.fromTrustedByteString(bytes)

  private[sequencing] def fromByteStringCompressed(
      expectedProtocolVersion: ProtocolVersionValidation,
      bytes: ByteString,
  ): ParsingResult[SequencedEvent[CompressedBatch]] =
    CompressedSequencedEvent.fromByteString(expectedProtocolVersion, bytes)

  /** Decompresses the batch of an event (see [[fromTrustedByteStringCompressed]]) using the given
    * bound. An already-decompressed [[Batch]] is returned as is, and a [[DeliverError]] carries no
    * batch and is returned unchanged.
    */
  private[canton] def decompress(
      event: SequencedEvent[GenBatch[ClosedEnvelope]],
      pvv: ProtocolVersionValidation,
      decompressionPolicy: DecompressionPolicy,
      synchronizerLimits: SynchronizerLimits,
  ): ParsingResult[DecompressedSequencedEvent[ClosedEnvelope]] =
    traverseBatch(event) {
      case compressed: CompressedBatch =>
        compressed.decompress(
          pvv,
          BatchDeserializationContext(decompressionPolicy, synchronizerLimits),
        )
      case batch: Batch[ClosedEnvelope] => Right(batch)
    }

  implicit val sequencedEventEnvelopeBox: EnvelopeBox[DecompressedSequencedEvent] =
    new EnvelopeBox[DecompressedSequencedEvent] {
      override private[sequencing] def traverse[G[_], A <: Envelope[?], B <: Envelope[?]](
          event: DecompressedSequencedEvent[A]
      )(f: A => G[B])(implicit G: Applicative[G]): G[DecompressedSequencedEvent[B]] =
        event match {
          case deliver: Deliver[Batch[A]] => deliver.traverse(f)
          case err: DeliverError => G.pure(err)
        }
    }

  // It would be nice if we could appeal to a generic composition theorem here,
  // but the `MemoizeEvidence` bound in `AggregatedSignedContent` doesn't allow a generic `Traverse` instance.
  implicit val signedContentEnvelopeBox: EnvelopeBox[RawSignedContentEnvelopeBox] =
    new EnvelopeBox[RawSignedContentEnvelopeBox] {
      override private[sequencing] def traverse[G[_], Env1 <: Envelope[?], Env2 <: Envelope[?]](
          signedEvent: AggregatedSignedContent[DecompressedSequencedEvent[Env1]]
      )(f: Env1 => G[Env2])(implicit G: Applicative[G]): G[RawSignedContentEnvelopeBox[Env2]] =
        signedEvent.traverse {
          case deliver: Deliver[Batch[Env1]] => deliver.traverse(f)
          case err: DeliverError => G.pure(err)
        }
    }

  def openEnvelopes(
      event: DecompressedSequencedEvent[ClosedEnvelope]
  )(protocolVersion: ProtocolVersion, hashOps: HashOps, synchronizerLimits: SynchronizerLimits): (
      DecompressedSequencedEvent[OpenEnvelope[ProtocolMessage]],
      Seq[ProtoDeserializationError],
  ) = event match {
    case deliver: Deliver[Batch[ClosedEnvelope]] =>
      Deliver.openEnvelopes(deliver)(protocolVersion, hashOps, synchronizerLimits)
    case deliver: DeliverError => (deliver, Seq.empty)
  }

  /** Returns the envelopes contained in the event, or an empty sequence for a [[DeliverError]]
    * (which carries no batch).
    */
  def envelopesOf[Env <: Envelope[?]](event: DecompressedSequencedEvent[Env]): Seq[Env] =
    event match {
      case deliver: Deliver[Batch[Env]] => deliver.batch.envelopes
      case _: DeliverError => Seq.empty
    }

  private[sequencing] def traverseBatch[G[_], B <: GenBatch[?], C <: GenBatch[?]](
      event: SequencedEvent[B]
  )(f: B => G[C])(implicit G: Applicative[G]): G[SequencedEvent[C]] =
    event match {
      case deliver: Deliver[B] =>
        G.map(f(deliver.batch)) { newBatch =>
          Deliver(
            deliver.previousTimestamp,
            deliver.timestamp,
            deliver.synchronizerId,
            deliver.messageIdO,
            newBatch,
            deliver.trafficReceipt,
          )(deliver.deserializedFrom)(deliver.representativeProtocolVersion): SequencedEvent[C]
        }
      case err: DeliverError => G.pure[SequencedEvent[C]](err)
    }
}

/** This is a parallel companion to [[SequencedEvent]] for sequencedEvents that keeps the batch
  * compressed. Its [[versioningTable]] must stay in sync with [[SequencedEvent.versioningTable]].
  */
object CompressedSequencedEvent
    extends VersioningCompanionMemoization2[
      SequencedEvent[GenBatch[?]],
      SequencedEvent[CompressedBatch],
    ] {
  override def name: String = "CompressedSequencedEvent"

  // Keep in sync with SequencedEvent.versioningTable.
  override val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(32) -> VersionedProtoCodec(ProtocolVersion.minimum)(v32.SequencedEvent)(
      supportedProtoVersionMemoizedPVV(_)(SequencedEvent.fromProtoV32Compressed),
      SequencedEvent.serializeV32,
    ),
    ProtoVersion(33) -> VersionedProtoCodec(ProtocolVersion.declaredViewDecompressedSize)(
      v33.SequencedEvent
    )(
      supportedProtoVersionMemoizedPVV(_)(SequencedEvent.fromProtoV33Compressed),
      SequencedEvent.serializeV33,
    ),
  )
}

sealed abstract case class DeliverError private[sequencing] (
    override val previousTimestamp: Option[CantonTimestamp],
    override val timestamp: CantonTimestamp,
    override val synchronizerId: PhysicalSynchronizerId,
    messageId: MessageId,
    reason: Status,
    trafficReceipt: Option[TrafficReceipt],
)(override val deserializedFrom: Option[ByteString])(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[SequencedEvent.type]
) extends SequencedEvent[Nothing]
    with NoCopy {

  def toProtoV32: v32.SequencedEvent = v32.SequencedEvent(
    previousTimestamp = previousTimestamp.map(_.toProtoPrimitive),
    timestamp = timestamp.toProtoPrimitive,
    physicalSynchronizerId = synchronizerId.toProtoPrimitive,
    messageId = Some(messageId.toProtoPrimitive),
    batch = None,
    deliverErrorReason = Some(reason),
    topologyTimestamp = None,
    trafficReceipt = trafficReceipt.map(_.toProtoV30),
  )

  def toProtoV33: v33.SequencedEvent = v33.SequencedEvent(
    previousTimestamp = previousTimestamp.map(_.toProtoPrimitive),
    timestamp = timestamp.toProtoPrimitive,
    physicalSynchronizerId = synchronizerId.toProtoPrimitive,
    messageId = Some(messageId.toProtoPrimitive),
    batch = None,
    deliverErrorReason = Some(reason),
    topologyTimestamp = None,
    trafficReceipt = trafficReceipt.map(_.toProtoV30),
  )

  def updateTrafficReceipt(trafficReceipt: Option[TrafficReceipt]): DeliverError = new DeliverError(
    previousTimestamp,
    timestamp,
    synchronizerId,
    messageId,
    reason,
    trafficReceipt,
  )(deserializedFrom)(representativeProtocolVersion) {}

  override def prettyCompanion: PrettyPrintingCompanion[DeliverError] = DeliverError

  override def timestampOfSigningKey: CantonTimestamp = timestamp
}

object DeliverError extends PrettyPrintingCompanion[DeliverError] {
  override protected val pretty: Pretty[DeliverError] = prettyOfClass(
    param("previous timestamp", _.previousTimestamp),
    param("timestamp", _.timestamp),
    param("id", _.synchronizerId),
    param("message id", _.messageId),
    param("reason", _.reason),
    paramIfDefined("traffic receipt", _.trafficReceipt),
  )

  def create(
      previousTimestamp: Option[CantonTimestamp],
      timestamp: CantonTimestamp,
      synchronizerId: PhysicalSynchronizerId,
      messageId: MessageId,
      sequencerError: SequencerDeliverError,
      trafficReceipt: Option[TrafficReceipt],
      protocolVersion: ProtocolVersion,
  ): DeliverError =
    new DeliverError(
      previousTimestamp,
      timestamp,
      synchronizerId,
      messageId,
      sequencerError.rpcStatusWithoutLoggingContext(),
      trafficReceipt,
    )(None)(SequencedEvent.protocolVersionRepresentativeFor(protocolVersion)) {}

  def create(
      previousTimestamp: Option[CantonTimestamp],
      timestamp: CantonTimestamp,
      synchronizerId: PhysicalSynchronizerId,
      messageId: MessageId,
      status: Status,
      trafficReceipt: Option[TrafficReceipt],
      protocolVersion: ProtocolVersion,
  ): DeliverError =
    new DeliverError(
      previousTimestamp,
      timestamp,
      synchronizerId,
      messageId,
      status,
      trafficReceipt,
    )(None)(SequencedEvent.protocolVersionRepresentativeFor(protocolVersion)) {}
}

/** Intuitively, the member learns all envelopes addressed to it. It learns some recipients of these
  * envelopes, as defined by [[com.digitalasset.canton.sequencing.protocol.Recipients.forMember]]
  *
  * @param previousTimestamp
  *   a timestamp of the previous event in the member's subscription, or `None` if this event is the
  *   first
  * @param timestamp
  *   a timestamp defining the order.
  * @param messageIdO
  *   populated with the message id used on the originating send operation only for the sender
  * @param batch
  *   a batch of envelopes.
  */
@SuppressWarnings(Array("org.wartremover.warts.FinalCaseClass")) // This class is mocked in tests
case class Deliver[+B <: GenBatch[?]] private[sequencing] (
    override val previousTimestamp: Option[CantonTimestamp],
    override val timestamp: CantonTimestamp,
    override val synchronizerId: PhysicalSynchronizerId,
    messageIdO: Option[MessageId],
    batch: B,
    trafficReceipt: Option[TrafficReceipt],
)(
    val deserializedFrom: Option[ByteString]
)(override val representativeProtocolVersion: RepresentativeProtocolVersion[SequencedEvent.type])
    extends SequencedEvent[B] {

  /** Is this deliver event a receipt for a message that the receiver previously sent? (messageId is
    * only populated for the sender)
    */
  lazy val isReceipt: Boolean = messageIdO.isDefined

  protected def toProtoV32: v32.SequencedEvent = v32.SequencedEvent(
    previousTimestamp = previousTimestamp.map(_.toProtoPrimitive),
    timestamp = timestamp.toProtoPrimitive,
    physicalSynchronizerId = synchronizerId.toProtoPrimitive,
    messageId = messageIdO.map(_.toProtoPrimitive),
    batch = Some(batch.toProtoV32),
    deliverErrorReason = None,
    topologyTimestamp = None,
    trafficReceipt = trafficReceipt.map(_.toProtoV30),
  )

  protected def toProtoV33: v33.SequencedEvent = v33.SequencedEvent(
    previousTimestamp = previousTimestamp.map(_.toProtoPrimitive),
    timestamp = timestamp.toProtoPrimitive,
    physicalSynchronizerId = synchronizerId.toProtoPrimitive,
    messageId = messageIdO.map(_.toProtoPrimitive),
    batch = Some(batch.toProtoV33),
    deliverErrorReason = None,
    topologyTimestamp = None,
    trafficReceipt = trafficReceipt.map(_.toProtoV30),
  )

  def traverse[F[_], Env <: Envelope[?], Env2 <: Envelope[?]](
      f: Env => F[Env2]
  )(implicit
      F: Applicative[F],
      ev: B <:< Batch[Env],
  ): F[DecompressedSequencedEvent[Env2]] =
    F.map(ev(batch).traverse(f))(newBatch =>
      Deliver(
        previousTimestamp,
        timestamp,
        synchronizerId,
        messageIdO,
        newBatch,
        trafficReceipt,
      )(deserializedFrom)(representativeProtocolVersion)
    )

  @VisibleForTesting
  private[canton] def copy[Batch2 <: GenBatch[?]](
      previousTimestamp: Option[CantonTimestamp] = this.previousTimestamp,
      timestamp: CantonTimestamp = this.timestamp,
      synchronizerId: PhysicalSynchronizerId = this.synchronizerId,
      messageIdO: Option[MessageId] = this.messageIdO,
      batch: Batch2,
      deserializedFromO: Option[ByteString] = None,
      trafficReceipt: Option[TrafficReceipt] = this.trafficReceipt,
  ): Deliver[Batch2] =
    Deliver[Batch2](
      previousTimestamp,
      timestamp,
      synchronizerId,
      messageIdO,
      batch,
      trafficReceipt,
    )(deserializedFromO)(representativeProtocolVersion)

  def updateTrafficReceipt(trafficReceipt: Option[TrafficReceipt]): Deliver[B] =
    copy(batch = batch, trafficReceipt = trafficReceipt)

  override def prettyCompanion: PrettyPrintingCompanion[Deliver[GenBatch[?]]] = Deliver

  def envelopes[Env <: Envelope[?]](implicit ev: B <:< Batch[Env]): Seq[Env] =
    ev(batch).envelopes

  override def timestampOfSigningKey: CantonTimestamp = timestamp
}

object Deliver extends PrettyPrintingCompanion[Deliver[GenBatch[?]]] {
  override protected val pretty: Pretty[Deliver[GenBatch[?]]] =
    prettyOfClass(
      param("previous timestamp", _.previousTimestamp),
      param("timestamp", _.timestamp),
      paramIfNonEmpty("message id", _.messageIdO),
      param("synchronizer id", _.synchronizerId),
      unnamedParam[Deliver[GenBatch[?]], GenBatch[?]](_.batch),
      paramIfDefined("traffic receipt", _.trafficReceipt),
    )

  def create[B <: GenBatch[?]](
      previousTimestamp: Option[CantonTimestamp],
      timestamp: CantonTimestamp,
      synchronizerId: PhysicalSynchronizerId,
      messageIdO: Option[MessageId],
      batch: B,
      trafficReceipt: Option[TrafficReceipt],
      protocolVersion: ProtocolVersion,
  ): Deliver[B] =
    Deliver[B](
      previousTimestamp,
      timestamp,
      synchronizerId,
      messageIdO,
      batch,
      trafficReceipt,
    )(None)(SequencedEvent.protocolVersionRepresentativeFor(protocolVersion))

  def openEnvelopes(
      deliver: Deliver[Batch[ClosedEnvelope]]
  )(protocolVersion: ProtocolVersion, hashOps: HashOps, synchronizerLimits: SynchronizerLimits): (
      Deliver[Batch[OpenEnvelope[ProtocolMessage]]],
      Seq[ProtoDeserializationError],
  ) = {
    val (openBatch, openingErrors) =
      Batch.openEnvelopes(deliver.batch)(protocolVersion, hashOps, synchronizerLimits)
    val openDeliver = deliver.copy(
      batch = openBatch,
      // Keep the serialized representation only if there were no errors
      deserializedFromO = if (openingErrors.isEmpty) deliver.deserializedFrom else None,
    )

    (openDeliver, openingErrors)
  }
}
