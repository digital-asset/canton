// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data

import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.crypto.HashBuilder
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.TracedLogger
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.SupportedVersions
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.OrderingRequest.{
  ValidTags,
  traceContextForHashBuilder,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanionContext,
}
import com.google.protobuf.ByteString

import java.time.Instant

final case class OrderingRequest(
    tag: String,
    messageId: String,
    payload: ByteString,
    orderingStartInstant: Option[Instant] =
      None, // Used for metrics support only, unset in unit and simulation tests
) {

  def isTagValid: Boolean =
    ValidTags.contains(tag)

  def addToHashBuilder(
      hashBuilder: HashBuilder
  )(implicit protocolVersion: ProtocolVersion): Unit = {
    hashBuilder
      .addByteString(payload)
      .addString(tag)
      .discard

    if (protocolVersion < ProtocolVersion.v37) {
      hashBuilder.addString(orderingStartInstant.toString).discard
    }
  }

  def headerString: String =
    s"(tag=$tag, messageId=$messageId, payloadSize=${payload.size()}, orderingStartInstant=$orderingStartInstant)"
}

object OrderingRequest {

  val ValidTags: Set[String] =
    Set(BlockFormat.AcknowledgeTag, BlockFormat.SendTag)

  def traceContextToProtoString(traceContext: TraceContext): Option[String] =
    traceContext.asW3CTraceContext.map(_.parent)

  def traceContextFromProtoString(traceContextString: String): TraceContext =
    TraceContext.fromW3CTraceParent(traceContextString)

  def traceContextForHashBuilder(traceContext: TraceContext): String =
    traceContext.toString
}

final case class OrderingRequestBatchStats(requests: Int, bytes: Int)
    extends PrettyPrintingFromCompanion {

  override def prettyCompanion: PrettyPrintingCompanion[OrderingRequestBatchStats] =
    OrderingRequestBatchStats
}
object OrderingRequestBatchStats extends PrettyPrintingCompanion[OrderingRequestBatchStats] {

  override protected val pretty: Pretty[OrderingRequestBatchStats] =
    prettyOfClass(
      param("requests", _.requests),
      param("bytes", _.bytes),
    )

  val ForTesting: OrderingRequestBatchStats = OrderingRequestBatchStats(0, 0)
}

final case class OrderingRequestBatch private (
    requests: Seq[Traced[OrderingRequest]],
    epochNumber: EpochNumber,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      data.OrderingRequestBatch.type
    ]
) extends HasProtocolVersionedWrapper[OrderingRequestBatch] {

  def addToHashBuilder(
      hashBuilder: HashBuilder,
      logger: TracedLogger,
  )(implicit protocolVersion: ProtocolVersion, traceContext: TraceContext): Unit = {
    logger.debug(s"Adding epoch number $epochNumber to hash builder")
    hashBuilder.addLong(epochNumber)
    val useOldHashFormat = protocolVersion < ProtocolVersion.v37
    if (useOldHashFormat)
      logger.debug(
        s"Synchronizer protocol version is $protocolVersion, " +
          "using old (< PV37) hash format: " +
          s"adding ${requests.size} requests to hash builder, " +
          s"each with hardcoded representative protocol version 34 and request trace context"
      )
    else
      logger.debug(
        s"Synchronizer protocol version is $protocolVersion, " +
          "using new (>= PV37) hash format: " +
          s"adding ${requests.size} requests to hash builder, " +
          "each without representative protocol version nor request trace context"
      )
    requests.foreach { request =>
      if (useOldHashFormat) {
        // In protocol versions < v37, we used to add the representative protocol version to the hash builder. Since
        // v37 we no longer do. The rpv have since changed, but in all versions before v37 rpv was always 34. So that is
        // value we use here.
        val requestTraceContext = request.traceContext
        hashBuilder.addInt(34)
        hashBuilder.addString(traceContextForHashBuilder(requestTraceContext))
      }
      request.value.addToHashBuilder(hashBuilder)
    }
  }

  lazy val stats: OrderingRequestBatchStats =
    OrderingRequestBatchStats(
      requests = requests.size,
      bytes = requests.map(_.value.payload.size).sum,
    )

  private def orderingRequestToProtoV30(
      orderingRequest: OrderingRequest,
      traceContext: Option[String],
  ): v30.OrderingRequest = v30.OrderingRequest(
    traceContext = traceContext.getOrElse("").toProtoUnvalidated,
    orderingRequest.tag,
    orderingRequest.messageId,
    orderingRequest.payload,
    orderingRequest.orderingStartInstant.map(i =>
      com.google.protobuf.timestamp.Timestamp(i.getEpochSecond, i.getNano)
    ),
  )

  def toProtoV30: v30.Batch =
    v30.Batch(
      requests.map { orderingRequest =>
        orderingRequestToProtoV30(
          orderingRequest.value,
          OrderingRequest.traceContextToProtoString(orderingRequest.traceContext),
        )
      },
      epochNumber,
    )

  override protected val companionObj: OrderingRequestBatch.type =
    OrderingRequestBatch
}

object OrderingRequestBatch
    extends VersioningCompanionContext[OrderingRequestBatch, BftOrdererLimitsView] {

  // TODO(#24736): make this possible to change
  val BatchValidityDurationEpochs = 500

  override def name: String = "OrderingRequestBatch"
  def create(
      requests: Seq[Traced[OrderingRequest]],
      epochNumber: EpochNumber,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): OrderingRequestBatch =
    OrderingRequestBatch(
      requests,
      epochNumber,
    )(
      protocolVersionRepresentativeFor(synchronizerProtocolVersion)
    )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      limits: BftOrdererLimitsView,
      batch: v30.Batch,
  ): ParsingResult[OrderingRequestBatch] =
    for {
      rpv <- protocolVersionRepresentativeFor(SupportedVersions.ProtoData30)
      requests <- ProtoValidation.validateLengthThen(
        batch.orderingRequests,
        "ordering_requests",
        pvv,
        ValidationParam(ProtocolVersion.v38 -> limits.maxOrderingRequests),
      ) { (protoOrderingRequest, _) =>
        for {
          tag <- ProtoValidation.validateAfter(
            protoOrderingRequest.tag,
            "OrderingRequest.tag",
            pvv,
            ProtocolVersion.v38,
          )
          messageId <- ProtoValidation.validateAfter(
            protoOrderingRequest.messageId,
            "OrderingRequest.messageId",
            pvv,
            ProtocolVersion.v38,
          )
          traceContext <- ProtoValidation.validateAfter(
            protoOrderingRequest.traceContext,
            "OrderingRequest.traceContext",
            pvv,
            ProtocolVersion.v38,
          )
          orderingStartInstant <- protoOrderingRequest.orderingStartInstant
            .traverse(ProtoValidation.validateTimestamp(_, "ordering_start_instant", pvv))
        } yield Traced.fromPair[OrderingRequest](
          (
            OrderingRequest(
              tag,
              messageId,
              protoOrderingRequest.payload,
              orderingStartInstant,
            ),
            OrderingRequest.traceContextFromProtoString(traceContext),
          )
        )
      }
      epochNumber <- epochNumberFromProto("epoch_number", batch.epochNumber)
    } yield OrderingRequestBatch(
      requests,
      epochNumber,
    )(rpv)

  /** Rejects epoch numbers that honest nodes never use (see `Bootstrap.isValidEpochNumber`); the
    * partitioned PostgreSQL stores have no partition for them. This is the primary guard: all
    * batches and proofs of availability received from peers are parsed here.
    */
  def epochNumberFromProto(field: String, value: Long): ParsingResult[EpochNumber] =
    Either.cond(
      Bootstrap.isValidEpochNumber(value),
      EpochNumber(value),
      ProtoDeserializationError.ValueConversionError(
        field,
        s"Epoch number $value is below the bootstrap epoch number ${Bootstrap.BootstrapEpochNumber}",
      ),
    )

  override val versioningTable: framework.data.OrderingRequestBatch.VersioningTable =
    VersioningTable(
      SupportedVersions.ProtoData30 ->
        VersionedProtoCodec(ProtocolVersion.minimum)(v30.Batch)(
          supportedProtoVersionPVV(_)(fromProtoV30),
          _.toProtoV30,
        )
    )
}
