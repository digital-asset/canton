// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.protocol.{BftOrdererLimits, BftOrdererLimitsView}
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  AvailabilityAck,
  BatchId,
  OrderingBlock,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteDissemination.{
  AvailabilityDeserializationContext,
  RemoteBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteOutputFetch.RemoteBatchDataFetched
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  PbftNetworkMessage,
  PrePrepare,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.P2PNetworkIn
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.validation.{
  ProtoUnvalidatedString,
  ProtoUnvalidatedTimestamp,
  ProtoValidation,
}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{ProtoDeserializationError, ProtocolVersionChecksAnyWordSpec}
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import org.scalatest.wordspec.AnyWordSpec

import java.time.Instant

class OrderingRequestBatchLimitsTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with ProtocolVersionChecksAnyWordSpec {

  private val bound = 3
  private val limits = BftOrdererLimitsView.default.copy(
    limits = BftOrdererLimits.default.copy(maxOrderingRequests = PositiveInt.three)
  )

  private val enforcing = ProtocolVersionValidation.PV(ProtocolVersion.dev)
  private type StringParser =
    ProtocolVersionValidation => Either[ProtoDeserializationError, Any]

  private def batchWith(requests: Int) =
    OrderingRequestBatch
      .create(
        Seq.fill(requests)(
          Traced(
            OrderingRequest(
              tag = BlockFormat.SendTag,
              messageId = "aMessageId",
              payload = ByteString.copyFromUtf8("payload"),
              orderingStartInstant = None,
            )
          )(TraceContext.empty)
        ),
        EpochNumber.First,
      )
      .toProtoV30

  private def parse(requests: Int, pvv: ProtocolVersionValidation = enforcing) =
    OrderingRequestBatch.fromProtoV30(pvv, limits, batchWith(requests))

  private def checkStrings(cases: Seq[(String, StringParser)], enforce: Boolean): Unit =
    cases.foreach { case (field, parse) =>
      parse(ProtocolVersionValidation.NoValidation) shouldBe a[Right[?, ?]]
      def reject(pvv: ProtocolVersionValidation): Unit =
        parse(pvv) should matchPattern {
          case Left(ProtoDeserializationError.StringConversionError(_, Some(`field`))) =>
        }
      reject(ProtocolVersionValidation.AlwaysValidation)
      if (enforce) reject(testedProtocolVersionValidation)
      else parse(testedProtocolVersionValidation) shouldBe a[Right[?, ?]]
    }

  private def requestStringCases: Seq[(String, StringParser)] = {
    val invalid = ProtoUnvalidatedString("bad\u0000value")
    val request = batchWith(1).orderingRequests.head
    Seq(
      "OrderingRequest.tag" -> request.withTag(invalid),
      "OrderingRequest.messageId" -> request.withMessageId(invalid),
      "OrderingRequest.traceContext" -> request.withTraceContext(invalid),
    ).map { case (field, invalidRequest) =>
      val batch = batchWith(1).withOrderingRequests(Seq(invalidRequest))
      field -> (pvv => OrderingRequestBatch.fromProtoV30(pvv, limits, batch))
    }
  }

  "OrderingRequestBatch" should {
    "accept legacy request strings" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      checkStrings(requestStringCases, enforce = false)
    }

    "reject invalid request strings after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      checkStrings(requestStringCases, enforce = true)
    }

    "fetch a legacy committed batch containing a NUL in its message ID" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      val badId = "legacy\u0000message"
      val batch = batchWith(1)
      val request = batch.orderingRequests.head.withMessageId(ProtoUnvalidatedString(badId))
      val legacyBatch = batch.withOrderingRequests(Seq(request))
      val context = AvailabilityDeserializationContext(BftNodeId("peer"), limits)

      val pv = testedProtocolVersion
      val pvv = ProtocolVersionValidation.PV(pv)
      val parsedBatch = OrderingRequestBatch.fromProtoV30(pvv, limits, legacyBatch).value
      val batchId = BatchId.from(parsedBatch, logger)(pv, TraceContext.empty)
      val legacyResponse = v30.BatchResponse(batchId.getCryptographicEvidence, Some(legacyBatch))
      val legacyBytes = legacyResponse.toByteString
      val decodedLegacy = v30.BatchResponse.parseFrom(legacyBytes.toByteArray)
      val fetched = RemoteBatchDataFetched
        .fromProtoV30(
          pvv,
          context,
          decodedLegacy,
        )(legacyBytes)
        .value
      fetched.batch.requests.loneElement.value.messageId shouldBe badId
      BatchId.from(fetched.batch, logger)(pv, TraceContext.empty) shouldBe batchId
      val storeRequest = v30.StoreRequest(batchId.getCryptographicEvidence, Some(legacyBatch))
      RemoteBatch
        .fromProtoV30(pvv, context, storeRequest)(storeRequest.toByteString)
        .value
        .batch
        .requests
        .loneElement
        .value
        .messageId shouldBe badId
    }

    "reject a fetched batch with an invalid message ID after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      val request = batchWith(1).orderingRequests.head
        .withMessageId(ProtoUnvalidatedString("legacy\u0000message"))
      val legacyBatch = batchWith(1).withOrderingRequests(Seq(request))
      val context = AvailabilityDeserializationContext(BftNodeId("peer"), limits)
      val response = v30.BatchResponse(
        BatchId.createForTesting("batch").getCryptographicEvidence,
        Some(legacyBatch),
      )
      val bytes = response.toByteString
      val decoded = v30.BatchResponse.parseFrom(bytes.toByteArray)
      checkStrings(
        Seq(
          "OrderingRequest.messageId" -> (pvv =>
            RemoteBatchDataFetched.fromProtoV30(pvv, context, decoded)(bytes)
          )
        ),
        enforce = true,
      )
    }

    "accept exactly the bound and reject bound + 1 for ordering_requests" in {
      parse(bound) shouldBe a[Right[?, ?]]

      parse(bound + 1) should matchPattern {
        case Left(ProtoDeserializationError.InvariantViolation(Some("ordering_requests"), _)) =>
      }
    }

    "bypass the limit before PV38" onlyRunLessThan ProtocolVersion.v38 in {
      parse(bound + 1, testedProtocolVersionValidation) shouldBe a[Right[?, ?]]
    }

    "enforce the limit from PV38" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      parse(bound + 1, testedProtocolVersionValidation) should matchPattern {
        case Left(ProtoDeserializationError.InvariantViolation(Some("ordering_requests"), _)) =>
      }
    }

    "respect explicit validation modes for the limit" in {
      parse(bound + 1, ProtocolVersionValidation.AlwaysValidation) shouldBe a[Left[?, ?]]
      parse(bound + 1, ProtocolVersionValidation.NoValidation) shouldBe a[Right[?, ?]]
    }

    "reject an ordering start instant that is out of range" in {
      val outOfRange = Timestamp(seconds = Long.MaxValue, nanos = 0)
      val batch = batchWith(1)
      val hostileBatch = batch.withOrderingRequests(
        batch.orderingRequests.map(_.withOrderingStartInstant(outOfRange))
      )

      forEvery(
        Seq(
          enforcing,
          ProtocolVersionValidation.NoValidation,
          ProtocolVersionValidation.AlwaysValidation,
        )
      ) { pvv =>
        OrderingRequestBatch.fromProtoV30(pvv, limits, hostileBatch) should matchPattern {
          case Left(
                ProtoDeserializationError.ValueConversionError("ordering_start_instant", _)
              ) =>
        }
      }
    }

    "accept the bootstrap epoch number and reject epoch numbers below it" in {
      forEvery(
        Seq(
          enforcing,
          ProtocolVersionValidation.NoValidation,
          ProtocolVersionValidation.AlwaysValidation,
        )
      ) { pvv =>
        OrderingRequestBatch
          .fromProtoV30(pvv, limits, batchWith(1).withEpochNumber(-1L))
          .value
          .epochNumber shouldBe EpochNumber(-1L)
        forEvery(Seq(-2L, -499L, Long.MinValue)) { epochNumber =>
          OrderingRequestBatch.fromProtoV30(
            pvv,
            limits,
            batchWith(1).withEpochNumber(epochNumber),
          ) should matchPattern {
            case Left(ProtoDeserializationError.ValueConversionError("epoch_number", _)) =>
          }
        }
      }
    }

    "expose the ordering start instant only through ProtoValidation" in {
      // Guards the field_transformation in the synchronizer package.proto: the field is a
      // ProtoUnvalidatedTimestamp, whose seconds and nanos cannot be read directly.
      val instant = Instant.parse("2026-11-24T10:15:30Z")
      val request = batchWith(1).orderingRequests
        .map(_.withOrderingStartInstant(Timestamp(instant.getEpochSecond, instant.getNano)))
        .loneElement

      request.orderingStartInstant.value shouldBe a[ProtoUnvalidatedTimestamp]

      ProtoValidation
        .validateTimestamp(request.orderingStartInstant.value, "ordering_start_instant", enforcing)
        .value shouldBe instant
    }
  }

  private def metadataStringCases: Seq[(String, StringParser)] = {
    val invalid = ProtoUnvalidatedString("bad\u0000value")
    Seq(
      "BftOrderingMessage.sentBy" -> v30.BftOrderingMessage.defaultInstance.withSentBy(invalid),
      "BftOrderingMessage.traceContext" -> v30.BftOrderingMessage.defaultInstance
        .withTraceContext(invalid),
    ).map { case (field, message) =>
      field -> (pvv => P2PNetworkIn.parseOrderingMetadata(pvv, message))
    }
  }

  "BFT ordering metadata" should {
    "accept legacy sender and trace context strings" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      checkStrings(metadataStringCases, enforce = false)
    }

    "reject invalid sender and trace context strings after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      checkStrings(metadataStringCases, enforce = true)
    }
  }

  private def originStringCases: Seq[(String, StringParser)] = {
    val invalid = ProtoUnvalidatedString("bad\u0000node")
    val message = PrePrepare.create(
      BlockMetadata.mk(EpochNumber.First, BlockNumber.First),
      ViewNumber.First,
      OrderingBlock.empty,
      CanonicalCommitSet(Set.empty),
      BftNodeId("node"),
    )
    val signed = message.fakeSign.toProtoV30.withFrom(invalid)
    val parser: SignedMessageContentParser[PrePrepare] = (_, _, _) => Right(message)
    val header = v30.ConsensusMessage.defaultInstance
      .withBlockMetadata(BlockMetadata.mk(EpochNumber.First, BlockNumber.First).toProtoV30)
      .withFrom(invalid)
    val ack = v30.AvailabilityAck.defaultInstance.withFrom(invalid)
    Seq[(String, StringParser)](
      "SignedMessage.from" -> (pvv => SignedMessage.fromProtoV30(pvv, parser)(signed)),
      "ConsensusMessage.from" -> (pvv => PbftNetworkMessage.headerFromProtoV30(pvv, header)),
      "AvailabilityAck.from" -> (pvv =>
        AvailabilityAck.fromProtoV30(pvv, ack, TestSignatures.noSignature.toProtoV30)
      ),
    )
  }

  "BFT message origins" should {
    "accept legacy signed message, consensus header, and acknowledgement origins" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      checkStrings(originStringCases, enforce = false)
    }

    "reject invalid signed message, consensus header, and acknowledgement origins after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      checkStrings(originStringCases, enforce = true)
    }
  }
}
