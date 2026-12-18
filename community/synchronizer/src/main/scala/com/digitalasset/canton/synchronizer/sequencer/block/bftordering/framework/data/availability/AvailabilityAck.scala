// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose, Signature, v30}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.crypto.FingerprintKeyId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.AvailabilityAck.ValidationError
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.AvailabilityAck as ProtoAvailabilityAck
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}

final case class AvailabilityAck(from: BftNodeId, signature: Signature)
    extends PrettyPrintingFromCompanion {

  def validateIn(orderingTopology: OrderingTopology): Either[ValidationError, Unit] =
    for {
      _ <- Either.cond(
        orderingTopology.contains(from),
        (),
        ValidationError.NodeNotInTopology,
      )
      keyId = FingerprintKeyId.toBftKeyId(signature.authorizingLongTermKey)
      _ <- Either.cond(
        orderingTopology.nodesTopologyInfo
          .get(from)
          .map(_.keyIds)
          .getOrElse(Set.empty)
          .contains(keyId),
        (),
        ValidationError.KeyNotInTopology,
      )
    } yield ()

  override def prettyCompanion: PrettyPrintingCompanion[AvailabilityAck] = AvailabilityAck
}

object AvailabilityAck extends PrettyPrintingCompanion[AvailabilityAck] {

  override protected val pretty: Pretty[AvailabilityAck] =
    prettyOfClass(
      param("from", _.from.doubleQuoted),
      param("signature", _.signature),
    )

  sealed trait ValidationError extends Product with Serializable
  object ValidationError {
    case object NodeNotInTopology extends ValidationError
    case object KeyNotInTopology extends ValidationError
  }

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      ack: ProtoAvailabilityAck,
      signature: v30.Signature,
  ): ParsingResult[AvailabilityAck] =
    for {
      sig <- Signature.fromProtoV30(pvv, signature)
      from <- ProtoValidation.validateAfter(
        ack.from,
        "AvailabilityAck.from",
        pvv,
        ProtocolVersion.v38,
      )
      originatingNode = BftNodeId(from)
    } yield AvailabilityAck(originatingNode, sig)

  def hashFor(
      batchId: BatchId,
      epoch: EpochNumber,
      from: BftNodeId,
      metrics: BftOrderingMetrics,
      psid: => PhysicalSynchronizerId,
      protocolVersion: ProtocolVersion,
  )(implicit metricsContext: MetricsContext): Hash =
    metrics.performance.orderingStageLatency.time {
      val bindPsid = protocolVersion > ProtocolVersion.v37
      val builder = Hash.build(
        if (bindPsid) HashPurpose.BftAvailabilityAckV2 else HashPurpose.BftAvailabilityAck,
        HashAlgorithm.Sha256,
      )
      if (bindPsid) builder.addString(psid.toProtoPrimitive)
      builder
        .addByteString(batchId.getCryptographicEvidence)
        .addLong(epoch)
        .addString(from)
        .finish()
    }(
      metricsContext.withExtraLabels(
        metrics.performance.orderingStageLatency.labels.stage.Key -> "availability-hash-batchId"
      )
    )
}
