// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{HashOps, Signature}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.messages.DefaultOpenEnvelope
import com.digitalasset.canton.protocol.{SynchronizerLimits, v31}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Lens

final case class ClosedCompressedEnvelope private[protocol] (
    override val bytes: ByteString,
    override val recipients: Recipients,
    override val decompressedSize: NonNegativeInt,
)(
    // Moved the deferred decompression to a separate argument group, so it doesn't affect "equals"
    deferredDecompression: DeferredDecompression,
    // The negotiated validation from the batch this envelope was parsed out of.
    pvv: ProtocolVersionValidation,
    // Bound on the "signatures" field of the decompressed envelope for protocol >= v37
    maxSignaturesPerEnvelope: PositiveInt,
) extends ClosedEnvelope {
  // Internal cache in case we need to uncompress more than once.
  private lazy val uncompressedEnvelopeResult: ParsingResult[ClosedUncompressedEnvelope] =
    prepareUncompressedEnvelopeResult

  override def toOpenEnvelope(
      hashOps: HashOps,
      synchronizerLimits: SynchronizerLimits,
      protocolVersion: ProtocolVersion,
  ): ParsingResult[DefaultOpenEnvelope] =
    uncompressedEnvelopeResult.flatMap(
      _.toOpenEnvelope(hashOps, synchronizerLimits, protocolVersion)
    )

  override def toClosedUncompressedEnvelopeResult: ParsingResult[ClosedUncompressedEnvelope] =
    uncompressedEnvelopeResult

  override def toClosedCompressedEnvelope: ClosedCompressedEnvelope =
    this

  private def prepareUncompressedEnvelopeResult: ParsingResult[ClosedUncompressedEnvelope] = for {
    decompressed <- deferredDecompression.decompressed
    protoEnvelope <- ProtoConverter.protoParser(v31.EnvelopeWithoutRecipients.parseFrom)(
      decompressed
    )
    signatures <- ProtoValidation
      .validateLengthThen(
        protoEnvelope.signatures,
        "signatures",
        pvv,
        ValidationParam(ProtocolVersion.v37 -> maxSignaturesPerEnvelope),
      )((element, _) => Signature.fromProtoV30(pvv, element))
  } yield ClosedUncompressedEnvelope(
    protoEnvelope.content,
    recipients,
    signatures,
    decompressedSize,
  )(pvv)

  override def forRecipient(
      member: Member,
      groupAddresses: Set[GroupRecipient],
  ): Option[ClosedCompressedEnvelope] =
    recipients.forMember(member, groupAddresses).map(withRecipients)

  override def prettyCompanion: PrettyPrintingCompanion[ClosedCompressedEnvelope] =
    ClosedCompressedEnvelope

  @VisibleForTesting
  override def withRecipients(newRecipients: Recipients): ClosedCompressedEnvelope =
    // Share the deferred decompression, so that copies draw the budget at most once
    ClosedCompressedEnvelope(bytes, newRecipients, decompressedSize)(
      deferredDecompression,
      pvv,
      maxSignaturesPerEnvelope,
    )

  override private[protocol] def withDecompressionBudget(
      decompressionBudget: DecompressionBudget
  ): ClosedCompressedEnvelope =
    ClosedCompressedEnvelope(bytes, recipients, decompressedSize)(
      DeferredDecompression(bytes, decompressionBudget),
      pvv,
      maxSignaturesPerEnvelope,
    )
}

object ClosedCompressedEnvelope extends PrettyPrintingCompanion[ClosedCompressedEnvelope] {
  override protected val pretty: Pretty[ClosedCompressedEnvelope] = prettyOfClass(
    param("recipients", _.recipients)
  )

  @VisibleForTesting
  val recipientsLens: Lens[ClosedCompressedEnvelope, Recipients] =
    Lens[ClosedCompressedEnvelope, Recipients](_.recipients)(newRecipients =>
      envelope => envelope.withRecipients(newRecipients)
    )

  def create(
      bytes: ByteString,
      recipients: Recipients,
      decompressedSize: NonNegativeInt,
  )(
      decompressionBudget: DecompressionBudget,
      pvv: ProtocolVersionValidation,
      maxSignaturesPerEnvelope: PositiveInt,
  ): Either[String, ClosedCompressedEnvelope] =
    ClosedEnvelope
      .checkDecompressedSize(decompressedSize, pvv)
      .map(_ =>
        ClosedCompressedEnvelope(bytes, recipients, decompressedSize)(
          DeferredDecompression(bytes, decompressionBudget),
          pvv,
          maxSignaturesPerEnvelope,
        )
      )
}

/** Deferred, memoized decompression of a [[ClosedCompressedEnvelope]] payload. Per-recipient copies
  * of an envelope share the same instance, so the payload is decompressed once for all of them.
  */
private[protocol] final class DeferredDecompression(
    bytes: ByteString,
    budget: DecompressionBudget,
) {
  lazy val decompressed: ParsingResult[ByteString] =
    Batch.decompress(
      compressed = bytes,
      decompressionBudget = budget,
    )
}

private[protocol] object DeferredDecompression {
  def apply(
      bytes: ByteString,
      budget: DecompressionBudget,
  ): DeferredDecompression =
    new DeferredDecompression(bytes, budget)
}
