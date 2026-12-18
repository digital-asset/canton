// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.foldable.*
import com.digitalasset.canton.checkedToByteString
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{HashOps, Signature, SignatureCheckError, SyncCryptoApi}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.protocol.messages.{
  DefaultOpenEnvelope,
  EncryptedViewMessage,
  EnvelopeContent,
  EnvelopeContentDeserializationContext,
  LegacyAcsCommitment,
  LegacyAcsCommitmentProtocolMessage,
  ProtocolMessage,
  SignedProtocolMessage,
  TypedSignedProtocolMessageContent,
  UnsignedProtocolMessage,
}
import com.digitalasset.canton.protocol.{SynchronizerLimits, v31}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ByteStringUtil, MaxBytesToDecompress, MonadUtil}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Lens

import scala.concurrent.ExecutionContext

/** A [[ClosedUncompressedEnvelope]]'s contents are serialized as a
  * [[com.google.protobuf.ByteString]].
  *
  * The serialization is interpreted as a
  * [[com.digitalasset.canton.protocol.messages.EnvelopeContent]] if `signatures` are empty, and as
  * a [[com.digitalasset.canton.protocol.messages.TypedSignedProtocolMessageContent]] otherwise. It
  * itself is serialized without version wrappers inside a [[Batch]].
  */
final case class ClosedUncompressedEnvelope private[protocol] (
    override val bytes: ByteString,
    override val recipients: Recipients,
    signatures: Seq[Signature],
    override val decompressedSize: NonNegativeInt,
)(
    pvv: ProtocolVersionValidation
) extends ClosedEnvelope {

  override def toOpenEnvelope(
      hashOps: HashOps,
      synchronizerLimits: SynchronizerLimits,
      protocolVersion: ProtocolVersion,
  ): ParsingResult[DefaultOpenEnvelope] =
    NonEmpty.from(signatures) match {
      case Some(signaturesNE) =>
        TypedSignedProtocolMessageContent
          .fromByteString(ProtocolVersionValidation.PV(protocolVersion), bytes)
          .map { typedMessage =>
            OpenEnvelope(
              SignedProtocolMessage(typedMessage, signaturesNE, protocolVersion),
              recipients,
            )(protocolVersion)
          }
      case None =>
        EnvelopeContent
          .fromByteString(
            EnvelopeContentDeserializationContext(hashOps, synchronizerLimits, decompressedSize),
            protocolVersion,
          )(bytes)
          .flatMap { envelopeContent =>
            envelopeContent.message match {
              case LegacyAcsCommitmentProtocolMessage(acsCommitment, signatures) =>
                Right(
                  OpenEnvelope(
                    SignedProtocolMessage(
                      TypedSignedProtocolMessageContent(acsCommitment, protocolVersion),
                      signatures,
                      protocolVersion,
                    ),
                    recipients,
                  )(protocolVersion)
                )
              case _ =>
                Right(
                  OpenEnvelope(
                    envelopeContent.message,
                    recipients,
                  )(protocolVersion)
                )
            }
          }
    }

  override def prettyCompanion: PrettyPrintingCompanion[ClosedUncompressedEnvelope] =
    ClosedUncompressedEnvelope

  override def forRecipient(
      member: Member,
      groupRecipients: Set[GroupRecipient],
  ): Option[ClosedEnvelope] =
    recipients.forMember(member, groupRecipients).map(r => this.copy(recipients = r))

  override def toClosedUncompressedEnvelopeResult: ParsingResult[ClosedUncompressedEnvelope] =
    this.asRight

  private def toEnvelopeWithoutRecipientsProto: v31.EnvelopeWithoutRecipients =
    v31.EnvelopeWithoutRecipients(
      content = bytes,
      signatures = signatures.map(_.toProtoV30),
    )

  /** The number of bytes that decompressing this envelope draws from the receiver's
    * [[DecompressionBudget]]: the size of the serialization that [[toClosedCompressedEnvelope]]
    * compresses.
    */
  def uncompressedByteSize: Int = toEnvelopeWithoutRecipientsProto.serializedSize

  override def toClosedCompressedEnvelope: ClosedCompressedEnvelope = {
    val uncompressed = checkedToByteString(toEnvelopeWithoutRecipientsProto)
    val compressed = ByteStringUtil.compressZstd(uncompressed)
    ClosedCompressedEnvelope(compressed, recipients, decompressedSize)(
      DeferredDecompression(
        compressed,
        DecompressionBudget(
          MaxBytesToDecompress(NonNegativeInt.tryCreate(uncompressed.size))
        ),
      ),
      pvv,
      // Not enforced for serialization
      maxSignaturesPerEnvelope = PositiveInt.MaxValue,
    )
  }

  def updateSignatures(signatures: Seq[Signature]): ClosedUncompressedEnvelope =
    copy(signatures = signatures)

  override private[protocol] def withDecompressionBudget(
      decompressionBudget: DecompressionBudget
  ): ClosedUncompressedEnvelope = this

  @VisibleForTesting
  def copy(
      bytes: ByteString = this.bytes,
      recipients: Recipients = this.recipients,
      signatures: Seq[Signature] = this.signatures,
  ): ClosedUncompressedEnvelope =
    ClosedUncompressedEnvelope(bytes, recipients, signatures, decompressedSize)(pvv)

  def verifySignatures(
      snapshot: SyncCryptoApi,
      sender: Member,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] =
    NonEmpty
      .from(signatures)
      .traverse_(ClosedEnvelope.verifySignatures(snapshot, sender, bytes, _))

  def verifyKeyUsage(
      snapshot: SyncCryptoApi,
      sender: Member,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] =
    MonadUtil.sequentialTraverse_(signatures)(ClosedEnvelope.verifyKeyUsage(snapshot, sender, _))

  @VisibleForTesting
  override def withRecipients(newRecipients: Recipients): ClosedUncompressedEnvelope =
    copy(recipients = newRecipients)
}

object ClosedUncompressedEnvelope extends PrettyPrintingCompanion[ClosedUncompressedEnvelope] {
  override protected val pretty: Pretty[ClosedUncompressedEnvelope] = prettyOfClass(
    param("recipients", _.recipients),
    paramIfNonEmpty("signatures", _.signatures),
  )

  val recipientsLens: Lens[ClosedUncompressedEnvelope, Recipients] =
    Lens[ClosedUncompressedEnvelope, Recipients](_.recipients)(newRecipients =>
      envelope => envelope.withRecipients(newRecipients)
    )

  def tryFromProtocolMessage(
      protocolMessage: ProtocolMessage,
      recipients: Recipients,
      protocolVersion: ProtocolVersion,
  ): ClosedUncompressedEnvelope =
    protocolMessage match {
      case internal: LegacyAcsCommitmentProtocolMessage =>
        throw new IllegalStateException(
          s"You cannot have envelopes containing internal types such as ${internal.showType}."
        )
      case unsignedProtocolMessage: UnsignedProtocolMessage =>
        ClosedUncompressedEnvelope(
          EnvelopeContent(unsignedProtocolMessage, protocolVersion).toByteString,
          recipients,
          Seq.empty,
          declaredDecompressedSize(unsignedProtocolMessage, protocolVersion),
        )(ProtocolVersionValidation.PV(protocolVersion))
      case SignedProtocolMessage(typedMessage, signatures) =>
        typedMessage.content match {
          case acsCommitment: LegacyAcsCommitment =>
            ClosedUncompressedEnvelope.create(
              EnvelopeContent(
                LegacyAcsCommitmentProtocolMessage(acsCommitment, signatures, protocolVersion),
                protocolVersion,
              ).toByteString,
              recipients,
              Seq.empty,
              protocolVersion,
            )
          case _ =>
            ClosedUncompressedEnvelope.create(
              typedMessage.toByteString,
              recipients,
              signatures,
              protocolVersion,
            )
        }
    }

  private def declaredDecompressedSize(
      message: UnsignedProtocolMessage,
      protocolVersion: ProtocolVersion,
  ): NonNegativeInt =
    message match {
      case evm: EncryptedViewMessage[?]
          if protocolVersion >= ProtocolVersion.declaredViewDecompressedSize =>
        evm.declaredDecompressedSize
      case _ => NonNegativeInt.zero
    }

  def create(
      bytes: ByteString,
      recipients: Recipients,
      signatures: Seq[Signature],
      decompressedSize: NonNegativeInt,
      pvv: ProtocolVersionValidation,
  ): Either[String, ClosedUncompressedEnvelope] =
    ClosedEnvelope
      .checkDecompressedSize(decompressedSize, pvv)
      .map(_ => ClosedUncompressedEnvelope(bytes, recipients, signatures, decompressedSize)(pvv))

  def create(
      bytes: ByteString,
      recipients: Recipients,
      signatures: Seq[Signature],
      pvv: ProtocolVersionValidation,
  ): ClosedUncompressedEnvelope =
    ClosedUncompressedEnvelope(bytes, recipients, signatures, NonNegativeInt.zero)(pvv)

  def create(
      bytes: ByteString,
      recipients: Recipients,
      signatures: Seq[Signature],
      protocolVersion: ProtocolVersion,
  ): ClosedUncompressedEnvelope =
    create(
      bytes,
      recipients,
      signatures,
      ProtocolVersionValidation.PV(protocolVersion),
    )
}
