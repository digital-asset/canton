// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.data.EitherT
import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.protocol.SynchronizerLimits
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Optional
import monocle.macros.GenPrism

trait ClosedEnvelope extends Envelope[ByteString] {

  /** The semantic meaning of the bytes is different between the implementations */
  def bytes: ByteString

  /** The declared size of the serialized view trees if the content is an
    * [[com.digitalasset.canton.protocol.messages.EncryptedViewMessage]], and unspecified otherwise.
    */
  def decompressedSize: NonNegativeInt

  def toOpenEnvelope(
      hashOps: HashOps,
      synchronizerLimits: SynchronizerLimits,
      protocolVersion: ProtocolVersion,
  ): ParsingResult[DefaultOpenEnvelope]

  override def forRecipient(
      member: Member,
      groupAddresses: Set[GroupRecipient],
  ): Option[ClosedEnvelope]

  @VisibleForTesting
  def withRecipients(newRecipients: Recipients): ClosedEnvelope

  /** Returns this envelope bound to the given budget for its deferred decompression.
    */
  private[protocol] def withDecompressionBudget(
      decompressionBudget: DecompressionBudget
  ): ClosedEnvelope
}

object ClosedEnvelope {

  /** Checks that the protocol version declares decompressed sizes if `decompressedSize` is not 0.
    */
  private[protocol] def checkDecompressedSize(
      decompressedSize: NonNegativeInt,
      pvv: ProtocolVersionValidation,
  ): Either[String, Unit] =
    pvv match {
      case ProtocolVersionValidation.PV(pv)
          if pv < ProtocolVersion.declaredViewDecompressedSize && decompressedSize =!= NonNegativeInt.zero =>
        Left(
          s"Protocol version $pv does not declare decompressed sizes, but the envelope declares ${decompressedSize.unwrap} bytes."
        )
      case _ => Right(())
    }

  @VisibleForTesting
  val recipientsLens: Optional[ClosedEnvelope, Recipients] =
    GenPrism[ClosedEnvelope, ClosedCompressedEnvelope]
      .andThen(ClosedCompressedEnvelope.recipientsLens)
      .orElse(
        GenPrism[ClosedEnvelope, ClosedUncompressedEnvelope]
          .andThen(ClosedUncompressedEnvelope.recipientsLens)
      )

  def verifySignatures(
      snapshot: SyncCryptoApi,
      sender: Member,
      content: ByteString,
      signatures: NonEmpty[Seq[Signature]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] = {
    val hash = snapshot.pureCrypto.digest(HashPurpose.SignedProtocolMessageSignature, content)
    snapshot.verifySignatures(hash, sender, signatures, SigningKeyUsage.ProtocolOnly)
  }

  def verifyKeyUsage(
      snapshot: SyncCryptoApi,
      sender: Member,
      signature: Signature,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] =
    snapshot.verifyKeyUsage(
      sender,
      signature.authorizingLongTermKey,
      signature.signatureDelegation,
      SigningKeyUsage.ProtocolOnly,
    )

  def verifyMediatorSignatures(
      snapshot: SyncCryptoApi,
      mediatorGroupIndex: MediatorGroupIndex,
      content: ByteString,
      signatures: NonEmpty[Seq[Signature]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] = {
    val hash = snapshot.pureCrypto.digest(HashPurpose.SignedProtocolMessageSignature, content)
    snapshot.verifyMediatorSignatures(
      hash,
      mediatorGroupIndex,
      signatures,
      SigningKeyUsage.ProtocolOnly,
    )
  }

  def verifySequencerSignatures(
      snapshot: SyncCryptoApi,
      content: ByteString,
      signatures: NonEmpty[Seq[Signature]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SignatureCheckError, Unit] = {
    val hash = snapshot.pureCrypto.digest(HashPurpose.SignedProtocolMessageSignature, content)
    snapshot.verifySequencerSignatures(hash, signatures, SigningKeyUsage.ProtocolOnly)
  }
}
