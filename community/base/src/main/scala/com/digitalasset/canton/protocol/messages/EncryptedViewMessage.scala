// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol.messages

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.store.CryptoPrivateStoreError
import com.digitalasset.canton.crypto.store.CryptoPrivateStoreError.FailedToReadKey
import com.digitalasset.canton.crypto.v30 as V30Crypto
import com.digitalasset.canton.data.{ViewTree, ViewType}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.messages.EncryptedViewMessageError.{
  RandomnessDecryptionError,
  SyncCryptoDecryptError,
}
import com.digitalasset.canton.protocol.messages.ProtocolMessage.ProtocolMessageContentCast
import com.digitalasset.canton.protocol.{v31, *}
import com.digitalasset.canton.serialization.ProtoConverter.{ParsingResult, parseRequiredNonEmpty}
import com.digitalasset.canton.serialization.{
  DefaultDeserializationError,
  DeserializationError,
  ProtoConverter,
}
import com.digitalasset.canton.store.ConfirmationRequestSessionKeyStore
import com.digitalasset.canton.topology.{
  OpaquePhysicalSynchronizerId,
  ParticipantId,
  PhysicalSynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

import scala.concurrent.ExecutionContext

/** A wrapper over a view tree collection, a separate class is needed, so it can implement
  * [[com.digitalasset.canton.version.HasToByteString]] and can be wrapped in [[CompressedView]]
  */
final case class MultipleViewTrees[+VT <: ViewTree with HasToByteString](
    viewTrees: NonEmpty[Seq[VT]]
) extends HasToByteString {

  @SuppressWarnings(Array("com.digitalasset.canton.ProtobufToByteString"))
  override def toByteString: ByteString = {
    val proto = v31.EncryptedMultipleViewsMessage.UncompressedViewTrees(
      viewTrees.map(_.toByteString)
    )

    proto.toByteString
  }
}

/** An encrypted [[com.digitalasset.canton.data.ViewTree]] together with its
  * [[com.digitalasset.canton.data.ViewType]]. The correspondence is encoded via a path-dependent
  * type. The type parameter `VT` exposes a upper bound on the type of view types that may be
  * contained.
  *
  * The view tree is compressed before encryption.
  */
// This is not a case class due to the type dependency between `viewType` and `viewTree`.
// We therefore implement the case class boilerplate stuff to the extent needed.
sealed trait EncryptedView[+VT <: ViewType] extends Product with Serializable {
  val viewType: VT
  val viewTree: Encrypted[CompressedView[viewType.View]]

  override def productArity: Int = 1
  override def productElement(n: Int): Any = n match {
    case 0 => viewTree
    case _ => throw new IndexOutOfBoundsException(s"Index out of range: $n")
  }
  @SuppressWarnings(Array("org.wartremover.warts.IsInstanceOf"))
  override def canEqual(that: Any): Boolean = that.isInstanceOf[EncryptedView[?]]
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Equals",
      "org.wartremover.warts.IsInstanceOf",
    )
  )
  override def equals(that: Any): Boolean =
    if (this eq that.asInstanceOf[Object]) true
    else if (!that.isInstanceOf[EncryptedView[?]]) false
    else {
      val other = that.asInstanceOf[EncryptedView[ViewType]]
      val thisViewTree = this.viewTree
      if (Option(thisViewTree).isEmpty) Option(other.viewTree).isEmpty
      else thisViewTree == other.viewTree
    }
  override def hashCode(): Int = scala.runtime.ScalaRunTime._hashCode(this)

  /** Indicative size for pretty printing */
  def sizeHint: Int

}

object EncryptedView {
  def apply[VT <: ViewType](
      aViewType: VT
  )(aViewTree: Encrypted[CompressedView[aViewType.View]]): EncryptedView[VT] =
    new EncryptedView[VT] {
      override val viewType: aViewType.type = aViewType
      override val viewTree = aViewTree
      override lazy val sizeHint: Int = aViewTree.ciphertext.size
    }

  def compressed[VT <: ViewType](
      encryptionOps: EncryptionOps,
      viewKey: SymmetricKey,
      aViewType: VT,
  )(
      aViewTree: aViewType.View,
      maxBytesToDecompress: MaxBytesToDecompress,
  ): Either[EncryptionError, EncryptedView[VT]] = {
    val viewSize = aViewTree.toByteString.size()
    for {
      _ <- Either.cond(
        maxBytesToDecompress.limit.value >= viewSize,
        (),
        EncryptionError.MaxViewSizeExceeded(viewSize, maxBytesToDecompress.limit),
      )
      encryptedView <- encryptionOps
        .encryptSymmetricWith(CompressedView(aViewTree), viewKey)
        .map(apply(aViewType))
    } yield encryptedView
  }

  def decrypt[View <: ViewTree with HasToByteString](
      encryptionOps: EncryptionOps,
      viewKey: SymmetricKey,
      encryptedViewTree: Encrypted[CompressedView[View]],
  )(
      deserialize: ByteString => Either[DeserializationError, View],
      maxBytesToDecompress: MaxBytesToDecompress,
  ): Either[DecryptionError, View] =
    encryptionOps
      .decryptWith(encryptedViewTree, viewKey)(
        CompressedView.fromByteString[View](deserialize)(_, maxBytesToDecompress)
      )
      .map(_.value)
}

/** A version of [[com.digitalasset.canton.protocol.messages.EncryptedView]], but for multiple
  * views.
  */
final case class EncryptedMultipleViews[+VT <: ViewType](
    viewType: VT,
    viewTrees: Encrypted[CompressedView[MultipleViewTrees[VT#View]]],
) {
  lazy val sizeHint: Int = viewTrees.ciphertext.size

  /** Computes a deterministic identifier for the encrypted message by hashing its underlying
    * ciphertext. This is only implemented for multiple-view encryption, as the new `CiphertextId`
    * primitive is only used in PV`transparency`+, which are higher than PV35.
    */
  def computeCiphertextId(hashOps: HashOps): Hash =
    hashOps.digest(
      HashPurpose.CiphertextId,
      viewTrees.ciphertext,
    )
}

object EncryptedMultipleViews {
  def compressAndEncryptViews[VT <: ViewType](
      encryptionOps: EncryptionOps,
      viewKey: SymmetricKey,
      viewType: VT,
  )(
      viewTrees: NonEmpty[Seq[viewType.View]],
      maxBytesToDecompress: MaxBytesToDecompress,
  ): Either[EncryptionError, (EncryptedMultipleViews[VT], NonNegativeInt)] = {
    val multiView = MultipleViewTrees(viewTrees)
    val size = multiView.toByteString.size()

    for {
      _ <- Either.cond(
        maxBytesToDecompress.limit.value >= size,
        (),
        EncryptionError.MaxViewSizeExceeded(size, maxBytesToDecompress.limit),
      )
      declaredSize <- NonNegativeInt
        .create(size)
        .leftMap(err =>
          EncryptionError.FailedToEncrypt(
            s"Invalid size of the serialized view trees: ${err.message}"
          )
        )
      encryptedViews <- encryptionOps.encryptSymmetricWith(
        CompressedView(multiView),
        viewKey,
      )
    } yield (EncryptedMultipleViews(viewType, encryptedViews), declaredSize)
  }

  /** Parses the uncompressed view trees. The number of view trees is bounded by
    * [[com.digitalasset.canton.protocol.TransactionProtocolLimits.maxViewsPerMessage]] from
    * [[com.digitalasset.canton.version.ProtocolVersion.v38]].
    */
  private[messages] def deserializeViewTrees[View <: ViewTree with HasToByteString](
      protocolVersion: ProtocolVersion,
      limits: TransactionProtocolLimits,
      deserialize: ByteString => Either[DeserializationError, View],
  )(bytestring: ByteString): Either[DeserializationError, MultipleViewTrees[View]] =
    ProtoConverter
      .protoParser(v31.EncryptedMultipleViewsMessage.UncompressedViewTrees.parseFrom)(bytestring)
      .leftMap(err => DefaultDeserializationError(err.message))
      .flatMap { protoTrees =>
        ProtoValidation
          // Shares maxViewsPerMessage with view_hashes: one entry per view of the group, the
          // number of views that have identical recipients in one transaction (see view_hashes
          // below). No existing limit bounds that count on the receiver: maxTransactionRootViews
          // is not enforced and maxTransactionSubViews is per root view and checked by the sender
          // only.
          .validateLength(
            protoTrees.viewTrees,
            "view_trees",
            ProtocolVersionValidation.PV(protocolVersion),
            ValidationParam(ProtocolVersion.v38 -> limits.maxViewsPerMessage),
          )
          .leftMap(err => DefaultDeserializationError(err.message))
          .flatMap(_.traverse(deserialize))
      }
      .flatMap { viewTrees =>
        NonEmpty
          .from(viewTrees)
          .toRight(
            DefaultDeserializationError("An empty collection of view trees is not allowed")
          )
      }
      .map(MultipleViewTrees.apply)

  def decrypt[View <: ViewTree with HasToByteString](
      protocolVersion: ProtocolVersion,
      encryptionOps: EncryptionOps,
      viewKey: SymmetricKey,
      encryptedViewTrees: Encrypted[CompressedView[MultipleViewTrees[View]]],
  )(
      deserialize: ByteString => Either[DeserializationError, View],
      maxBytesToDecompress: MaxBytesToDecompress,
      limits: TransactionProtocolLimits,
  ): Either[DecryptionError, MultipleViewTrees[View]] = {

    def deserializeMultiView(
        bytestring: ByteString
    ): Either[DeserializationError, MultipleViewTrees[View]] =
      deserializeViewTrees(protocolVersion, limits, deserialize)(bytestring)

    encryptionOps
      .decryptWith(encryptedViewTrees, viewKey)(
        CompressedView
          .fromByteString[MultipleViewTrees[View]](deserializeMultiView)(_, maxBytesToDecompress)
      )
      .map(_.value)
  }
}

/** Wrapper class to compress the view or the views before encrypting it.
  *
  * This class's methods should be used only from [[EncryptedView]] or [[EncryptedMultipleViews]]
  * because compression is in theory non-deterministic (the gzip format can store a timestamp that
  * is ignored by decryption) and we want to avoid that this is applied to
  * [[com.digitalasset.canton.serialization.HasCryptographicEvidence]] instances.
  */
final case class CompressedView[+V <: HasToByteString] private (value: V) extends HasToByteString {
  override def toByteString: ByteString =
    ByteStringUtil.compressZstd(value.toByteString)
}

object CompressedView {
  private[messages] def apply[V <: HasToByteString](value: V): CompressedView[V] =
    new CompressedView(value)

  private[messages] def fromByteString[V <: HasToByteString](
      deserialize: ByteString => Either[DeserializationError, V]
  )(
      bytes: ByteString,
      maxBytesToDecompress: MaxBytesToDecompress,
  ): Either[DeserializationError, CompressedView[V]] =
    ByteStringUtil
      .decompressZstd(bytes, maxBytesLimit = maxBytesToDecompress)
      .flatMap(deserialize)
      .map(CompressedView(_))
}

/** An encrypted view message. The view message is encrypted with a symmetric key derived from the
  * view's randomness.
  *
  * @param declaredDecompressedSize
  *   the size of the serialized view trees that the batch carrying this message declares. It is not
  *   part of the message's serialization.
  */
final case class EncryptedViewMessage[+VT <: ViewType](
    encryptedViews: EncryptedMultipleViews[VT],
    viewHashes: NonEmpty[Seq[ViewHash]],
    viewEncryptionKeyRandomness: NonEmpty[Seq[AsymmetricEncrypted[SecureRandomness]]],
    psid: PhysicalSynchronizerId,
    viewEncryptionScheme: SymmetricKeyScheme,
    submittingParticipantSignature: Option[Signature],
    declaredDecompressedSize: NonNegativeInt,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      EncryptedViewMessage.type
    ]
) extends UnsignedProtocolMessage
    with HasProtocolVersionedWrapper[EncryptedViewMessage[ViewType]] {

  @transient override protected lazy val companionObj: EncryptedViewMessage.type =
    EncryptedViewMessage

  val viewType: VT = encryptedViews.viewType

  def encryptedSizeHint: Int = encryptedViews.sizeHint

  def computeCiphertextId(hashOps: HashOps, protocolVersion: ProtocolVersion): Hash =
    if (protocolVersion >= ProtocolVersion.declaredViewDecompressedSize)
      hashOps
        .build(HashPurpose.CiphertextId)
        .addByteString(encryptedViews.viewTrees.ciphertext)
        .addInt(declaredDecompressedSize.unwrap)
        .finish()
    else encryptedViews.computeCiphertextId(hashOps)

  private def toProtoV32: v32.EncryptedMultipleViewsMessage =
    v32.EncryptedMultipleViewsMessage(
      compressedViewTrees = encryptedViews.viewTrees.ciphertext,
      viewHashes = viewHashes.map(_.toProtoPrimitive),
      encryptionScheme = viewEncryptionScheme.toProtoEnum,
      submittingParticipantSignature = submittingParticipantSignature.map(_.toProtoV30),
      sessionKeyLookup =
        viewEncryptionKeyRandomness.map(EncryptedViewMessage.serializeEncryptedRandomness),
      physicalSynchronizerId = psid.toProtoPrimitive,
      viewType = viewType.toProtoEnum,
    )

  override def toProtoSomeEnvelopeContentV32: v32.EnvelopeContent.SomeEnvelopeContent =
    v32.EnvelopeContent.SomeEnvelopeContent.EncryptedMultipleViewsMessage(toProtoV32)

  /** Cast the type parameter to the given argument's [[com.digitalasset.canton.data.ViewType]]
    * provided that the argument is the same as [[viewType]]
    * @return
    *   [[scala.None$]] if `desiredViewType` does not equal [[viewType]].
    */
  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  def select(
      desiredViewType: ViewType
  ): Option[EncryptedViewMessage[desiredViewType.type]] =
    if (desiredViewType === viewType)
      Some(this.asInstanceOf[EncryptedViewMessage[desiredViewType.type]])
    else None

  override def prettyCompanion: PrettyPrintingCompanion[EncryptedViewMessage[ViewType]] =
    EncryptedViewMessage

  def copy[A <: ViewType](
      encryptedViews: EncryptedMultipleViews[A] = this.encryptedViews,
      viewHashes: NonEmpty[Seq[ViewHash]] = this.viewHashes,
      viewEncryptionKeyRandomness: NonEmpty[Seq[AsymmetricEncrypted[SecureRandomness]]] =
        this.viewEncryptionKeyRandomness,
      psid: PhysicalSynchronizerId = this.psid,
      viewEncryptionScheme: SymmetricKeyScheme = this.viewEncryptionScheme,
      submittingParticipantSignature: Option[Signature] = this.submittingParticipantSignature,
      declaredDecompressedSize: NonNegativeInt = this.declaredDecompressedSize,
  ): EncryptedViewMessage[A] = new EncryptedViewMessage(
    encryptedViews,
    viewHashes,
    viewEncryptionKeyRandomness,
    psid,
    viewEncryptionScheme,
    submittingParticipantSignature,
    declaredDecompressedSize,
  )(representativeProtocolVersion)

}

object EncryptedViewMessage
    extends VersioningCompanionContext[
      EncryptedViewMessage[ViewType],
      (TransactionProtocolLimits, NonNegativeInt),
    ]
    with PrettyPrintingCompanion[EncryptedViewMessage[ViewType]] {

  override protected val pretty: Pretty[EncryptedViewMessage[ViewType]] = prettyOfClass(
    param("view hashes", _.viewHashes),
    param("view type", _.viewType),
    param("size", _.encryptedViews.sizeHint),
    param("psid", _.psid),
    param("number of view keys", _.viewEncryptionKeyRandomness.size),
    param("view encryption scheme", _.viewEncryptionScheme),
    param("declared decompressed size", _.declaredDecompressedSize),
  )

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(32) -> VersionedProtoCodec(ProtocolVersion.minimum)(
      v32.EncryptedMultipleViewsMessage
    )(
      supportedProtoVersionPVV(_)(EncryptedViewMessage.fromProtoV32),
      _.toProtoV32,
    )
  )

  def apply[VT <: ViewType](
      encryptedViews: EncryptedMultipleViews[VT],
      viewHashes: NonEmpty[Seq[ViewHash]],
      viewEncryptionKeyRandomness: NonEmpty[Seq[AsymmetricEncrypted[SecureRandomness]]],
      synchronizerId: PhysicalSynchronizerId,
      viewEncryptionScheme: SymmetricKeyScheme,
      submittingParticipantSignature: Option[Signature],
      protocolVersion: ProtocolVersion,
      declaredDecompressedSize: NonNegativeInt,
  ): EncryptedViewMessage[VT] = EncryptedViewMessage(
    encryptedViews,
    viewHashes,
    viewEncryptionKeyRandomness,
    synchronizerId,
    viewEncryptionScheme,
    submittingParticipantSignature,
    declaredDecompressedSize,
  )(protocolVersionRepresentativeFor(protocolVersion))

  def fromProtoV32(
      pvv: ProtocolVersionValidation,
      context: (TransactionProtocolLimits, NonNegativeInt),
      encryptedViewMessageP: v32.EncryptedMultipleViewsMessage,
  ): ParsingResult[EncryptedViewMessage[ViewType]] = {
    val (limits, declaredDecompressedSize) = context
    val v32.EncryptedMultipleViewsMessage(
      compressedViewTreesP,
      viewHashesP,
      encryptionSchemeP,
      signatureP,
      sessionKeyLookupP,
      synchronizerIdP,
      viewTypeP,
    ) =
      encryptedViewMessageP
    for {
      viewType <- ViewType.fromProtoEnum(viewTypeP)
      viewEncryptionScheme <- SymmetricKeyScheme.fromProtoEnum(
        encryptionSchemeP,
        "encryptionScheme",
      )

      signature <- signatureP.traverse(Signature.fromProtoV30(pvv, _))
      // Shares maxViewsPerMessage with view_trees: both lists have one entry per view of the group
      // and the same length on honest senders (EncryptedViewMessageFactory.encryptGroupedViews
      // builds viewHashes as viewTrees.map(_.viewHash)). The lengths can only be compared once the
      // view trees are decrypted (ViewMessageDecrypterImplV2.decryptMessageWithRandomness does so
      // from v38), so each list also gets the limit on its own here.
      viewHashesSeqP <- ProtoValidation.validateLength(
        viewHashesP,
        "view_hashes",
        pvv,
        ValidationParam(ProtocolVersion.v38 -> limits.maxViewsPerMessage),
      )
      viewHashes <- parseRequiredNonEmpty(
        ViewHash.fromProtoPrimitive,
        "view_hashes",
        viewHashesSeqP,
      )

      // Reuses maxRecipientsPerEnvelope instead of a dedicated limit: an honest sender puts one
      // entry per informee participant of the view group
      // (EncryptedViewMessageFactory.createRandomnessMap, a Map keyed by participant), and those
      // participants are the recipients of the envelope that carries this message
      // (Witnesses.toRecipients). sequencing.protocol.Recipients.fromProtoV30 bounds the distinct
      // recipients of an envelope by maxRecipientsPerEnvelope (from PV37), so honest messages stay
      // within it.
      sessionKeyLookupSeqP <- ProtoValidation.validateLength(
        sessionKeyLookupP,
        "session_key_lookup",
        pvv,
        ValidationParam(ProtocolVersion.v38 -> limits.maxRecipientsPerEnvelope),
      )
      viewEncryptionKeyRandomness <- parseRequiredNonEmpty(
        EncryptedViewMessage.deserializeEncryptedRandomness,
        "session_key_lookup",
        sessionKeyLookupSeqP,
      )
      synchronizerId <- ProtoValidation.validateThen(
        synchronizerIdP,
        "physical_synchronizer_id",
        pvv,
      )(PhysicalSynchronizerId.fromProtoPrimitive)
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(32))
    } yield new EncryptedViewMessage(
      EncryptedMultipleViews(viewType, Encrypted.fromByteString(compressedViewTreesP)),
      viewHashes,
      viewEncryptionKeyRandomness,
      synchronizerId,
      viewEncryptionScheme,
      signature,
      declaredDecompressedSize,
    )(rpv)
  }

  override def name: String = "EncryptedMultipleViewsMessage"

  /** Decrypts the randomness that the message lists for one of this participant's keys.
    *
    * The possible errors are classified by whether other informees may get a different outcome for
    * the same ciphertext (local), or reject it through non-transparency checks (public), or only
    * reject it through the transparency checks (public WITH transparency):
    *   - [[EncryptedViewMessageError.MissingParticipantKey]] (public): the message has no entry for
    *     any of our keys in the current topology snapshot. The other informees see this too.
    *   - [[EncryptedViewMessageError.PrivateKeyStoreVerificationError]] (local): reading the
    *     private key store failed, or we do not hold the private key of a key that is in our
    *     topology state.
    *   - [[EncryptedViewMessageError.SyncCryptoDecryptError]] wrapping a
    *     [[com.digitalasset.canton.crypto.DecryptionError]], classified by the wrapped error:
    *     - `KeyStoreError` (local): the private key store failed.
    *     - `UnknownEncryptionKey` (local): the private key is not in the store (or KMS).
    *     - `InvalidEncryptionKey` (local): our own private key is unusable.
    *     - `DecryptionWithWrongKey` (local): the key we selected does not match the entry; only
    *       possible through a local bug.
    *     - `UnsupportedAlgorithmSpec` (public): the entry's algorithm is not allowed by the static
    *       synchronizer parameters.
    *     - `KeyAlgoSpecsMismatch` (public WITH transparency): the entry's algorithm does not match
    *       our key's spec; the other informees fail their re-encryption check for this entry too.
    *     - `FailedToDecrypt` (public WITH transparency): the entry does not decrypt with our
    *       (valid) key.
    *     - `FailedToDeserialize` (public WITH transparency): the entry decrypts to bytes that are
    *       not a valid randomness.
    *     - `InvariantViolation` (public WITH transparency): the KMS rejects an entry whose
    *       ciphertext exceeds the supported size.
    *
    * The public errors can safely be treated as a malformed message (the "with transparency" ones
    * only if transparency checks are enabled), whereas the local ones force the node to crash.
    * TODO(#36417): revisit error classification (e.g. InvariantViolation and KeyAlgoSpecsMismatch
    * can be checked and category moved to public)
    */
  def decryptRandomness[VT <: ViewType](
      snapshot: SynchronizerSnapshotSyncCryptoApi,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
      encrypted: EncryptedViewMessage[VT],
      participantId: ParticipantId,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, RandomnessDecryptionError, SecureRandomness] =
    for {
      /* We first need to check whether the target private encryption key exists and is active in the store; otherwise,
       * we cannot decrypt and should abort. This situation can occur
       * if an encryption key has been added to this participant's topology by another entity with the
       * correct rights to do so, but this participant does not have the corresponding private key in the store.
       */
      encryptionKeys <- EitherT
        .right(
          snapshot.ipsSnapshot.encryptionKeys(participantId)
        )
        .map(_.map(_.id).toSet)
      encryptedRandomnessForParticipant <- encrypted.viewEncryptionKeyRandomness
        .find(e => encryptionKeys.contains(e.encryptedFor))
        .toRight(
          EncryptedViewMessageError.MissingParticipantKey(participantId)
        )
        .toEitherT[FutureUnlessShutdown]
      // TODO(#12911): throw an exception instead of a left for a missing private key in the store
      _ <- snapshot.crypto.cryptoPrivateStore
        .existsDecryptionKey(encryptedRandomnessForParticipant.encryptedFor)
        .leftMap(err => EncryptedViewMessageError.PrivateKeyStoreVerificationError(err))
        .subflatMap {
          Either.cond(
            _,
            (),
            EncryptedViewMessageError.PrivateKeyStoreVerificationError(
              FailedToReadKey(
                encryptedRandomnessForParticipant.encryptedFor,
                "matching private key does not exist",
              )
            ),
          )
        }
      // we get the randomness for the session key from the message or by searching the cache. If this encrypted
      // randomness is in the cache this means that a previous view with the same recipients tree has been
      // received before.
      viewRandomness <-
        // we try to search for the cached session key randomness. If it does not exist
        // (or is disabled) we decrypt and store it
        // the result in the cache. There is no need to sync on this read-write operation because
        // there is no problem if the value gets re-written.
        sessionKeyStore
          .getSessionKeyRandomness(
            snapshot.crypto.privateCrypto,
            encrypted.viewEncryptionScheme.keySizeInBytes,
            encryptedRandomnessForParticipant,
          )
          .leftMap[RandomnessDecryptionError](SyncCryptoDecryptError(_))
    } yield viewRandomness

  private def eitherT[B](value: Either[EncryptedViewMessageError, B])(implicit
      ec: ExecutionContext
  ): EitherT[FutureUnlessShutdown, EncryptedViewMessageError, B] =
    EitherT.fromEither[FutureUnlessShutdown](value)

  def computeRandomnessLength(pureCrypto: CryptoPureApi): Int =
    pureCrypto.defaultSymmetricKeyScheme.keySizeInBytes

  // This method is not defined as a member of EncryptedViewMessage because the covariant parameter VT conflicts
  // with the parameter deserialize.
  private def decryptWithRandomness[VT <: ViewType](
      snapshot: SynchronizerSnapshotSyncCryptoApi,
      encrypted: EncryptedViewMessage[VT],
      viewRandomness: SecureRandomness,
  )(
      deserialize: ByteString => Either[
        DeserializationError,
        VT#View,
      ]
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, EncryptedViewMessageError, MultipleViewTrees[VT#View]] = {

    val pureCrypto = snapshot.pureCrypto
    val randomnessLength = encrypted.viewEncryptionScheme.keySizeInBytes

    for {
      _ <- EitherT.cond[FutureUnlessShutdown](
        viewRandomness.unwrap.size === randomnessLength,
        (),
        EncryptedViewMessageError.WrongRandomnessLength(
          viewRandomness.unwrap.size,
          randomnessLength,
        ),
      )
      viewKey <- eitherT(
        pureCrypto
          .createSymmetricKey(viewRandomness, encrypted.viewEncryptionScheme)
          .leftMap(err =>
            EncryptedViewMessageError
              .SessionKeyCreationError(err)
          )
      )

      maxRequestSize <- EitherT(snapshot.ipsSnapshot.findDynamicSynchronizerParameters())
        .leftMap(error =>
          EncryptedViewMessageError.UnableToGetDynamicSynchronizerParameters(error, snapshot.psid)
        )
        .map(_.parameters.maxRequestSize.value)
      maxBytesToDecompress <-
        if (
          pureCrypto.staticSynchronizerParameters.protocolVersion >= ProtocolVersion.declaredViewDecompressedSize
        )
          EitherT.pure[FutureUnlessShutdown, EncryptedViewMessageError] {
            val declared = encrypted.declaredDecompressedSize
            MaxBytesToDecompress(
              if (declared.unwrap < maxRequestSize.unwrap) declared else maxRequestSize
            )
          }
        else
          EitherT.pure[FutureUnlessShutdown, EncryptedViewMessageError](
            MaxBytesToDecompress(maxRequestSize)
          )

      result <- decryptMultipleViews(
        pureCrypto,
        encrypted,
        viewKey,
        maxBytesToDecompress,
      )(deserialize)

    } yield result
  }

  private def decryptMultipleViews[VT <: ViewType](
      pureCrypto: SynchronizerCryptoPureApi,
      encrypted: EncryptedViewMessage[VT],
      viewKey: SymmetricKey,
      maxBytesToDecompress: MaxBytesToDecompress,
  )(
      deserialize: ByteString => Either[
        DeserializationError,
        VT#View,
      ]
  )(implicit
      ec: ExecutionContext
  ): EitherT[FutureUnlessShutdown, EncryptedViewMessageError, MultipleViewTrees[VT#View]] =
    for {
      decryptedMultiView <- eitherT(
        EncryptedMultipleViews
          .decrypt(
            pureCrypto.staticSynchronizerParameters.protocolVersion,
            pureCrypto,
            viewKey,
            encrypted.encryptedViews.viewTrees,
          )(
            deserialize,
            maxBytesToDecompress = maxBytesToDecompress,
            limits =
              pureCrypto.staticSynchronizerParameters.synchronizerLimits.transactionProtocolLimits,
          )
          .leftMap(EncryptedViewMessageError.SymmetricDecryptError.apply)
      )
      _ <- eitherT(
        Either.cond(
          decryptedMultiView.viewTrees.forall(_.psid === encrypted.psid.opaque),
          (),
          EncryptedViewMessageError.WrongSynchronizerIdsInEncryptedViewMessage(
            encrypted.psid,
            decryptedMultiView.viewTrees.map(_.psid).toSet,
          ),
        )
      )
    } yield decryptedMultiView

  def decryptFor[VT <: ViewType](
      snapshot: SynchronizerSnapshotSyncCryptoApi,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
      encrypted: EncryptedViewMessage[VT],
      participantId: ParticipantId,
      optViewRandomness: Option[SecureRandomness] = None,
  )(
      deserialize: ByteString => Either[
        DeserializationError,
        VT#View,
      ]
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, EncryptedViewMessageError, MultipleViewTrees[VT#View]] =
    for {
      viewRandomness <- optViewRandomness.fold(
        decryptRandomness(
          snapshot,
          sessionKeyStore,
          encrypted,
          participantId,
        )
      )(r => EitherT.pure(r))
      decrypted <- decryptWithRandomness(
        snapshot,
        encrypted,
        viewRandomness,
      )(
        deserialize
      )
    } yield decrypted

  def serializeEncryptedRandomness(
      encryptedRandomness: AsymmetricEncrypted[SecureRandomness]
  ): V30Crypto.AsymmetricEncrypted =
    AsymmetricEncrypted(
      encryptedRandomness.ciphertext,
      encryptedRandomness.encryptionAlgorithmSpec,
      encryptedRandomness.encryptedFor,
    ).toProtoV30

  def deserializeEncryptedRandomness(
      encryptedRandomnessP: V30Crypto.AsymmetricEncrypted
  ): ParsingResult[AsymmetricEncrypted[SecureRandomness]] =
    AsymmetricEncrypted.fromProtoV30(encryptedRandomnessP)

  implicit val encryptedViewMessageCast
      : ProtocolMessageContentCast[EncryptedViewMessage[ViewType]] =
    ProtocolMessageContentCast.create[EncryptedViewMessage[ViewType]](
      "EncryptedViewMessage"
    ) {
      case evm: EncryptedViewMessage[?] => Some(evm)
      case _ => None
    }
}

sealed trait EncryptedViewMessageError
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion {

  override def prettyCompanion: PrettyPrintingCompanion[EncryptedViewMessageError] =
    EncryptedViewMessageError
}

object EncryptedViewMessageError extends PrettyPrintingCompanion[EncryptedViewMessageError] {

  override protected val pretty: Pretty[EncryptedViewMessageError] = adHocPrettyInstance

  /** The errors of [[EncryptedViewMessage.decryptRandomness]]. Each of them says whether the
    * failure is local, and whether it is safe to treat it as a malformed message, i.e., whether all
    * other informees reject the message too.
    */
  sealed trait RandomnessDecryptionError extends EncryptedViewMessageError {
    def isSafeToReject(withTransparencyChecks: Boolean): Boolean
  }

  final case class TransparencyCheckError(
      err: String
  ) extends EncryptedViewMessageError

  final case class UnsupportedEncryptionAlgorithmSpecs(
      unsupportedAlgorithmSpecs: Set[EncryptionAlgorithmSpec],
      allowedSpecs: Set[EncryptionAlgorithmSpec],
  ) extends EncryptedViewMessageError

  final case class ViewHashesLengthMismatch(
      numViewTrees: Int,
      numViewHashes: Int,
  ) extends EncryptedViewMessageError

  final case class ViewHashesMismatch(
      viewTreeHashes: Seq[ViewHash],
      envelopeViewHashes: Seq[ViewHash],
  ) extends EncryptedViewMessageError

  final case class SyncCryptoEncryptError(
      err: SyncCryptoError.SyncCryptoEncryptionError
  ) extends EncryptedViewMessageError

  final case class SessionKeyCreationError(
      err: EncryptionKeyCreationError
  ) extends EncryptedViewMessageError

  final case class MissingParticipantKeyInRandomnessMap(
      participantId: ParticipantId
  ) extends EncryptedViewMessageError

  final case class MissingParticipantKey(
      participantId: ParticipantId
  ) extends RandomnessDecryptionError {
    override def isSafeToReject(withTransparencyChecks: Boolean): Boolean = true
  }

  final case class SyncCryptoDecryptError(
      error: DecryptionError
  ) extends RandomnessDecryptionError {
    override def isSafeToReject(withTransparencyChecks: Boolean): Boolean =
      error match {
        case _: PublicDecryptionError => true
        case _: PublicWithTransparencyDecryptionError => withTransparencyChecks
        case _: LocalDecryptionError => false
      }
  }

  final case class SymmetricDecryptError(
      decryptError: DecryptionError
  ) extends EncryptedViewMessageError

  final case class WrongSynchronizerIdsInEncryptedViewMessage(
      declaredSynchronizerId: PhysicalSynchronizerId,
      containedSynchronizerId: Set[OpaquePhysicalSynchronizerId],
  ) extends EncryptedViewMessageError

  final case class WrongRandomnessLength(
      length: Int,
      expectedLength: Int,
  ) extends EncryptedViewMessageError

  final case class PrivateKeyStoreVerificationError(
      privatekeyStoreError: CryptoPrivateStoreError
  ) extends RandomnessDecryptionError {
    override def isSafeToReject(withTransparencyChecks: Boolean): Boolean = false
  }

  final case class UnableToGetDynamicSynchronizerParameters(
      error: String,
      synchronizerId: PhysicalSynchronizerId,
  ) extends EncryptedViewMessageError

  final case class InvalidContractIdInView(error: String) extends EncryptedViewMessageError

  final case class TooManyViews(error: String) extends EncryptedViewMessageError

}
