// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import cats.Order
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.base.error.{ErrorCategory, ErrorCode, Explanation, Resolution}
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.provider.jce.JcePrivateCrypto
import com.digitalasset.canton.crypto.store.{CryptoPrivateStoreError, CryptoPrivateStoreExtended}
import com.digitalasset.canton.error.{CantonBaseError, CantonErrorGroups}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.metrics.DecryptionMetrics
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{
  CryptoParseAndValidationError,
  DeserializationError,
  DeterministicEncoding,
  ProtoConverter,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.*
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.*
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import slick.jdbc.GetResult

import scala.annotation.nowarn
import scala.concurrent.ExecutionContext

/** Symmetric encryption operations with provided keys. */
trait SymmetricEncryptionOps {

  def defaultSymmetricKeyScheme: SymmetricKeyScheme

  /** Encrypts the bytes of the serialized message using the given symmetric key. Where the message
    * embedded protocol version determines the message serialization.
    */
  def encryptSymmetricWith[M <: HasToByteString](
      message: M,
      symmetricKey: SymmetricKey,
  ): Either[EncryptionError, Encrypted[M]] =
    encryptSymmetricWith(message.toByteString, symmetricKey).map { ciphertext =>
      new Encrypted[M](ciphertext)
    }

  private[crypto] def encryptSymmetricWith(
      data: ByteString,
      symmetricKey: SymmetricKey,
  ): Either[EncryptionError, ByteString]

  /** Decrypts a message encrypted symmetrically. */
  def decryptWith[M](encrypted: Encrypted[M], symmetricKey: SymmetricKey)(
      deserialize: ByteString => Either[DeserializationError, M]
  ): Either[DecryptionError, M]
}

/** Encryption operations that do not require access to a private key store but operates with
  * provided keys.
  */
trait EncryptionOps extends SymmetricEncryptionOps with DecryptionMetricsSupport {

  def encryptionParallelism: PositiveInt

  /** Generates and returns a random symmetric key using the specified scheme. */
  def generateSymmetricKey(
      scheme: SymmetricKeyScheme = defaultSymmetricKeyScheme
  ): Either[EncryptionKeyGenerationError, SymmetricKey]

  /** Creates a symmetric key with the specified scheme for the given randomness. */
  def createSymmetricKey(
      bytes: SecureRandomness,
      scheme: SymmetricKeyScheme = defaultSymmetricKeyScheme,
  ): Either[EncryptionKeyCreationError, SymmetricKey]

  def encryptionAlgorithmSpecs: CryptoScheme[EncryptionAlgorithmSpec]

  /** Encrypts the bytes of the serialized message using the given public key. */
  def encryptWith[M <: HasToByteString](
      message: M,
      publicKey: EncryptionPublicKey,
      encryptionAlgorithmSpec: EncryptionAlgorithmSpec = encryptionAlgorithmSpecs.default,
  ): Either[EncryptionError, AsymmetricEncrypted[M]]

  /** Deterministically encrypts the given bytes using the given public key. This is unsafe for
    * general use, and it's only used to encrypt the decryption key of each view.
    */
  def encryptDeterministicWith[M <: HasToByteString](
      message: M,
      publicKey: EncryptionPublicKey,
      encryptionAlgorithmSpec: EncryptionAlgorithmSpec = encryptionAlgorithmSpecs.default,
  )(implicit traceContext: TraceContext): Either[EncryptionError, AsymmetricEncrypted[M]]

  /** Decrypts a message encrypted asymmetrically. */
  def decryptWith[M](encrypted: AsymmetricEncrypted[M], privateKey: EncryptionPrivateKey)(
      deserialize: ByteString => Either[DeserializationError, M]
  ): Either[DecryptionError, M]

}

/** Encryption operations that require access to stored private keys. */
trait EncryptionPrivateOps extends DecryptionMetricsSupport {

  def encryptionSchemes: EncryptionCryptoSchemes

  /** Generates a new encryption key pair with the given scheme and optional name, stores the
    * private key and returns the public key.
    */
  def generateEncryptionKey(
      keySpec: EncryptionKeySpec = encryptionSchemes.keySpecs.default,
      name: Option[KeyName] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, EncryptionPublicKey]

  /** Decrypts an encrypted message using the referenced private encryption key. Records latency for
    * the decryption operation.
    */
  def decrypt[M](encrypted: AsymmetricEncrypted[M])(
      deserialize: ByteString => Either[DeserializationError, M]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, DecryptionError, M]

}

/** A default implementation with a private key store */
trait EncryptionPrivateStoreOps extends EncryptionPrivateOps {

  implicit val ec: ExecutionContext

  protected def store: CryptoPrivateStoreExtended

  protected val encryptionOps: EncryptionOps

  /** Decrypts an encrypted message using the referenced private encryption key */
  override def decrypt[M](encryptedMessage: AsymmetricEncrypted[M])(
      deserialize: ByteString => Either[DeserializationError, M]
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, DecryptionError, M] =
    store
      .decryptionKey(encryptedMessage.encryptedFor)
      .leftMap(storeError => DecryptionError.KeyStoreError(storeError.show))
      .subflatMap(_.toRight(DecryptionError.UnknownEncryptionKey(encryptedMessage.encryptedFor)))
      .subflatMap(encryptionKey =>
        encryptionOps.decryptWith(encryptedMessage, encryptionKey)(deserialize)
      )

  /** Internal method to generate and return the entire encryption key pair */
  protected[crypto] def generateEncryptionKeypair(keySpec: EncryptionKeySpec)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, EncryptionKeyPair]

  override def generateEncryptionKey(
      keySpec: EncryptionKeySpec = encryptionSchemes.keySpecs.default,
      name: Option[KeyName] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, EncryptionPublicKey] =
    for {
      keypair <- generateEncryptionKeypair(keySpec)
      _ <- store
        .storeDecryptionKey(keypair.privateKey, name)
        .leftMap[EncryptionKeyGenerationError](
          EncryptionKeyGenerationError.EncryptionPrivateStoreError.apply
        )
    } yield keypair.publicKey

}

/** Provides decryption-related metrics. */
trait DecryptionMetricsSupport {
  def decryptionMetrics: DecryptionMetrics
}

/** A tag to denote encrypted data. */
final case class Encrypted[+M] private[crypto] (ciphertext: ByteString)

object Encrypted {

  def fromByteString[M](byteString: ByteString): Encrypted[M] =
    new Encrypted[M](byteString)
}

/** Represents an asymmetric encrypted message.
  *
  * @param ciphertext
  *   the encrypted message
  * @param encryptionAlgorithmSpec
  *   the encryption algorithm specification (e.g. RSA OAEP)
  * @param encryptedFor
  *   the public key of the recipient
  */
final case class AsymmetricEncrypted[+M](
    ciphertext: ByteString,
    encryptionAlgorithmSpec: EncryptionAlgorithmSpec,
    encryptedFor: Fingerprint,
) extends NoCopy
    with HasVersionedWrapper[AsymmetricEncrypted[?]] {
  def encrypted: Encrypted[M] = new Encrypted(ciphertext)

  override protected def companionObj: AsymmetricEncrypted.type = AsymmetricEncrypted

  @VisibleForTesting
  private[canton] def copy[M2](
      ciphertext: ByteString = ciphertext,
      encryptionAlgorithmSpec: EncryptionAlgorithmSpec = encryptionAlgorithmSpec,
      encryptedFor: Fingerprint = encryptedFor,
  ) = new AsymmetricEncrypted[M2](ciphertext, encryptionAlgorithmSpec, encryptedFor)

  def toProtoV30: v30.AsymmetricEncrypted = v30.AsymmetricEncrypted(
    ciphertext,
    encryptionAlgorithmSpec.toProtoEnum,
    fingerprint = encryptedFor.toProtoPrimitive,
  )

  /** Computes a deterministic hash of this asymmetric-encrypted object, binding together:
    *   - the ciphertext,
    *   - the encryption algorithm used, and
    *   - the fingerprint of the key used for encryption (`encryptedFor`).
    */
  private[canton] def computeHash(hashAlgorithm: HashAlgorithm): Hash =
    HashBuilderFromMessageDigest
      .apply(hashAlgorithm, HashPurpose.EncryptedSessionKey)
      .addByteString(ciphertext)
      .addByteString(DeterministicEncoding.encodeInt(encryptionAlgorithmSpec.toProtoEnum.value))
      .addByteString(DeterministicEncoding.encodeString(encryptedFor.toProtoPrimitive))
      .finish()

}

object AsymmetricEncrypted extends HasVersionedMessageCompanion[AsymmetricEncrypted[?]] {
  override val name: String = "AsymmetricEncrypted"

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.AsymmetricEncrypted)(
        fromProtoV30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoV30,
    )
  )

  def fromProtoV30[T](
      pvv: ProtocolVersionValidation,
      encryptedP: v30.AsymmetricEncrypted,
  ): ParsingResult[AsymmetricEncrypted[T]] =
    for {
      fingerprint <- ProtoValidation.validateThen(
        encryptedP.fingerprint,
        "fingerprint",
        pvv,
      )(Fingerprint.fromProtoPrimitive)
      encryptionAlgorithmSpec <- EncryptionAlgorithmSpec.fromProtoEnum(
        encryptedP.encryptionAlgorithmSpec,
        "encryption_algorithm_spec",
      )
      ciphertext <- ProtoValidation.validateLength(
        bytes = encryptedP.ciphertext,
        field = "ciphertext",
        pvv = pvv,
        maxLength = CryptoLimits.MaxAsymmetricCiphertextSizeBytes,
      )
    } yield AsymmetricEncrypted(ciphertext, encryptionAlgorithmSpec, fingerprint)

  // TODO(#37595): Remove backwards-compatibility bridge once downstream callers thread pvv
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  def fromProtoV30[T](encryptedP: v30.AsymmetricEncrypted): ParsingResult[AsymmetricEncrypted[T]] =
    fromProtoV30(ProtocolVersionValidation.NoValidation, encryptedP)
}

/** An encryption key specification. */
sealed trait EncryptionKeySpec
    extends CryptoSpec
    with Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def name: String
  def toProtoEnum: v30.EncryptionKeySpec
  override def prettyCompanion: PrettyPrintingCompanion[EncryptionKeySpec] = EncryptionKeySpec
}

object EncryptionKeySpec extends PrettyPrintingCompanion[EncryptionKeySpec] {

  implicit val encryptionKeySpecOrder: Order[EncryptionKeySpec] =
    Order.by[EncryptionKeySpec, String](_.name)

  /** Elliptic Curve Key from the P-256 curve (aka Secp256r1) as defined in
    * https://doi.org/10.6028/NIST.FIPS.186-4
    */
  case object EcP256 extends EncryptionKeySpec with EcKeySpec {
    override val name: String = "EC-P256"
    override def toProtoEnum: v30.EncryptionKeySpec =
      v30.EncryptionKeySpec.ENCRYPTION_KEY_SPEC_EC_P256
    // Name of the elliptic curve as expected by Java's ECGenParameterSpec (JCA standard name)
    override val jcaCurveName: String = "secp256r1"
    override val experimental: Boolean = false
    override val pqc: Boolean = false
  }

  /** RSA key with 2048 bits */
  case object Rsa2048 extends EncryptionKeySpec {
    override val name: String = "RSA-2048"
    // the key size in bits for RSA2048
    val keySizeInBits: Int = 2048
    override def toProtoEnum: v30.EncryptionKeySpec =
      v30.EncryptionKeySpec.ENCRYPTION_KEY_SPEC_RSA_2048
    override val experimental: Boolean = false
    override val pqc: Boolean = false
  }

  def fromProtoEnum(
      schemeP: v30.EncryptionKeySpec,
      field: String,
  ): ParsingResult[EncryptionKeySpec] =
    schemeP match {
      case v30.EncryptionKeySpec.ENCRYPTION_KEY_SPEC_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.EncryptionKeySpec.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.EncryptionKeySpec.ENCRYPTION_KEY_SPEC_EC_P256 =>
        Right(EncryptionKeySpec.EcP256)
      case v30.EncryptionKeySpec.ENCRYPTION_KEY_SPEC_RSA_2048 =>
        Right(EncryptionKeySpec.Rsa2048)
    }

  /** If keySpec is unspecified, use the old EncryptionKeyScheme from the key */
  def fromProtoEnumWithDefaultScheme(
      keySpecP: v30.EncryptionKeySpec,
      keySchemeP: v30.EncryptionKeyScheme,
  ): ParsingResult[EncryptionKeySpec] =
    EncryptionKeySpec
      .fromProtoEnum(keySpecP, "key_spec")
      .leftFlatMap {
        case ProtoDeserializationError.FieldNotSet(_) =>
          EncryptionKeySpec.fromProtoEnumEncryptionKeyScheme(keySchemeP, "scheme")
        case err => Left(err)
      }

  /** Converts an old EncryptionKeyScheme enum to the new key scheme, ensuring backward
    * compatibility with existing data.
    */
  private def fromProtoEnumEncryptionKeyScheme(
      schemeP: v30.EncryptionKeyScheme,
      field: String,
  ): ParsingResult[EncryptionKeySpec] =
    schemeP match {
      case v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.EncryptionKeyScheme.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_ECIES_P256_HKDF_HMAC_SHA256_AES128GCM =>
        Right(EncryptionKeySpec.EcP256)
      case v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_ECIES_P256_HMAC_SHA256A_ES128CBC =>
        Right(EncryptionKeySpec.EcP256)
      case v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_RSA2048_OAEP_SHA256 =>
        Right(EncryptionKeySpec.Rsa2048)
    }
  override protected val pretty: Pretty[EncryptionKeySpec] = prettyOfString(_.name)
}

/** Algorithm schemes for asymmetric/hybrid encryption. */
sealed trait EncryptionAlgorithmSpec
    extends CryptoSpec
    with Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def name: String
  def supportDeterministicEncryption: Boolean
  def supportedEncryptionKeySpecs: NonEmpty[Set[EncryptionKeySpec]]
  def toProtoEnum: v30.EncryptionAlgorithmSpec

  override def prettyCompanion: PrettyPrintingCompanion[EncryptionAlgorithmSpec] =
    EncryptionAlgorithmSpec
}

object EncryptionAlgorithmSpec extends PrettyPrintingCompanion[EncryptionAlgorithmSpec] {

  implicit val encryptionAlgorithmSpecOrder: Order[EncryptionAlgorithmSpec] =
    Order.by[EncryptionAlgorithmSpec, String](_.name)

  /* This hybrid scheme (https://www.secg.org/sec1-v2.pdf) from JCE/Bouncy Castle is intended to be used to encrypt
   * the key for the view payload data and can be made deterministic (e.g. using the hash(message ++ public key)
   * as our source of randomness). This way, every recipient of the view message can check that every other recipient
   * can decrypt it (i.e. transparency).
   */
  case object EciesHkdfHmacSha256Aes128Cbc extends EncryptionAlgorithmSpec {
    override val name: String = "ECIES_HMAC256_AES128-CBC"
    override val supportDeterministicEncryption: Boolean = true
    override val supportedEncryptionKeySpecs: NonEmpty[Set[EncryptionKeySpec]] =
      NonEmpty.mk(Set, EncryptionKeySpec.EcP256)
    override def toProtoEnum: v30.EncryptionAlgorithmSpec =
      v30.EncryptionAlgorithmSpec.ENCRYPTION_ALGORITHM_SPEC_ECIES_HKDF_HMAC_SHA256_AES128CBC
    override val experimental: Boolean = false
    override val pqc: Boolean = false
  }

  /* This public encryption scheme (https://datatracker.ietf.org/doc/html/rfc8017#section-7.1) is
   * intended to be used to encrypt the key for the view payload data. It can also be made deterministic
   * (see details above). It was chosen because it is supported by most Key Management Service (KMS) providers
   * (e.g. AWS KMS, GCP KMS).
   */
  case object RsaOaepSha256 extends EncryptionAlgorithmSpec {
    override val name: String = "RSA-OAEP-SHA256"
    override val supportDeterministicEncryption: Boolean = true
    override val supportedEncryptionKeySpecs: NonEmpty[Set[EncryptionKeySpec]] =
      NonEmpty.mk(Set, EncryptionKeySpec.Rsa2048)
    override def toProtoEnum: v30.EncryptionAlgorithmSpec =
      v30.EncryptionAlgorithmSpec.ENCRYPTION_ALGORITHM_SPEC_RSA_OAEP_SHA256
    override val experimental: Boolean = false
    override val pqc: Boolean = false
  }

  def fromProtoEnum(
      schemeP: v30.EncryptionAlgorithmSpec,
      field: String,
  ): ParsingResult[EncryptionAlgorithmSpec] =
    schemeP match {
      case v30.EncryptionAlgorithmSpec.ENCRYPTION_ALGORITHM_SPEC_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.EncryptionAlgorithmSpec.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.EncryptionAlgorithmSpec.ENCRYPTION_ALGORITHM_SPEC_ECIES_HKDF_HMAC_SHA256_AES128CBC =>
        Right(EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc)
      case v30.EncryptionAlgorithmSpec.ENCRYPTION_ALGORITHM_SPEC_RSA_OAEP_SHA256 =>
        Right(EncryptionAlgorithmSpec.RsaOaepSha256)
    }
  override protected val pretty: Pretty[EncryptionAlgorithmSpec] = prettyOfString(_.name)
}

/** Required encryption algorithms and keys for asymmetric/hybrid encryption to be listed in the
  * synchronizer.
  *
  * @param algorithms
  *   list of required encryption algorithm specifications
  * @param keys
  *   list of required encryption key specifications
  */
final case class RequiredEncryptionSpecs(
    algorithms: NonEmpty[Set[EncryptionAlgorithmSpec]],
    keys: NonEmpty[Set[EncryptionKeySpec]],
) extends Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def toProtoV30: v30.RequiredEncryptionSpecs =
    v30.RequiredEncryptionSpecs(
      algorithms.forgetNE.map(_.toProtoEnum).toSeq,
      keys.forgetNE.map(_.toProtoEnum).toSeq,
    )

  override def prettyCompanion: PrettyPrintingCompanion[RequiredEncryptionSpecs] =
    RequiredEncryptionSpecs
}

object RequiredEncryptionSpecs extends PrettyPrintingCompanion[RequiredEncryptionSpecs] {
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      requiredEncryptionSpecsP: v30.RequiredEncryptionSpecs,
  ): ParsingResult[RequiredEncryptionSpecs] =
    for {
      keySpecs <- ProtoValidation
        .validateLengthThen(
          requiredEncryptionSpecsP.keys,
          "keys",
          pvv,
          ProtoValidation.MaxCollectionSize,
        )(EncryptionKeySpec.fromProtoEnum)
      algorithmSpecs <- ProtoValidation
        .validateLengthThen(
          requiredEncryptionSpecsP.algorithms,
          "algorithms",
          pvv,
          ProtoValidation.MaxCollectionSize,
        )(EncryptionAlgorithmSpec.fromProtoEnum)
      keySpecsNE <- NonEmpty
        .from(keySpecs.toSet)
        .toRight(
          ProtoDeserializationError.InvariantViolation(
            "keys",
            "no required encryption key specification",
          )
        )
      algorithmSpecsNE <- NonEmpty
        .from(algorithmSpecs.toSet)
        .toRight(
          ProtoDeserializationError.InvariantViolation(
            "algorithms",
            "no required encryption algorithm specification",
          )
        )
    } yield RequiredEncryptionSpecs(algorithmSpecsNE, keySpecsNE)

  override protected val pretty: Pretty[RequiredEncryptionSpecs] = prettyOfClass(
    param("algorithms", _.algorithms),
    param("keys", _.keys),
  )
}

/** Key schemes for symmetric encryption. */
sealed trait SymmetricKeyScheme
    extends CryptoSpec
    with Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def name: String
  def toProtoEnum: v30.SymmetricKeyScheme
  def keySizeInBytes: Int

  override def prettyCompanion: PrettyPrintingCompanion[SymmetricKeyScheme] = SymmetricKeyScheme
}

object SymmetricKeyScheme extends PrettyPrintingCompanion[SymmetricKeyScheme] {

  implicit val symmetricKeySchemeOrder: Order[SymmetricKeyScheme] =
    Order.by[SymmetricKeyScheme, String](_.name)

  /** AES with 128bit key in GCM */
  case object Aes128Gcm extends SymmetricKeyScheme {
    override def name: String = "AES128-GCM"
    override def toProtoEnum: v30.SymmetricKeyScheme =
      v30.SymmetricKeyScheme.SYMMETRIC_KEY_SCHEME_AES128GCM
    override def keySizeInBytes: Int = 16
    override def experimental: Boolean = false
    override def pqc: Boolean = false
  }

  def fromProtoEnum(
      schemeP: v30.SymmetricKeyScheme,
      field: String,
  ): ParsingResult[SymmetricKeyScheme] =
    schemeP match {
      case v30.SymmetricKeyScheme.SYMMETRIC_KEY_SCHEME_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.SymmetricKeyScheme.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.SymmetricKeyScheme.SYMMETRIC_KEY_SCHEME_AES128GCM =>
        Right(SymmetricKeyScheme.Aes128Gcm)
    }

  override protected val pretty: Pretty[SymmetricKeyScheme] = prettyOfString(_.name)
}

final case class SymmetricKey private (
    format: CryptoKeyFormat,
    protected[crypto] val key: ByteString,
    scheme: SymmetricKeyScheme,
) extends CryptoKey
    with HasVersionedWrapper[SymmetricKey] {
  override protected def companionObj: SymmetricKey.type = SymmetricKey

  protected def validated: Either[EncryptionKeyCreationError, this.type] =
    CryptoKeyValidation
      .validateSymmetricKey(
        this,
        errMsg => EncryptionKeyCreationError.KeyParseAndValidateError(errMsg),
      )
      .map(_ => this)

  def toProtoV30: v30.SymmetricKey =
    v30.SymmetricKey(format = format.toProtoEnum, key = key, scheme = scheme.toProtoEnum)
}

object SymmetricKey extends HasVersionedMessageCompanion[SymmetricKey] {
  override val name: String = "SymmetricKey"

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.SymmetricKey)(
        fromProtoV30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoV30,
    )
  )

  def create(
      format: CryptoKeyFormat,
      key: ByteString,
      keyScheme: SymmetricKeyScheme,
  ): Either[EncryptionKeyCreationError, SymmetricKey] =
    SymmetricKey(format, key, keyScheme).validated

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      keyP: v30.SymmetricKey,
  ): ParsingResult[SymmetricKey] =
    for {
      format <- CryptoKeyFormat.fromProtoEnum(keyP.format, "format")
      scheme <- SymmetricKeyScheme.fromProtoEnum(keyP.scheme, "scheme")
      keyBytes <- ProtoValidation.validateLength(
        bytes = keyP.key,
        field = "key",
        pvv = pvv,
        maxLength = CryptoLimits.MaxSymmetricKeySizeBytes,
      )
      key <- SymmetricKey
        .create(format, keyBytes, scheme)
        .leftMap(err =>
          ProtoDeserializationError.CryptoDeserializationError(
            CryptoParseAndValidationError(err.show)
          )
        )
    } yield key

  // TODO(#37595): Remove backwards-compatibility bridge once downstream callers thread pvv
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  def fromProtoV30(keyP: v30.SymmetricKey): ParsingResult[SymmetricKey] =
    fromProtoV30(ProtocolVersionValidation.NoValidation, keyP)
}

final case class EncryptionKeyPair private (
    publicKey: EncryptionPublicKey,
    privateKey: EncryptionPrivateKey,
) extends CryptoKeyPair[EncryptionPublicKey, EncryptionPrivateKey] {

  require(
    publicKey.keySpec === privateKey.keySpec,
    s"Public [${publicKey.keySpec}] and private[${privateKey.keySpec}] key must have the same key spec",
  )

  def toProtoV30: v30.EncryptionKeyPair =
    v30.EncryptionKeyPair(Some(privateKey.toProtoV30))

  protected def toProtoCryptoKeyPairPairV30: Either[String, v30.CryptoKeyPair.Pair] =
    v30.CryptoKeyPair.Pair.EncryptionKeyPair(toProtoV30).asRight
}

object EncryptionKeyPair {

  private[crypto] def create(
      publicFormat: CryptoKeyFormat,
      publicKeyBytes: ByteString,
      privateFormat: CryptoKeyFormat,
      privateKeyBytes: ByteString,
      keySpec: EncryptionKeySpec,
  ): Either[EncryptionKeyCreationError, EncryptionKeyPair] =
    for {
      publicKey <- EncryptionPublicKey
        .create(publicFormat, publicKeyBytes, keySpec)
      privateKey <- EncryptionPrivateKey
        .create(publicKey.id, privateFormat, privateKeyBytes, keySpec)
    } yield EncryptionKeyPair.create(publicKey, privateKey)

  def create(
      privateKey: EncryptionPrivateKey
  ): Either[EncryptionKeyCreationError, EncryptionKeyPair] =
    JcePrivateCrypto
      .derivePublicKey(privateKey)
      .leftMap(EncryptionKeyCreationError.DerivePublicKeyError.apply)
      .flatMap {
        case publicKey: EncryptionPublicKey =>
          // The ID in the private key might not match the ID of the derived public key,
          // so we regenerate the private key with the correct ID. This can only happen if a malicious operator
          // tampers with the imported private key and assigns it an incorrect ID.
          EncryptionPrivateKey
            .create(publicKey.id, privateKey.format, privateKey.key, privateKey.keySpec)
            .map(EncryptionKeyPair.create(publicKey, _))
        case _ =>
          Left(
            EncryptionKeyCreationError.DerivePublicKeyError(
              "Expected an encryption public key but got a signing public key"
            )
          )
      }

  def create(
      publicKey: EncryptionPublicKey,
      privateKey: EncryptionPrivateKey,
  ): EncryptionKeyPair = EncryptionKeyPair(publicKey, privateKey)

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      encryptionKeyPairP: v30.EncryptionKeyPair,
  ): ParsingResult[EncryptionKeyPair] =
    // No separate key-pair length check is needed here: `v30.EncryptionKeyPair` only wraps
    // `private_key` (validated in `EncryptionPrivateKey.fromProtoV30`), the public key is derived
    // directly from it, and outer versioned-envelope bytes are bounded in `CryptoKeyPair.fromByteString`.
    for {
      privateKey <- ProtoConverter.parseRequired(
        EncryptionPrivateKey.fromProtoV30(pvv, _),
        "private_key",
        encryptionKeyPairP.privateKey,
      )
      keyPair <- EncryptionKeyPair
        .create(privateKey)
        .leftMap(err => ProtoDeserializationError.CryptoParseAndValidationError(err.toString))
    } yield keyPair
}

final case class EncryptionPublicKey private (
    format: CryptoKeyFormat,
    protected[crypto] val key: ByteString,
    keySpec: EncryptionKeySpec,
)(
    override val migrated: Boolean = false
) extends PublicKey
    with PrettyPrintingFromCompanion
    with HasVersionedWrapper[EncryptionPublicKey] {

  override type K = EncryptionPublicKey

  override protected def companionObj: EncryptionPublicKey.type = EncryptionPublicKey

  protected override val dataForFingerprintO: Option[ByteString] = None

  protected def validated: Either[EncryptionKeyCreationError.KeyParseAndValidateError, this.type] =
    CryptoKeyValidation
      .parseAndValidatePublicKey(
        this,
        errMsg => EncryptionKeyCreationError.KeyParseAndValidateError(errMsg),
      )
      .map(_ => this)

  val purpose: KeyPurpose = KeyPurpose.Encryption

  override def toByteStringE(version: ProtocolVersion): Either[String, ByteString] =
    toByteString(version).asRight

  def toProtoV30: v30.EncryptionPublicKey =
    v30.EncryptionPublicKey(
      format = format.toProtoEnum,
      publicKey = key,
      // we no longer use this field so we set this scheme as unspecified
      scheme = v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_UNSPECIFIED,
      keySpec = keySpec.toProtoEnum,
    )

  override protected def toProtoPublicKeyKeyV30: Either[String, v30.PublicKey.Key] =
    v30.PublicKey.Key.EncryptionPublicKey(toProtoV30).asRight

  override def prettyCompanion: PrettyPrintingCompanion[EncryptionPublicKey] = EncryptionPublicKey

  @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
  private def migrate(): Option[EncryptionPublicKey] =
    (keySpec, format) match {
      case (EncryptionKeySpec.EcP256, CryptoKeyFormat.Der) |
          (EncryptionKeySpec.Rsa2048, CryptoKeyFormat.Der) =>
        Some(EncryptionPublicKey(CryptoKeyFormat.DerX509Spki, key, keySpec)(migrated = true))

      case _ => None
    }

  @VisibleForTesting
  @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
  override private[canton] def reverseMigrate(): Option[K] =
    (keySpec, format) match {
      case (EncryptionKeySpec.EcP256, CryptoKeyFormat.DerX509Spki) |
          (EncryptionKeySpec.Rsa2048, CryptoKeyFormat.DerX509Spki) =>
        Some(
          EncryptionPublicKey(CryptoKeyFormat.Der, key, keySpec)()
        )

      case _ => None
    }

  @VisibleForTesting
  private[crypto] def replaceFormat(format: CryptoKeyFormat): EncryptionPublicKey =
    this.copy(format = format)(migrated)

  @VisibleForTesting
  private[crypto] def replaceKeySpec(keySpec: EncryptionKeySpec): EncryptionPublicKey =
    this.copy(keySpec = keySpec)(migrated)
}

object EncryptionPublicKey
    extends HasVersionedMessageCompanion[EncryptionPublicKey]
    with HasVersionedMessageCompanionDbHelpers[EncryptionPublicKey]
    with PrettyPrintingCompanion[EncryptionPublicKey] {
  override def name: String = "encryption public key"

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.EncryptionPublicKey)(
        fromProtoV30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoV30,
    )
  )

  override protected val pretty: Pretty[EncryptionPublicKey] =
    prettyOfClass(param("id", _.id), param("format", _.format), param("keySpec", _.keySpec))

  /** Creates a [[EncryptionPublicKey]] from the given parameters. Performs validations on usage and
    * format. If the [[EncryptionKeySpec]] is EC-based, it also validates that the public key lies
    * on the expected curve.
    */
  private[crypto] def create(
      format: CryptoKeyFormat,
      key: ByteString,
      keySpec: EncryptionKeySpec,
  ): Either[EncryptionKeyCreationError, EncryptionPublicKey] = {
    val keyBeforeMigration = EncryptionPublicKey(format, key, keySpec)()
    val keyAfterMigration = keyBeforeMigration.migrate().getOrElse(keyBeforeMigration)

    keyAfterMigration.validated
  }

  @nowarn("cat=deprecation")
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      publicKeyP: v30.EncryptionPublicKey,
  ): ParsingResult[EncryptionPublicKey] =
    for {
      format <- CryptoKeyFormat.fromProtoEnum(publicKeyP.format, "format")
      keySpec <- EncryptionKeySpec.fromProtoEnumWithDefaultScheme(
        publicKeyP.keySpec,
        publicKeyP.scheme,
      )
      keyBytes <- ProtoValidation.validateLength(
        bytes = publicKeyP.publicKey,
        field = "public_key",
        pvv = pvv,
        maxLength = CryptoLimits.MaxEncryptionPublicKeySizeBytes,
      )
      encryptionPublicKey <- EncryptionPublicKey
        .create(
          format,
          keyBytes,
          keySpec,
        )
        .leftMap(err =>
          ProtoDeserializationError.CryptoDeserializationError(
            CryptoParseAndValidationError(err.show)
          )
        )
      _ <- PublicKey.validateCurve(pvv, encryptionPublicKey)
    } yield encryptionPublicKey
}

final case class EncryptionPublicKeyWithName(
    override val publicKey: EncryptionPublicKey,
    override val name: Option[KeyName],
) extends PublicKeyWithName
    with PrettyPrintingFromCompanion {

  type PK = EncryptionPublicKey

  override val id: Fingerprint = publicKey.id

  override def prettyCompanion: PrettyPrintingCompanion[EncryptionPublicKeyWithName] =
    EncryptionPublicKeyWithName
}

object EncryptionPublicKeyWithName extends PrettyPrintingCompanion[EncryptionPublicKeyWithName] {
  override protected val pretty: Pretty[EncryptionPublicKeyWithName] =
    prettyOfClass(param("publicKey", _.publicKey), param("name", _.name))

  implicit def getResultEncryptionPublicKeyWithName(implicit
      getResultByteArray: GetResult[Array[Byte]]
  ): GetResult[EncryptionPublicKeyWithName] =
    GetResult { r =>
      EncryptionPublicKeyWithName(r.<<, r.<<)
    }
}

final case class EncryptionPrivateKey private (
    id: Fingerprint,
    format: CryptoKeyFormat,
    protected[crypto] val key: ByteString,
    keySpec: EncryptionKeySpec,
)(
    override val migrated: Boolean = false
) extends PrivateKey
    with HasVersionedWrapper[EncryptionPrivateKey] {

  override type K = EncryptionPrivateKey

  override protected def companionObj: EncryptionPrivateKey.type = EncryptionPrivateKey

  override def purpose: KeyPurpose = KeyPurpose.Encryption

  protected def validated: Either[EncryptionKeyCreationError.KeyParseAndValidateError, this.type] =
    CryptoKeyValidation
      .parseAndValidatePrivateKey(
        this,
        errMsg => EncryptionKeyCreationError.KeyParseAndValidateError(errMsg),
      )
      .map(_ => this)

  override def toByteStringE(version: ProtocolVersion): Either[String, ByteString] =
    toByteString(version).asRight

  def toProtoV30: v30.EncryptionPrivateKey =
    v30.EncryptionPrivateKey(
      id = id.toProtoPrimitive,
      format = format.toProtoEnum,
      privateKey = key,
      // we no longer use this field so we set this scheme as unspecified
      scheme = v30.EncryptionKeyScheme.ENCRYPTION_KEY_SCHEME_UNSPECIFIED,
      keySpec = keySpec.toProtoEnum,
    )

  override protected def toProtoPrivateKeyKeyV30: Either[String, v30.PrivateKey.Key] =
    v30.PrivateKey.Key.EncryptionPrivateKey(toProtoV30).asRight

  @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
  private def migrate(): Option[EncryptionPrivateKey] =
    (keySpec, format) match {
      case (EncryptionKeySpec.EcP256, CryptoKeyFormat.Der) |
          (EncryptionKeySpec.Rsa2048, CryptoKeyFormat.Der) =>
        Some(EncryptionPrivateKey(id, CryptoKeyFormat.DerPkcs8Pki, key, keySpec)(migrated = true))

      case _ => None
    }

  @VisibleForTesting
  @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
  override private[canton] def reverseMigrate(): Option[K] =
    (keySpec, format) match {
      case (EncryptionKeySpec.EcP256, CryptoKeyFormat.DerPkcs8Pki) |
          (EncryptionKeySpec.Rsa2048, CryptoKeyFormat.DerPkcs8Pki) =>
        Some(
          EncryptionPrivateKey(id, CryptoKeyFormat.Der, key, keySpec)()
        )

      case _ => None
    }

  @VisibleForTesting
  private[crypto] def replaceFormat(format: CryptoKeyFormat): EncryptionPrivateKey =
    EncryptionPrivateKey(this.id, format, this.key, this.keySpec)(migrated)

}

object EncryptionPrivateKey extends HasVersionedMessageCompanion[EncryptionPrivateKey] {

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.EncryptionPrivateKey)(
        fromProtoV30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoV30,
    )
  )

  override def name: String = "encryption private key"

  private[crypto] def create(
      id: Fingerprint,
      format: CryptoKeyFormat,
      key: ByteString,
      keySpec: EncryptionKeySpec,
  ): Either[EncryptionKeyCreationError, EncryptionPrivateKey] = {
    val keyBeforeMigration = EncryptionPrivateKey(id, format, key, keySpec)()
    val keyAfterMigration = keyBeforeMigration.migrate().getOrElse(keyBeforeMigration)
    keyAfterMigration.validated
  }

  @nowarn("cat=deprecation")
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      privateKeyP: v30.EncryptionPrivateKey,
  ): ParsingResult[EncryptionPrivateKey] =
    for {
      id <- ProtoValidation.validateThen(
        privateKeyP.id,
        "id",
        pvv,
      )(Fingerprint.fromProtoPrimitive)
      format <- CryptoKeyFormat.fromProtoEnum(privateKeyP.format, "format")
      keySpec <- EncryptionKeySpec.fromProtoEnumWithDefaultScheme(
        privateKeyP.keySpec,
        privateKeyP.scheme,
      )
      keyBytes <- ProtoValidation.validateLength(
        bytes = privateKeyP.privateKey,
        field = "private_key",
        pvv = pvv,
        maxLength = CryptoLimits.MaxEncryptionPrivateKeySizeBytes,
      )
      epk <- EncryptionPrivateKey
        .create(id, format, keyBytes, keySpec)
        .leftMap(err =>
          ProtoDeserializationError.CryptoDeserializationError(
            CryptoParseAndValidationError(err.show)
          )
        )
    } yield epk
}

sealed trait EncryptionError extends Product with Serializable with PrettyPrintingFromCompanion
object EncryptionError {
  final case class UnsupportedAlgorithmSpec(
      algorithmSpec: EncryptionAlgorithmSpec,
      supportedAlgorithmSpec: Set[EncryptionAlgorithmSpec],
  ) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedAlgorithmSpec] =
      UnsupportedAlgorithmSpec
  }
  object UnsupportedAlgorithmSpec extends PrettyPrintingCompanion[UnsupportedAlgorithmSpec] {
    override protected val pretty: Pretty[UnsupportedAlgorithmSpec] = prettyOfClass(
      param("algorithmSpec", _.algorithmSpec),
      param("supportedAlgorithmSpec", _.supportedAlgorithmSpec),
    )
  }
  final case class UnsupportedKeyFormat(
      keyFormat: CryptoKeyFormat,
      supportedKeyFormats: Set[CryptoKeyFormat],
  ) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedKeyFormat] =
      UnsupportedKeyFormat
  }
  object UnsupportedKeyFormat extends PrettyPrintingCompanion[UnsupportedKeyFormat] {
    override protected val pretty: Pretty[UnsupportedKeyFormat] = prettyOfClass(
      param("format", _.keyFormat),
      param("supportedKeyFormats", _.supportedKeyFormats),
    )
  }
  final case class UnsupportedSchemeForDeterministicEncryption(error: String)
      extends EncryptionError {
    override def prettyCompanion
        : PrettyPrintingCompanion[UnsupportedSchemeForDeterministicEncryption] =
      UnsupportedSchemeForDeterministicEncryption
  }
  object UnsupportedSchemeForDeterministicEncryption
      extends PrettyPrintingCompanion[UnsupportedSchemeForDeterministicEncryption] {
    override protected val pretty: Pretty[UnsupportedSchemeForDeterministicEncryption] =
      prettyOfClass(
        unnamedParam(_.error.unquoted)
      )

  }
  final case class NoMatchingAlgorithmSpec(message: String) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[NoMatchingAlgorithmSpec] =
      NoMatchingAlgorithmSpec
  }
  object NoMatchingAlgorithmSpec extends PrettyPrintingCompanion[NoMatchingAlgorithmSpec] {
    override protected val pretty: Pretty[NoMatchingAlgorithmSpec] = prettyOfClass(
      unnamedParam(_.message.unquoted)
    )
  }
  final case class FailedToEncrypt(error: String) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[FailedToEncrypt] = FailedToEncrypt
  }
  object FailedToEncrypt extends PrettyPrintingCompanion[FailedToEncrypt] {
    override protected val pretty: Pretty[FailedToEncrypt] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class InvalidSymmetricKey(error: String) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidSymmetricKey] = InvalidSymmetricKey
  }
  object InvalidSymmetricKey extends PrettyPrintingCompanion[InvalidSymmetricKey] {
    override protected val pretty: Pretty[InvalidSymmetricKey] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class InvalidEncryptionKey(error: String) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidEncryptionKey] =
      InvalidEncryptionKey
  }
  object InvalidEncryptionKey extends PrettyPrintingCompanion[InvalidEncryptionKey] {
    override protected val pretty: Pretty[InvalidEncryptionKey] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  @Explanation(
    """This error means that the view size has exceeded the configured value for its size."""
  )
  @Resolution(
    """Reduce the size of the payloads or increase the max request size in the dynamic synchronizer parameters."""
  )
  final case class MaxViewSizeExceeded(
      viewSizeBytes: Int,
      maxRequestSizeBytes: NonNegativeInt,
  ) extends EncryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[MaxViewSizeExceeded] = MaxViewSizeExceeded
  }
  object MaxViewSizeExceeded extends PrettyPrintingCompanion[MaxViewSizeExceeded] {
    override protected val pretty: Pretty[MaxViewSizeExceeded] = prettyOfClass(
      param("view size (bytes)", _.viewSizeBytes),
      param("max request size configured (bytes)", _.maxRequestSizeBytes),
    )
  }
}

sealed trait DecryptionError extends Product with Serializable with PrettyPrintingFromCompanion {

  /** Whether the failure may depend on the local node (private keys, key store); other nodes may
    * then get a different outcome for the same ciphertext. `false` means the outcome is determined
    * by the ciphertext alone.
    */
  def isLocalFailure: Boolean
}

/** The failure depends on the local node (keys, key store, KMS outage): other nodes may get a
  * different outcome for the same ciphertext, so it is never safe to reject the message.
  */
sealed trait LocalDecryptionError extends DecryptionError {
  final override def isLocalFailure: Boolean = true
}

/** The failure is determined by the ciphertext alone, but other informees only detect it through
  * the transparency checks (e.g., by re-encrypting the randomness and comparing it to the entry).
  * It is safe to reject the message only if transparency checks are enabled.
  */
sealed trait PublicWithTransparencyDecryptionError extends DecryptionError {
  final override def isLocalFailure: Boolean = false
}

/** The failure is determined by the ciphertext and the static synchronizer parameters: every
  * informee rejects the message on its own, so it is safe to reject even without transparency
  * checks.
  */
sealed trait PublicDecryptionError extends DecryptionError {
  final override def isLocalFailure: Boolean = false
}

object DecryptionError {
  final case class UnsupportedAlgorithmSpec(
      algorithmSpec: EncryptionAlgorithmSpec,
      supportedAlgorithmSpecs: Set[EncryptionAlgorithmSpec],
  ) extends PublicDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedAlgorithmSpec] =
      UnsupportedAlgorithmSpec
  }
  object UnsupportedAlgorithmSpec extends PrettyPrintingCompanion[UnsupportedAlgorithmSpec] {
    override protected val pretty: Pretty[UnsupportedAlgorithmSpec] = prettyOfClass(
      param("algorithmSpec", _.algorithmSpec),
      param("supportedAlgorithmSpecs", _.supportedAlgorithmSpecs),
    )
  }
  final case class KeyAlgoSpecsMismatch(
      encryptionKeySpec: EncryptionKeySpec,
      algorithmSpec: EncryptionAlgorithmSpec,
      supportedKeySpecsByAlgo: Set[EncryptionKeySpec],
  ) extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[KeyAlgoSpecsMismatch] =
      KeyAlgoSpecsMismatch
  }
  object KeyAlgoSpecsMismatch extends PrettyPrintingCompanion[KeyAlgoSpecsMismatch] {
    override protected val pretty: Pretty[KeyAlgoSpecsMismatch] = prettyOfClass(
      param("encryptionKeySpec", _.encryptionKeySpec),
      param("algorithmSpec", _.algorithmSpec),
      param("supportedKeySpecsByAlgo", _.supportedKeySpecsByAlgo),
    )
  }
  final case class UnsupportedKeySpec(
      encryptionKeySpec: EncryptionKeySpec,
      supportedKeySpecs: Set[EncryptionKeySpec],
  ) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedKeySpec] = UnsupportedKeySpec
  }
  object UnsupportedKeySpec extends PrettyPrintingCompanion[UnsupportedKeySpec] {
    override protected val pretty: Pretty[UnsupportedKeySpec] = prettyOfClass(
      param("encryptionKeySpec", _.encryptionKeySpec),
      param("supportedKeySpecs", _.supportedKeySpecs),
    )
  }
  final case class UnsupportedKeyFormat(
      keyFormat: CryptoKeyFormat,
      supportedKeyFormats: Set[CryptoKeyFormat],
  ) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedKeyFormat] =
      UnsupportedKeyFormat
  }
  object UnsupportedKeyFormat extends PrettyPrintingCompanion[UnsupportedKeyFormat] {
    override protected val pretty: Pretty[UnsupportedKeyFormat] = prettyOfClass(
      param("format", _.keyFormat),
      param("supportedKeyFormats", _.supportedKeyFormats),
    )
  }
  final case class UnsupportedSymmetricKeySpec(
      symmetricKeySpec: SymmetricKeyScheme,
      supportedKeySpecs: Set[SymmetricKeyScheme],
  ) extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedSymmetricKeySpec] =
      UnsupportedSymmetricKeySpec
  }
  object UnsupportedSymmetricKeySpec extends PrettyPrintingCompanion[UnsupportedSymmetricKeySpec] {
    override protected val pretty: Pretty[UnsupportedSymmetricKeySpec] = prettyOfClass(
      param("symmetricKeySpec", _.symmetricKeySpec),
      param("supportedKeySpecs", _.supportedKeySpecs),
    )
  }
  final case class FailedToDecrypt(error: String) extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[FailedToDecrypt] = FailedToDecrypt
  }
  object FailedToDecrypt extends PrettyPrintingCompanion[FailedToDecrypt] {
    override protected val pretty: Pretty[FailedToDecrypt] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class InvalidSymmetricKey(error: String)
      extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidSymmetricKey] = InvalidSymmetricKey
  }
  object InvalidSymmetricKey extends PrettyPrintingCompanion[InvalidSymmetricKey] {
    override protected val pretty: Pretty[InvalidSymmetricKey] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class InvariantViolation(error: String) extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[InvariantViolation] = InvariantViolation
  }
  object InvariantViolation extends PrettyPrintingCompanion[InvariantViolation] {
    override protected val pretty: Pretty[InvariantViolation] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class InvalidEncryptionKey(error: String) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidEncryptionKey] =
      InvalidEncryptionKey
  }
  object InvalidEncryptionKey extends PrettyPrintingCompanion[InvalidEncryptionKey] {
    override protected val pretty: Pretty[InvalidEncryptionKey] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class UnknownEncryptionKey(keyId: Fingerprint) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[UnknownEncryptionKey] =
      UnknownEncryptionKey
  }
  object UnknownEncryptionKey extends PrettyPrintingCompanion[UnknownEncryptionKey] {
    override protected val pretty: Pretty[UnknownEncryptionKey] = prettyOfClass(
      param("keyId", _.keyId)
    )
  }
  final case class DecryptionWithWrongKey(error: String) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[DecryptionWithWrongKey] =
      DecryptionWithWrongKey
  }
  object DecryptionWithWrongKey extends PrettyPrintingCompanion[DecryptionWithWrongKey] {
    override protected val pretty: Pretty[DecryptionWithWrongKey] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class FailedToDeserialize(error: DeserializationError)
      extends PublicWithTransparencyDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[FailedToDeserialize] = FailedToDeserialize
  }
  object FailedToDeserialize extends PrettyPrintingCompanion[FailedToDeserialize] {
    override protected val pretty: Pretty[FailedToDeserialize] = prettyOfClass(
      unnamedParam(_.error)
    )
  }

  /** The KMS failed to decrypt, e.g., because of an outage, throttling, missing permissions, or a
    * misconfiguration. If the KMS positively reports that the ciphertext is invalid, the error is a
    * [[FailedToDecrypt]] instead.
    */
  final case class KmsFailure(error: String) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[KmsFailure] = KmsFailure
  }
  object KmsFailure extends PrettyPrintingCompanion[KmsFailure] {
    override protected val pretty: Pretty[KmsFailure] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class KeyStoreError(error: String) extends LocalDecryptionError {
    override def prettyCompanion: PrettyPrintingCompanion[KeyStoreError] = KeyStoreError
  }
  object KeyStoreError extends PrettyPrintingCompanion[KeyStoreError] {
    override protected val pretty: Pretty[KeyStoreError] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
}

/** Errors that happen when generating new encryption keys.
  *
  * This means creating key material from scratch. Different from errors that happen when creating
  * keys from existing key material.
  */
sealed trait EncryptionKeyGenerationError
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion
object EncryptionKeyGenerationError extends CantonErrorGroups.CommandErrorGroup {

  @Explanation("This error indicates that an encryption key could not be created.")
  @Resolution("Inspect the error details")
  object ErrorCode
      extends ErrorCode(
        id = "ENCRYPTION_KEY_GENERATION_ERROR",
        ErrorCategory.InvalidIndependentOfSystemState,
      ) {
    final case class Wrap(reason: EncryptionKeyGenerationError)
        extends CantonBaseError.Impl(cause = "Unable to create encryption key")
  }

  final case class GeneralError(error: Exception) extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[GeneralError] = GeneralError
  }
  object GeneralError extends PrettyPrintingCompanion[GeneralError] {
    override protected val pretty: Pretty[GeneralError] = prettyOfClass(unnamedParam(_.error))
  }

  final case class GeneralKmsError(error: String) extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[GeneralKmsError] = GeneralKmsError
  }
  object GeneralKmsError extends PrettyPrintingCompanion[GeneralKmsError] {
    override protected val pretty: Pretty[GeneralKmsError] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }

  final case class KeyCreationError(error: EncryptionKeyCreationError)
      extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[KeyCreationError] = KeyCreationError
  }
  object KeyCreationError extends PrettyPrintingCompanion[KeyCreationError] {
    override protected val pretty: Pretty[KeyCreationError] = prettyOfParam(
      _.error
    )
  }

  final case class FingerprintError(error: String) extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[FingerprintError] = FingerprintError
  }
  object FingerprintError extends PrettyPrintingCompanion[FingerprintError] {
    override protected val pretty: Pretty[FingerprintError] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }

  final case class UnsupportedKeySpec(
      keySpec: EncryptionKeySpec,
      supportedKeySpecs: Set[EncryptionKeySpec],
  ) extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[UnsupportedKeySpec] = UnsupportedKeySpec
  }
  object UnsupportedKeySpec extends PrettyPrintingCompanion[UnsupportedKeySpec] {
    override protected val pretty: Pretty[UnsupportedKeySpec] = prettyOfClass(
      param("keySpec", _.keySpec),
      param("supportedKeySpecs", _.supportedKeySpecs),
    )

  }

  final case class EncryptionPrivateStoreError(error: CryptoPrivateStoreError)
      extends EncryptionKeyGenerationError {
    override def prettyCompanion: PrettyPrintingCompanion[EncryptionPrivateStoreError] =
      EncryptionPrivateStoreError
  }
  object EncryptionPrivateStoreError extends PrettyPrintingCompanion[EncryptionPrivateStoreError] {
    override protected val pretty: Pretty[EncryptionPrivateStoreError] = prettyOfClass(
      unnamedParam(_.error)
    )
  }

}

/** Errors that happen when creating encryption keys from existing key material.
  *
  * This includes parsing, validating, or checking the key data. Different from errors that happen
  * during key generation (creating new key material).
  */
sealed trait EncryptionKeyCreationError
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion
object EncryptionKeyCreationError extends CantonErrorGroups.CommandErrorGroup {

  @Explanation("This error indicates that an encryption key could not be created.")
  @Resolution("Inspect the error details")
  object ErrorCode
      extends ErrorCode(
        id = "ENCRYPTION_KEY_CREATION_ERROR",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Wrap(reason: EncryptionKeyCreationError)
        extends CantonBaseError.Impl(cause = "An error occurred during encryption key creation")

    final case class WrapStr(reason: String)
        extends CantonBaseError.Impl(cause = "An error occurred during encryption key creation")
  }

  final case class KeyParseAndValidateError(error: String) extends EncryptionKeyCreationError {
    override def prettyCompanion: PrettyPrintingCompanion[KeyParseAndValidateError.this.type] =
      KeyParseAndValidateError
  }
  object KeyParseAndValidateError extends PrettyPrintingCompanion[KeyParseAndValidateError] {
    override protected val pretty: Pretty[KeyParseAndValidateError] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
  final case class DerivePublicKeyError(error: String) extends EncryptionKeyCreationError {
    override def prettyCompanion: PrettyPrintingCompanion[DerivePublicKeyError] =
      DerivePublicKeyError
  }
  object DerivePublicKeyError extends PrettyPrintingCompanion[DerivePublicKeyError] {
    override protected val pretty: Pretty[DerivePublicKeyError] = prettyOfClass(
      unnamedParam(_.error.unquoted)
    )
  }
}
