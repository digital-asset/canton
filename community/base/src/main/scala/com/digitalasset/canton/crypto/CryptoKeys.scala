// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.{Eq, Order}
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.config.CantonRequireTypes.{
  LengthLimitedStringWrapper,
  LengthLimitedStringWrapperCompanion,
  String300,
  String68,
}
import com.digitalasset.canton.crypto.CryptoPureApiError.KeyParseAndValidateError
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.resource.ToDbPrimitive
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.db.DbDeserializationException
import com.digitalasset.canton.topology.UniqueIdentifier
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{ProtoUnvalidatedByteString, ProtoValidation}
import com.digitalasset.canton.version.v1.UntypedVersionedMessage
import com.digitalasset.canton.version.{
  HasVersionedMessageCompanionE,
  HasVersionedWrapperE,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import io.circe.Encoder
import org.bouncycastle.asn1.ASN1OctetString
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo
import org.bouncycastle.jcajce.spec.MLDSAParameterSpec
import slick.jdbc.{GetResult, SetParameter}

import scala.annotation.nowarn

trait CryptoKey extends Product with Serializable {
  def format: CryptoKeyFormat
  protected[crypto] def key: ByteString
}

/** a human readable fingerprint of a key that serves as a unique identifier */
final case class Fingerprint private (protected val str: String68)
    extends LengthLimitedStringWrapper
    with PrettyPrintingFromCompanion {
  def toLengthLimitedString: String68 = str

  override def prettyCompanion: PrettyPrintingCompanion[Fingerprint] = Fingerprint
}

trait HasFingerprint {
  @inline def fingerprint: Fingerprint
}

object Fingerprint extends PrettyPrintingCompanion[Fingerprint] {

  override protected val pretty: Pretty[Fingerprint] = prettyOfParam(_.unwrap.readableHash)

  implicit val fingerprintOrder: Order[Fingerprint] =
    Order.by[Fingerprint, String](_.unwrap)

  implicit val fingerprintToDbPrimitive: ToDbPrimitive[Fingerprint, String68] =
    ToDbPrimitive(_.toLengthLimitedString)
  implicit val getResultFingerprint: GetResult[Fingerprint] = GetResult { r =>
    Fingerprint
      .fromProtoPrimitive(r.nextString())
      .valueOr(err =>
        throw new DbDeserializationException(s"Failed to deserialize fingerprint: $err")
      )
  }

  implicit val fingerprintEncoder: Encoder[Fingerprint] =
    Encoder.encodeString.contramap[Fingerprint](_.unwrap)

  /** create fingerprint from a human readable string */
  def fromProtoPrimitive(str: String): ParsingResult[Fingerprint] =
    fromProtoPrimitive(str, field = None)

  def fromProtoPrimitive(str: String, field: String): ParsingResult[Fingerprint] =
    fromProtoPrimitive(str, Some(field))

  private def fromProtoPrimitive(str: String, field: Option[String]): ParsingResult[Fingerprint] =
    UniqueIdentifier
      .verifyValidString(str) // verify that we can represent the string as part of the UID.
      .leftMap(ProtoDeserializationError.StringConversionError.apply(_, field))
      .flatMap(String68.fromProtoPrimitive(_, field))
      .map(Fingerprint(_))

  private[crypto] def create(
      bytes: ByteString
  ): Fingerprint = {
    val hash = Hash.digest(HashPurpose.PublicKeyFingerprint, bytes, HashAlgorithm.Sha256)
    new Fingerprint(hash.toLengthLimitedHexString)
  }

  def fromString(str: String): Either[String, Fingerprint] =
    fromProtoPrimitive(str).leftMap(_.message)

  def tryFromString(str: String): Fingerprint =
    fromString(str).valueOr(err =>
      throw new IllegalArgumentException(s"Invalid fingerprint $str: $err")
    )

  def tryFromString(str68: String68): Fingerprint =
    tryFromString(str68.unwrap)

}

trait CryptoKeyPairKey extends CryptoKey {
  type K <: CryptoKeyPairKey

  def id: Fingerprint

  def isPublicKey: Boolean

  /** Indicates whether the key was migrated from an old format during creation.
    *
    * The crypto stores read and check the keys during initialization and use this flag to determine
    * whether they have been migrated. If that is the case they are written back in the new format.
    * Keys read afterward from the store have therefore this flag unset.
    *
    * Keys that are obtained by other means, such as via a topology transaction, can however have
    * this flag set if they were originally stored in a legacy format.
    */
  def migrated: Boolean

  @VisibleForTesting
  // Inverse operation from migrate(): used in tests to produce legacy keys.
  private[canton] def reverseMigrate(): Option[K]
}

trait CryptoKeyPair[+PK <: PublicKey, +SK <: PrivateKey]
    extends HasVersionedWrapperE[CryptoKeyPair[PublicKey, PrivateKey]]
    with Product
    with Serializable {

  require(
    publicKey.id === privateKey.id,
    "Public and private key of the same key pair must have the same ids.",
  )

  override protected def companionObj: CryptoKeyPair.type = CryptoKeyPair

  def publicKey: PK
  def privateKey: SK

  // The keypair is identified by the public key's id
  def id: Fingerprint = publicKey.id

  protected def toProtoCryptoKeyPairPairV30: Either[String, v30.CryptoKeyPair.Pair]

  def toProtoCryptoKeyPairV30: Either[String, v30.CryptoKeyPair] =
    toProtoCryptoKeyPairPairV30.map(v30.CryptoKeyPair.apply)
}

object CryptoKeyPair extends HasVersionedMessageCompanionE[CryptoKeyPair[PublicKey, PrivateKey]] {

  override def name: String = "crypto key pair"

  // TODO(#34479): Remove once HasVersionedWrapper supports pvv; keep in sync with `supportedProtoVersions`.
  def fromByteString(
      pvv: ProtocolVersionValidation,
      bytes: ProtoUnvalidatedByteString,
  ): ParsingResult[CryptoKeyPair[PublicKey, PrivateKey]] =
    for {
      validatedBytes <- ProtoValidation.validateLength(
        bytes = bytes,
        field = "key_pair",
        pvv = pvv,
        maxLength = CryptoLimits.MaxKeyPairSizeBytes,
      )
      keyPair <- ProtoConverter.parse(
        UntypedVersionedMessage.parseFrom,
        (untyped: UntypedVersionedMessage) =>
          (untyped.version, untyped.wrapper.data) match {
            case (30, Some(data)) =>
              ProtoConverter.parse(
                v30.CryptoKeyPair.parseFrom,
                (kp: v30.CryptoKeyPair) => fromProtoCryptoKeyPairV30(pvv, kp),
                data,
              )
            case (30, None) =>
              Left(ProtoDeserializationError.FieldNotSet(s"$name: data"))
            case (other, _) =>
              Left(
                ProtoDeserializationError.InvariantViolation(
                  field = None,
                  error = s"Cannot deserialize $name in unsupported proto version $other",
                )
              )
          },
        validatedBytes,
      )
    } yield keyPair

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.CryptoKeyPair)(
        fromProtoCryptoKeyPairV30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoCryptoKeyPairV30,
    )
  )

  def fromProtoCryptoKeyPairV30(
      pvv: ProtocolVersionValidation,
      keyPair: v30.CryptoKeyPair,
  ): ParsingResult[CryptoKeyPair[? <: PublicKey, ? <: PrivateKey]] =
    for {
      pair <- keyPair.pair match {
        case v30.CryptoKeyPair.Pair.EncryptionKeyPair(value) =>
          EncryptionKeyPair
            .fromProtoV30(pvv, value): Either[
            ProtoDeserializationError,
            CryptoKeyPair[EncryptionPublicKey, EncryptionPrivateKey],
          ]
        case v30.CryptoKeyPair.Pair.SigningKeyPair(value) =>
          SigningKeyPair
            .fromProtoV30(pvv, value): Either[
            ProtoDeserializationError,
            CryptoKeyPair[SigningPublicKey, SigningPrivateKey],
          ]
        case v30.CryptoKeyPair.Pair.Empty =>
          Left(ProtoDeserializationError.FieldNotSet("pair"))
      }
    } yield pair
}

trait PublicKey extends CryptoKeyPairKey {
  type K <: PublicKey

  // We need a different method to unify the encryption and signing public keys, since in a few places they are
  // serialized as just `PublicKey`. Before serialization could fail, it was mapping on either `SigningPublicKey`
  // or `EncryptionPublicKey`'s `toByteString`, but now they have a different signature since one can fail and not the other.
  // TODO(i33934): We could also decide to keep them unified by having `EncryptionPublicKey`'s serialization also possibly fail.
  def toByteStringE(version: ProtocolVersion): Either[String, ByteString]

  def toByteArrayE(version: ProtocolVersion): Either[String, Array[Byte]] =
    toByteStringE(version).map(_.toByteArray)

  def fingerprint: Fingerprint = id

  /** The data used to compute the key fingerprint.
    *
    * This should normally be the same as the key contents (in which case it is `None`), but can be
    * different when we need to support backward compatibility. For example, Ed25519 keys were
    * originally stored raw; when changing the format to X.509, the key content became the
    * DER-encoded SubjectPublicKeyInfo. To keep the same fingerprint, this field retains the raw
    * key.
    */
  protected def dataForFingerprintO: Option[ByteString]

  override lazy val id: Fingerprint =
    Fingerprint.create(dataForFingerprintO.getOrElse(key))

  def purpose: KeyPurpose

  def isSigning: Boolean = purpose === KeyPurpose.Signing

  def isEncryption: Boolean = purpose === KeyPurpose.Encryption

  def asSigningKey: Option[SigningPublicKey] = this match {
    case k: SigningPublicKey => Some(k)
    case _ => None
  }

  override def isPublicKey: Boolean = true

  protected def toProtoPublicKeyKeyV30: Either[String, v30.PublicKey.Key]

  /** With the v30.PublicKey message we model the class hierarchy of public keys in protobuf. Each
    * child class that implements this trait can be serialized with `toProto` to their corresponding
    * protobuf message. With the following method, it can be serialized to this trait's protobuf
    * message.
    */
  def toProtoPublicKeyV30: Either[String, v30.PublicKey] =
    toProtoPublicKeyKeyV30.map(v30.PublicKey.apply)
}

object PublicKey {
  implicit val eqPublicKey: Eq[PublicKey] = Eq.fromUniversalEquals

  /** Return the latest key from a sequence of keys */
  def getLatestKey[A <: PublicKey](availableKeys: NonEmpty[Seq[A]]): A =
    // use lastOption to retrieve latest key (newer keys are at the end) */
    availableKeys.last1

  def fromProtoPublicKeyV30(
      pvv: ProtocolVersionValidation,
      publicKeyP: v30.PublicKey,
  ): ParsingResult[PublicKey] =
    publicKeyP.key match {
      case v30.PublicKey.Key.Empty => Left(ProtoDeserializationError.FieldNotSet("key"))
      case v30.PublicKey.Key.EncryptionPublicKey(encPubKeyP) =>
        EncryptionPublicKey.fromProtoV30(pvv, encPubKeyP)
      case v30.PublicKey.Key.SigningPublicKey(signPubKeyP) =>
        SigningPublicKey.fromProtoV30(pvv, signPubKeyP)
    }

  /** Requires an EC public key to use the curve of its key spec, by naming it or by giving its
    * parameters; rejects other curves and parameters.
    *
    * @param pvv
    *   the protocol version validation of the enclosing message
    * @param publicKey
    *   the deserialized public key
    */
  private[crypto] def validateCurve(
      pvv: ProtocolVersionValidation,
      publicKey: PublicKey,
  ): ParsingResult[Unit] = checkCurve(pvv, publicKey, allowExplicitParameters = true)

  /** Requires an EC public key to name the curve of its key spec; rejects curve parameters, even
    * ones equal to the named curve's. For keys Canton generates itself, such as session keys.
    *
    * @param pvv
    *   the protocol version validation of the enclosing message
    * @param publicKey
    *   the deserialized public key
    */
  private[crypto] def validateNamedCurve(
      pvv: ProtocolVersionValidation,
      publicKey: PublicKey,
  ): ParsingResult[Unit] = checkCurve(pvv, publicKey, allowExplicitParameters = false)

  private def checkCurve(
      pvv: ProtocolVersionValidation,
      publicKey: PublicKey,
      allowExplicitParameters: Boolean,
  ): ParsingResult[Unit] =
    ProtoValidation.validateConditionSince(pvv, ProtocolVersion.v38)(
      CryptoKeyValidation.matchesCurveOfKeySpec(publicKey, allowExplicitParameters),
      ProtoDeserializationError.CryptoParseAndValidationError(
        if (allowExplicitParameters)
          s"Invalid EC public key [${publicKey.id}]: the key must use the curve of its key spec"
        else
          s"Invalid EC public key [${publicKey.id}]: the key must name the curve of its key spec, curve parameters are not supported"
      ),
    )

}

final case class KeyName(protected val str: String300)
    extends LengthLimitedStringWrapper
    with PrettyPrintingFromCompanion {
  def emptyStringAsNone: Option[KeyName] = if (str.unwrap.isEmpty) None else Some(this)
  override def prettyCompanion: PrettyPrintingCompanion[KeyName] = KeyName
}

object KeyName
    extends LengthLimitedStringWrapperCompanion[String300, KeyName]
    with PrettyPrintingCompanion[KeyName] {
  override protected val pretty: Pretty[KeyName] = prettyOfClass(
    unnamedParam(_.str.unwrap.unquoted)
  )
  override def instanceName: String = "KeyName"
  override protected def companion: String300.type = String300
  override protected def factoryMethodWrapper(str: String300): KeyName = KeyName(str)
}

trait PublicKeyWithName
    extends Product
    with Serializable
    with HasVersionedWrapperE[PublicKeyWithName]
    with PrettyPrintingFromCompanion {
  type PK <: PublicKey
  def publicKey: PK
  def name: Option[KeyName]

  def id: Fingerprint

  override protected def companionObj: PublicKeyWithName.type =
    PublicKeyWithName

  def toProtoV30: Either[String, v30.PublicKeyWithName] =
    publicKey.toProtoPublicKeyV30.map(proto =>
      v30.PublicKeyWithName(
        publicKey = Some(proto),
        name = name.map(_.unwrap).getOrElse("").toProtoUnvalidated,
      )
    )

}

object PublicKeyWithName extends HasVersionedMessageCompanionE[PublicKeyWithName] {

  override def name: String = "PublicKeyWithName"

  // TODO(#34479): HasVersionedWrapper deserializers do not get a pvv.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  val supportedProtoVersions: SupportedProtoVersions = SupportedProtoVersions(
    ProtoVersion(30) -> ProtoCodec(
      ProtocolVersion.minimum,
      supportedProtoVersion(v30.PublicKeyWithName)(
        fromProto30(ProtocolVersionValidation.NoValidation, _)
      ),
      _.toProtoV30,
    )
  )

  def fromProto30(
      pvv: ProtocolVersionValidation,
      key: v30.PublicKeyWithName,
  ): ParsingResult[PublicKeyWithName] =
    for {
      publicKey <- ProtoConverter.parseRequired(
        (keyP: v30.PublicKey) => PublicKey.fromProtoPublicKeyV30(pvv, keyP),
        "public_key",
        key.publicKey,
      )
      name <- ProtoValidation
        .validate(key.name, "name", pvv)
        .flatMap(KeyName.fromProtoPrimitive)
    } yield {
      (publicKey: @unchecked) match {
        case k: SigningPublicKey => SigningPublicKeyWithName(k, name.emptyStringAsNone)
        case k: EncryptionPublicKey => EncryptionPublicKeyWithName(k, name.emptyStringAsNone)
      }
    }

}

// The private key id must match the corresponding public key's one
trait PrivateKey extends CryptoKeyPairKey {
  type K <: PrivateKey

  // We need a different method to unify the encryption and signing private keys, since in a few places they are
  // serialized as just `PrivateKey`. Before serialization could fail, it was mapping on either `SigningPrivateKey`
  // or `EncryptionPrivateKey`'s `toByteString`, but now they have a different signature since one can fail and not the other.
  // TODO(i33934): We could also decide to keep them unified by having `EncryptionPrivateKey`'s serialization also possibly fail.
  def toByteStringE(version: ProtocolVersion): Either[String, ByteString]

  def purpose: KeyPurpose

  override def isPublicKey: Boolean = false

  protected def toProtoPrivateKeyKeyV30: Either[String, v30.PrivateKey.Key]

  /** Same representation of the class hierarchy in protobuf messages, see [[PublicKey]]. */
  def toProtoPrivateKey: Either[String, v30.PrivateKey] =
    toProtoPrivateKeyKeyV30.map(v30.PrivateKey.apply)
}

object PrivateKey {

  def fromProtoPrivateKey(
      pvv: ProtocolVersionValidation,
      privateKeyP: v30.PrivateKey,
  ): ParsingResult[PrivateKey] =
    privateKeyP.key match {
      case v30.PrivateKey.Key.Empty => Left(ProtoDeserializationError.FieldNotSet("key"))
      case v30.PrivateKey.Key.EncryptionPrivateKey(encPrivKeyP) =>
        EncryptionPrivateKey.fromProtoV30(pvv, encPrivKeyP)
      case v30.PrivateKey.Key.SigningPrivateKey(signPrivKeyP) =>
        SigningPrivateKey.fromProtoV30(pvv, signPrivKeyP)
    }

}

/** Indicates that the key is based on elliptic curve cryptography. */
trait EcKeySpec {

  /** Standard JCA curve name (e.g., "secp256r1") used for key generation and validation. */
  def jcaCurveName: String
}

trait MlDsaKeySpec {

  def jcaParameterSpec: MLDSAParameterSpec
}

sealed trait CryptoKeyFormat extends Product with Serializable with PrettyPrintingFromCompanion {
  def name: String
  def toProtoEnum: v30.CryptoKeyFormat
  override def prettyCompanion: PrettyPrintingCompanion[CryptoKeyFormat] = CryptoKeyFormat
}

object CryptoKeyFormat extends PrettyPrintingCompanion[CryptoKeyFormat] {
  override protected val pretty: Pretty[CryptoKeyFormat] = prettyOfString(_.name)

  implicit val cryptoKeyFormatOrder: Order[CryptoKeyFormat] =
    Order.by[CryptoKeyFormat, String](_.name)

  /** ASN.1 + DER-encoding of X.509 SubjectPublicKeyInfo structure:
    * [[https://datatracker.ietf.org/doc/html/rfc5280#section-4.1 RFC 5280]]
    *
    * Used for all the signing and encryption public keys.
    */
  case object DerX509Spki extends CryptoKeyFormat {
    override val name: String = "DER-encoded X.509 SubjectPublicKeyInfo"
    override def toProtoEnum: v30.CryptoKeyFormat =
      v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER_X509_SUBJECT_PUBLIC_KEY_INFO
  }

  // Parses a DER-encoded X.509 SubjectPublicKeyInfo structure and extracts the public key bytes.
  private[crypto] def extractPublicKeyFromX509Spki(
      publicKey: ByteString
  ): Either[KeyParseAndValidateError, Array[Byte]] =
    Either
      .catchOnly[IllegalArgumentException] {
        val subjectPublicKeyInfo = SubjectPublicKeyInfo.getInstance(publicKey.toByteArray)
        subjectPublicKeyInfo.getPublicKeyData.getBytes
      }
      .leftMap(err => KeyParseAndValidateError(s"Failed to parse public key: $err"))

  /** ASN.1 + DER-encoding of PKCS #8 PrivateKeyInfo structure:
    * [[https://datatracker.ietf.org/doc/html/rfc5208#section-5 RFC 5208]]
    *
    * Used for all the signing and encryption private keys.
    */
  case object DerPkcs8Pki extends CryptoKeyFormat {
    override val name: String = "DER-encoded PKCS #8 PrivateKeyInfo"
    override def toProtoEnum: v30.CryptoKeyFormat =
      v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER_PKCS8_PRIVATE_KEY_INFO
  }

  /** Parses a DER-encoding of PKCS #8 PrivateKeyInfo structure and extracts the private key bytes.
    */
  private[crypto] def extractPrivateKeyFromPkcs8Pki(
      privateKey: ByteString
  ): Either[KeyParseAndValidateError, Array[Byte]] =
    Either
      .catchOnly[IllegalArgumentException] {
        val pki = PrivateKeyInfo.getInstance(privateKey.toByteArray)
        val asn1Obj = pki.parsePrivateKey().toASN1Primitive

        asn1Obj match {
          case octetString: ASN1OctetString =>
            octetString.getOctets
          case _ =>
            throw new IllegalArgumentException(
              s"Unexpected ASN.1 type: ${asn1Obj.getClass.getSimpleName}"
            )
        }
      }
      .leftMap(err =>
        KeyParseAndValidateError(s"Failed to parse private key from PKCS8 Private Key Info: $err")
      )

  /** For public keys: ASN.1 + DER-encoding of X.509 SubjectPublicKeyInfo structure:
    * [[https://datatracker.ietf.org/doc/html/rfc5280#section-4.1 RFC 5280]]
    *
    * For private keys: ASN.1 + DER-encoding of PKCS #8 PrivateKeyInfo structure:
    * [[https://datatracker.ietf.org/doc/html/rfc5208#section-5 RFC 5208]]
    *
    * Legacy format no longer used, except in the migration methods.
    */
  @deprecated(
    message = "Use the more specific `DerX509Spki` or `DerPkcs8Pki` formats instead.",
    since = "3.3",
  )
  case object Der extends CryptoKeyFormat {
    override val name: String = "DER"
    override def toProtoEnum: v30.CryptoKeyFormat = v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER
  }

  /** Raw key format, used for symmetric keys.
    */
  case object Raw extends CryptoKeyFormat {
    override val name: String = "Raw"
    override def toProtoEnum: v30.CryptoKeyFormat = v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_RAW
  }

  /** Key format used for tests.
    */
  case object Symbolic extends CryptoKeyFormat {
    override val name: String = "Symbolic"
    override def toProtoEnum: v30.CryptoKeyFormat = v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_SYMBOLIC
  }

  def fromProtoEnum(
      formatP: v30.CryptoKeyFormat,
      field: String,
  ): ParsingResult[CryptoKeyFormat] =
    formatP match {
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.CryptoKeyFormat.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER_X509_SUBJECT_PUBLIC_KEY_INFO =>
        Right(CryptoKeyFormat.DerX509Spki)
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER_PKCS8_PRIVATE_KEY_INFO =>
        Right(CryptoKeyFormat.DerPkcs8Pki)
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_DER =>
        Right(CryptoKeyFormat.Der: @nowarn("cat=deprecation"))
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_RAW => Right(CryptoKeyFormat.Raw)
      case v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_SYMBOLIC => Right(CryptoKeyFormat.Symbolic)
    }
}

sealed trait KeyPurpose extends Product with Serializable with PrettyPrintingFromCompanion {

  def name: String

  // An identifier for a key purpose that is used for serialization
  def id: Byte

  def toProtoEnum: v30.KeyPurpose

  override def prettyCompanion: PrettyPrintingCompanion[KeyPurpose] = KeyPurpose
}

object KeyPurpose extends PrettyPrintingCompanion[KeyPurpose] {
  override protected val pretty: Pretty[KeyPurpose] = prettyOfString(_.name)

  implicit val eqKeyPurpose: Eq[KeyPurpose] = Eq.fromUniversalEquals

  val All: Set[KeyPurpose] = Set(Signing, Encryption)

  implicit val setParameterKeyPurpose: SetParameter[KeyPurpose] = (k, pp) => pp.setByte(k.id)
  implicit val getResultKeyPurpose: GetResult[KeyPurpose] = GetResult { r =>
    r.nextByte() match {
      case Signing.id => Signing
      case Encryption.id => Encryption
      case unknown => throw new DbDeserializationException(s"Unknown key purpose id: $unknown")
    }
  }

  case object Signing extends KeyPurpose {
    override val name: String = "signing"
    override val id: Byte = 0
    override def toProtoEnum: v30.KeyPurpose = v30.KeyPurpose.KEY_PURPOSE_SIGNING
  }

  case object Encryption extends KeyPurpose {
    override val name: String = "encryption"
    override val id: Byte = 1
    override def toProtoEnum: v30.KeyPurpose = v30.KeyPurpose.KEY_PURPOSE_ENCRYPTION
  }

  def fromProtoEnum(
      purposeP: v30.KeyPurpose,
      field: String,
  ): ParsingResult[KeyPurpose] =
    purposeP match {
      case v30.KeyPurpose.KEY_PURPOSE_UNSPECIFIED =>
        Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.KeyPurpose.Unrecognized(value) =>
        Left(ProtoDeserializationError.UnrecognizedEnum(field, value))
      case v30.KeyPurpose.KEY_PURPOSE_SIGNING => Right(Signing)
      case v30.KeyPurpose.KEY_PURPOSE_ENCRYPTION => Right(Encryption)
    }
}

/** Information that is cached for each view and is to be re-used if another view has the same
  * recipients and transparency can be respected.
  *
  * @param sessionKeyAndReference
  *   the randomness, the corresponding symmetric key used to encrypt the view, and a symbolic
  *   reference to use in the 'encryptedBy' field.
  * @param encryptedBy
  *   an optional symbolic reference for the parent session key (if it exists) that encrypts a view
  *   containing this session key’s randomness. This cache entry must be revoked if the reference no
  *   longer matches.
  * @param encryptedSessionKeys
  *   the randomness of the session key encrypted for each recipient.
  */
final case class SessionKeyInfo(
    sessionKeyAndReference: SessionKeyAndReference,
    encryptedBy: Option[Object],
    encryptedSessionKeys: Seq[AsymmetricEncrypted[SecureRandomness]],
)

/** The randomness and corresponding session key, as well as a temporary reference to it that lives
  * as long as the cache lives.
  */
final case class SessionKeyAndReference(
    randomness: SecureRandomness,
    key: SymmetricKey,
    reference: Object,
)
