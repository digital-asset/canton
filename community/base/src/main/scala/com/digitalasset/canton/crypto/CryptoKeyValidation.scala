// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import cats.Eq
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.{CacheConfig, CachingConfigs}
import com.digitalasset.canton.crypto.CryptoPureApiError.KeyParseAndValidateError
import com.digitalasset.canton.crypto.SigningKeyUsage.compatibleUsageForSignAndVerify
import com.digitalasset.canton.crypto.provider.jce.{JceJavaKeyConverter, JceSecurityProvider}
import com.digitalasset.canton.util.EqInstances.{
  eqASN1ObjectIdentifier,
  eqASN1Primitive,
  eqBigInteger,
  eqECCurve,
  eqECPoint,
  eqMLDSAParameterSpec,
}
import com.digitalasset.canton.util.{EitherUtil, ThrowableUtil}
import com.digitalasset.nonempty.NonEmpty
import com.github.blemale.scaffeine.Cache
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import org.bouncycastle.asn1.edec.EdECObjectIdentifiers
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo
import org.bouncycastle.asn1.x9.{
  ECNamedCurveTable,
  X962Parameters,
  X9ECParameters,
  X9ObjectIdentifiers,
}
import org.bouncycastle.jcajce.interfaces.{MLDSAPrivateKey, MLDSAPublicKey}
import org.bouncycastle.jcajce.provider.asymmetric.edec.{BCEdDSAPrivateKey, BCEdDSAPublicKey}
import org.bouncycastle.jcajce.spec.MLDSAParameterSpec
import org.bouncycastle.math.ec.custom.sec.{SecP256K1Curve, SecP256R1Curve, SecP384R1Curve}
import org.bouncycastle.math.ec.rfc8032.Ed25519.{SECRET_KEY_SIZE, validatePublicKeyFull}

import java.math.BigInteger
import java.security.interfaces.{ECPrivateKey, ECPublicKey, RSAPrivateKey, RSAPublicKey}
import java.security.spec.{
  ECGenParameterSpec,
  ECParameterSpec,
  ECPrivateKeySpec,
  RSAKeyGenParameterSpec,
}
import java.security.{
  AlgorithmParameters,
  KeyFactory,
  PrivateKey as JPrivateKey,
  PublicKey as JPublicKey,
}
import scala.annotation.nowarn

object CryptoKeyValidation {

  @VisibleForTesting
  private[crypto] val maxCachedPublicKeySizeInBytes: Int = 4 * 1024

  private val cacheConfig = CacheConfig(
    maximumSize = CachingConfigs.defaultPublicKeyConversionCache.maximumSize
  )

  // Stores validation results for public keys within maxCachedPublicKeySizeInBytes.
  // NOTE: Keyed by the whole public key, as keys with the same fingerprint can declare different key specs
  private lazy val validatedPublicKeys: Cache[PublicKey, Either[KeyParseAndValidateError, Unit]] =
    cacheConfig
      .buildScaffeineWithoutExecutor()
      .build[PublicKey, Either[KeyParseAndValidateError, Unit]]()

  private lazy val validatedPrivateKeys
      : Cache[Fingerprint, Either[KeyParseAndValidateError, Unit]] =
    cacheConfig
      .buildScaffeineWithoutExecutor()
      .build[Fingerprint, Either[KeyParseAndValidateError, Unit]]()

  @VisibleForTesting
  def clearValidationCaches(): Unit = {
    validatedPublicKeys.invalidateAll()
    validatedPrivateKeys.invalidateAll()
  }

  @VisibleForTesting
  private[crypto] def getCachedPublicKeyValidation(
      publicKey: PublicKey
  ): Option[Either[KeyParseAndValidateError, Unit]] =
    validatedPublicKeys.getIfPresent(publicKey)

  /** Validates a symmetric key by checking:
    *   - Symmetric key format
    *   - Symmetric key has the correct length
    */
  private[crypto] def validateSymmetricKey[E](
      symmetricKey: SymmetricKey,
      errFn: String => E,
  ): Either[E, Unit] = {

    def validateAes128Key(): Either[KeyParseAndValidateError, Unit] =
      EitherUtil.condUnit(
        symmetricKey.key.size() === SymmetricKeyScheme.Aes128Gcm.keySizeInBytes,
        KeyParseAndValidateError(
          s"AES128 key size ${symmetricKey.key.size()} does not match expected " +
            s"size ${SymmetricKeyScheme.Aes128Gcm.keySizeInBytes}."
        ),
      )

    @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
    lazy val parseRes = symmetricKey.format match {
      case CryptoKeyFormat.Raw =>
        symmetricKey.scheme match {
          case SymmetricKeyScheme.Aes128Gcm =>
            validateAes128Key()
        }
      case CryptoKeyFormat.Symbolic =>
        Either.unit
      case format @ (CryptoKeyFormat.Der | CryptoKeyFormat.DerX509Spki |
          CryptoKeyFormat.DerPkcs8Pki) =>
        Left(KeyParseAndValidateError(s"Invalid format for symmetric key: $format"))
    }

    parseRes.leftMap(err => errFn(s"Failed to validate ${symmetricKey.format} symmetric key: $err"))
  }

  private[crypto] def parseAndValidateDerPublicKey(
      publicKey: PublicKey
  ): Either[KeyParseAndValidateError, JPublicKey] =
    JceJavaKeyConverter
      .toJava(publicKey)
      .leftMap(err => KeyParseAndValidateError(err.show))

  private[crypto] def parseAndValidateDerPrivateKey(
      privateKey: PrivateKey
  ): Either[KeyParseAndValidateError, JPrivateKey] =
    JceJavaKeyConverter
      .toJava(privateKey)
      .leftMap(err => KeyParseAndValidateError(err.show))

  /** Validates that the given Ed25519 private key contains a valid 32-byte raw private key. Assumes
    * the key is encoded using the DER-encoded PKCS#8 structure.
    */
  private def validateEd25519PrivateKey(
      privateKey: JPrivateKey
  ): Either[KeyParseAndValidateError, Unit] =
    for {
      edPrivateKey <- privateKey match {
        case k: BCEdDSAPrivateKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Private key is not an ED25519 private key"))
      }
      // Extract raw 32-byte Ed25519 private key from PKCS #8 PKI
      rawPrivateKey <- CryptoKeyFormat.extractPrivateKeyFromPkcs8Pki(
        ByteString.copyFrom(edPrivateKey.getEncoded)
      )
      _ <- EitherUtil.condUnit(
        rawPrivateKey.length === SECRET_KEY_SIZE,
        KeyParseAndValidateError(
          s"Ed25519 private key seed should be $SECRET_KEY_SIZE bytes, " +
            s"got ${rawPrivateKey.length}"
        ),
      )
    } yield ()

  /** Validates that the given public key is a correctly encoded Ed25519 key and represents a valid
    * point on the Ed25519 curve. Assumes that the public key is provided in DER-encoded
    * SubjectPublicKeyInfo (SPKI) format.
    */
  private def validateEd25519PublicKey(
      pubKey: JPublicKey
  ): Either[KeyParseAndValidateError, Unit] =
    for {
      edPublicKey <- pubKey match {
        case k: BCEdDSAPublicKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Public key is not an ED25519 public key"))
      }
      // Extract raw 32-byte Ed25519 public key from DER-encoded SPKI
      rawKeyBytes <- CryptoKeyFormat.extractPublicKeyFromX509Spki(
        ByteString.copyFrom(edPublicKey.getEncoded)
      )
      // validatePublicKeyFull returns false for invalid keys (does NOT throw),
      // so we must check the boolean return value explicitly.
      isValid <- Either
        .catchNonFatal {
          validatePublicKeyFull(rawKeyBytes, 0)
        }
        .leftMap(err =>
          KeyParseAndValidateError(
            s"Ed25519 public key validation failed: ${ThrowableUtil.messageWithStacktrace(err)}"
          )
        )
      _ <- EitherUtil.condUnit(
        isValid,
        KeyParseAndValidateError(
          "Ed25519 public key validation failed: key does not represent a valid point on the Curve25519"
        ),
      )
    } yield ()

  /** Describes how two values of the same curve parameter differ, if they do. */
  private def curveParameterMismatch[A](name: String, actual: A, expected: A): Option[String] = {
    implicit val eqA: Eq[A] = Eq.fromUniversalEquals
    Option.when(actual =!= expected)(s"$name: actual = $actual, expected = $expected")
  }

  /** Validates the private key by making sure the private scalar lies within the valid range for
    * the curve.
    */
  private def validateEcPrivateKey(
      privKey: JPrivateKey,
      ecKeySpec: EcKeySpec,
  ): Either[KeyParseAndValidateError, Unit] =
    for {
      ecPublicKey <- privKey match {
        case k: ECPrivateKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Private key is not an EC private key"))
      }
      s = ecPublicKey.getS

      paramSpec = new ECGenParameterSpec(ecKeySpec.jcaCurveName)
      params = AlgorithmParameters.getInstance("EC", JceSecurityProvider.bouncyCastleProvider)
      _ = params.init(paramSpec)

      ecSpec = params.getParameterSpec(classOf[ECParameterSpec])
      orderEcSpec = ecSpec.getOrder

      kf = KeyFactory.getInstance("EC", JceSecurityProvider.bouncyCastleProvider)
      keySpec = kf.getKeySpec(privKey, classOf[ECPrivateKeySpec])

      curveFromKey = keySpec.getParams
      curveFromSpec = ecSpec

      // Compare the curve parameters
      mismatches = Seq(
        curveParameterMismatch("curve", curveFromKey.getCurve, curveFromSpec.getCurve),
        curveParameterMismatch("generator", curveFromKey.getGenerator, curveFromSpec.getGenerator),
        curveParameterMismatch("order", curveFromKey.getOrder, curveFromSpec.getOrder),
        curveParameterMismatch("cofactor", curveFromKey.getCofactor, curveFromSpec.getCofactor),
      ).flatten

      _ <- EitherUtil.condUnit(
        mismatches.isEmpty,
        KeyParseAndValidateError(
          s"EC private key parameters do not match expected curve:\n${mismatches.mkString("\n")}"
        ),
      )

      // the private key scalar `d` must be within the valid range for the curve: 1 <= d < order. Refer to
      // https://www.secg.org/sec1-v2.pdf, section 3.2.1 Elliptic Curve Key Pair Generation Primitive.
      d = BigInt(s)
      order = BigInt(orderEcSpec)
      _ <- EitherUtil.condUnit(
        d > 0 && d < order,
        KeyParseAndValidateError(
          s"Private key scalar is out of range for curve ${ecKeySpec.jcaCurveName}"
        ),
      )
    } yield ()

  /** Validates the public key by ensuring that the EC public key point lies on the correct curve.
    */
  private def validateEcPublicKey(
      pubKey: JPublicKey,
      ecKeySpec: EcKeySpec,
  ): Either[KeyParseAndValidateError, Unit] =
    for {
      ecPublicKey <- pubKey match {
        case k: ECPublicKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Public key is not an EC public key"))
      }

      x = ecPublicKey.getW.getAffineX
      y = ecPublicKey.getW.getAffineY

      curve <- ecKeySpec match {
        case EncryptionKeySpec.EcP256 | SigningKeySpec.EcP256 =>
          Right(new SecP256R1Curve())
        case SigningKeySpec.EcSecp256k1 =>
          Right(new SecP256K1Curve())
        case SigningKeySpec.EcP384 =>
          Right(new SecP384R1Curve())
        case other =>
          Left(KeyParseAndValidateError(s"Unsupported elliptic curve key spec: $other"))
      }

      // Ensures the point lies on the elliptic curve defined by the given parameters.
      point <- Either
        .catchNonFatal(curve.createPoint(x, y))
        .leftMap(err =>
          KeyParseAndValidateError(
            s"Failed to create point on curve '${ecKeySpec.jcaCurveName}': ${ThrowableUtil.messageWithStacktrace(err)}"
          )
        )
      _ <- EitherUtil.condUnit(
        point.isValid && !point.isInfinity,
        KeyParseAndValidateError(
          s"EC key not in curve '${ecKeySpec.jcaCurveName}'."
        ),
      )
    } yield ()

  /** Whether an EC public key in DER-encoded SPKI format uses the curve of its key spec:
    *   - ECDSA and ECIES keys use `id-ecPublicKey` with the OID of the named curve (RFC 5480) or,
    *     if allowed, explicit parameters equal to the named curve's: field, coefficients, base
    *     point, order and cofactor.
    *   - Ed25519 keys use `id-Ed25519` without parameters (RFC 8410).
    *   - Not checked, so always accepted: RSA and ML-DSA keys, which have no curve, and symbolic
    *     test keys, which are not in SPKI format.
    *
    * @param publicKey
    *   the key to check
    * @param allowExplicitParameters
    *   whether explicit parameters equal to the named curve's are accepted
    */
  private[crypto] def matchesCurveOfKeySpec(
      publicKey: PublicKey,
      allowExplicitParameters: Boolean,
  ): Boolean = {
    val ecKeySpecO: Option[EcKeySpec] = publicKey match {
      case signKey: SigningPublicKey =>
        signKey.keySpec match {
          case ks: EcKeySpec => Some(ks)
          case _ => None
        }
      case encKey: EncryptionPublicKey =>
        encKey.keySpec match {
          case ks: EcKeySpec => Some(ks)
          case _ => None
        }
      case _ => None
    }
    ecKeySpecO.forall { ecKeySpec =>
      publicKey.format =!= CryptoKeyFormat.DerX509Spki ||
      Either
        .catchNonFatal(SubjectPublicKeyInfo.getInstance(publicKey.key.toByteArray).getAlgorithm)
        .exists { algorithm =>
          ecKeySpec match {
            case SigningKeySpec.EcCurve25519 =>
              algorithm.getAlgorithm === EdECObjectIdentifiers.id_Ed25519 &&
              Option(algorithm.getParameters).isEmpty
            case _ =>
              algorithm.getAlgorithm === X9ObjectIdentifiers.id_ecPublicKey &&
              Either
                .catchNonFatal(X962Parameters.getInstance(algorithm.getParameters))
                .exists { parameters =>
                  if (parameters.isNamedCurve)
                    parameters.getParameters === ECNamedCurveTable.getOID(ecKeySpec.jcaCurveName)
                  else
                    // NOTE: a key with explicit parameters is only accepted if all of them equal
                    // the named curve's; a different base point would let a forged key verify.
                    allowExplicitParameters && !parameters.isImplicitlyCA &&
                    // The base point is decoded lazily and throws on an invalid encoding.
                    Either
                      .catchNonFatal {
                        val explicit = X9ECParameters.getInstance(parameters.getParameters)
                        val named = ECNamedCurveTable.getByName(ecKeySpec.jcaCurveName)
                        explicit.getCurve === named.getCurve &&
                        explicit.getG === named.getG &&
                        explicit.getN === named.getN &&
                        explicit.getH === named.getH
                      }
                      .getOrElse(false)
                }
          }
        }
    }
  }

  private def checkRsaModulus(modulus: BigInteger) =
    EitherUtil.condUnit(
      modulus.bitLength === EncryptionKeySpec.Rsa2048.keySizeInBits,
      KeyParseAndValidateError(
        s"RSA key modulus size ${modulus.bitLength} does not match expected " +
          s"size ${EncryptionKeySpec.Rsa2048.keySizeInBits}"
      ),
    )

  /** Validates the given private key by ensuring that the RSA private key has the correct modulus
    * length and private exponent.
    */
  private def validateRsa2048PrivateKey(
      privKey: JPrivateKey
  ): Either[KeyParseAndValidateError, Unit] = {

    def checkPrivateExponent(privateExponent: BigInteger) =
      EitherUtil.condUnit(
        // Refer to https://www.rfc-editor.org/rfc/rfc3447.html#section-3.2
        privateExponent.signum() > 0,
        KeyParseAndValidateError(
          s"RSA private exponent must be a positive integer"
        ),
      )

    for {
      rsaPrivateKey <- privKey match {
        case k: RSAPrivateKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Public key is not an RSA private key"))
      }
      modulus = rsaPrivateKey.getModulus
      privateExponent = rsaPrivateKey.getPrivateExponent
      _ <- checkRsaModulus(modulus)
      _ <- checkPrivateExponent(privateExponent)
    } yield ()
  }

  /** Validates the given public key by ensuring that the RSA public key has the correct modulus
    * length and public exponent.
    */
  private def validateRsa2048PublicKey(
      pubKey: JPublicKey
  ): Either[KeyParseAndValidateError, Unit] = {

    def checkPublicExponent(publicExponent: BigInteger) =
      EitherUtil.condUnit(
        publicExponent === RSAKeyGenParameterSpec.F4,
        KeyParseAndValidateError(
          s"RSA public exponent $publicExponent does not match expected value " +
            s"${RSAKeyGenParameterSpec.F4}"
        ),
      )

    for {
      rsaPublicKey <- pubKey match {
        case k: RSAPublicKey => Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Public key is not an RSA public key"))
      }
      modulus = rsaPublicKey.getModulus
      publicExponent = rsaPublicKey.getPublicExponent
      _ <- checkRsaModulus(modulus)
      _ <- checkPublicExponent(publicExponent)
    } yield ()
  }

  private def validateMlDsa65PublicKey(jKey: JPublicKey): Either[KeyParseAndValidateError, Unit] =
    for {
      mlDsaPublicKey <- jKey match {
        case k: MLDSAPublicKey =>
          Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Public key is not an ML-DSA public key"))
      }
      _ <- EitherUtil.condUnit(
        mlDsaPublicKey.getParameterSpec === MLDSAParameterSpec.ml_dsa_65,
        KeyParseAndValidateError(
          s"ML-DSA public key does not have the correct parameter spec for ML-DSA-65"
        ),
      )
    } yield ()

  private def validateMlDsa65PrivateKey(
      jKey: JPrivateKey
  ): Either[KeyParseAndValidateError, Unit] =
    for {
      mlDsaPrivateKey <- jKey match {
        case k: MLDSAPrivateKey =>
          Right(k)
        case _ =>
          Left(KeyParseAndValidateError(s"Private key is not an ML-DSA private key"))
      }
      _ <- EitherUtil.condUnit(
        mlDsaPrivateKey.getParameterSpec === MLDSAParameterSpec.ml_dsa_65,
        KeyParseAndValidateError(
          s"ML-DSA private key does not have the correct parameter spec for ML-DSA-65"
        ),
      )
    } yield ()

  /** Parses and validates a private key. Validates:
    *   - Private key format and serialization
    *   - Elliptic curve private key scalar is within the valid range for the curve
    *   - RSA private key is valid (e.g. correct modulus length)
    *
    * Validation results are cached.
    */
  private[crypto] def parseAndValidatePrivateKey[E](
      privateKey: PrivateKey,
      errFn: String => E,
      cacheValidation: Boolean = true,
  ): Either[E, Unit] = {

    @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
    lazy val parseRes = privateKey.format match {
      case CryptoKeyFormat.DerPkcs8Pki =>
        for {
          jKey <- parseAndValidateDerPrivateKey(privateKey)
          _ <- privateKey match {
            case encKey: EncryptionPrivateKey =>
              encKey.keySpec match {
                case ks: EcKeySpec => validateEcPrivateKey(jKey, ks)
                case EncryptionKeySpec.Rsa2048 => validateRsa2048PrivateKey(jKey)
              }
            case signKey: SigningPrivateKey =>
              signKey.keySpec match {
                case SigningKeySpec.EcCurve25519 => validateEd25519PrivateKey(jKey)
                case SigningKeySpec.MlDsa65 => validateMlDsa65PrivateKey(jKey)
                case ks: EcKeySpec => validateEcPrivateKey(jKey, ks)
              }
            case _ => Left(KeyParseAndValidateError("Unknown key type"))
          }
        } yield ()
      case CryptoKeyFormat.Symbolic =>
        Either.unit
      case format @ (CryptoKeyFormat.Der | CryptoKeyFormat.Raw | CryptoKeyFormat.DerX509Spki) =>
        Left(KeyParseAndValidateError(s"Invalid format for private key: $format"))
    }

    // If the result is already in the cache it means the key has already been validated.
    (if (cacheValidation)
       validatedPrivateKeys.get(privateKey.id, _ => parseRes)
     else parseRes).leftMap(err =>
      errFn(s"Failed to deserialize or validate ${privateKey.format} private key: $err")
    )
  }

  /** Parses and validates a public key. Validates:
    *   - Public key format and serialization
    *   - Elliptic curve public key point on the curve
    *   - RSA public key is valid (e.g. correct modulus length)
    *
    * Both successful and failed validations are cached for keys within the size limit.
    */
  private[crypto] def parseAndValidatePublicKey[E](
      publicKey: PublicKey,
      errFn: String => E,
      cacheValidation: Boolean = true,
  ): Either[E, Unit] = {

    @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
    lazy val parseRes = publicKey.format match {
      case CryptoKeyFormat.DerX509Spki =>
        for {
          jKey <- parseAndValidateDerPublicKey(publicKey)
          _ <- publicKey match {
            case encKey: EncryptionPublicKey =>
              encKey.keySpec match {
                case ks: EcKeySpec => validateEcPublicKey(jKey, ks)
                case EncryptionKeySpec.Rsa2048 => validateRsa2048PublicKey(jKey)
              }
            case signKey: SigningPublicKey =>
              signKey.keySpec match {
                case SigningKeySpec.EcCurve25519 =>
                  validateEd25519PublicKey(jKey)
                case SigningKeySpec.MlDsa65 =>
                  validateMlDsa65PublicKey(jKey)
                case ks: EcKeySpec => validateEcPublicKey(jKey, ks)
              }
            case _ => Left(KeyParseAndValidateError("Unknown key type"))
          }
        } yield ()
      case CryptoKeyFormat.Symbolic =>
        Either.unit
      case format @ (CryptoKeyFormat.Der | CryptoKeyFormat.Raw | CryptoKeyFormat.DerPkcs8Pki) =>
        Left(KeyParseAndValidateError(s"Invalid format for public key: $format"))
    }

    val canCache = cacheValidation && publicKey.key.size() <= maxCachedPublicKeySizeInBytes
    (if (canCache)
       validatedPublicKeys.get(publicKey, _ => parseRes)
     else parseRes).leftMap(err =>
      errFn(
        s"Failed to deserialize or validate ${publicKey.format} public key [${publicKey.id}]: $err"
      )
    )
  }

  /** Checks if the selected encryption algorithm specification is supported and compatible with the
    * given key specification. If not, attempts to find a supported encryption algorithm that can be
    * used with this key specification. This method is intended for `encrypt` operations where the
    * target public key might use a key specification that is not supported by the node’s default
    * algorithm.
    */
  private[crypto] def selectEncryptionAlgorithmSpec[E](
      keySpec: EncryptionKeySpec,
      algorithmSpec: EncryptionAlgorithmSpec,
      supportedAlgorithmSpecs: Set[EncryptionAlgorithmSpec],
      errFn: () => E,
  ): Either[E, EncryptionAlgorithmSpec] =
    if (
      supportedAlgorithmSpecs.contains(algorithmSpec)
      && algorithmSpec.supportedEncryptionKeySpecs.contains(keySpec)
    )
      Right(algorithmSpec)
    else
      supportedAlgorithmSpecs
        .find(_.supportedEncryptionKeySpecs.contains(keySpec))
        .toRight(errFn())

  /** Checks if the selected signing algorithm specification is supported and compatible with the
    * given key specification. If not, attempts to find a supported signing algorithm that can be
    * used with this key specification. This method is intended for `sign` operations where the
    * target private key might use a key specification that is not supported by the node’s default
    * algorithm.
    */
  private[crypto] def selectSigningAlgorithmSpec[E](
      keySpec: SigningKeySpec,
      algorithmSpec: SigningAlgorithmSpec,
      supportedAlgorithmSpecs: Set[SigningAlgorithmSpec],
      errFn: () => E,
  ): Either[E, SigningAlgorithmSpec] =
    if (
      supportedAlgorithmSpecs.contains(algorithmSpec)
      && algorithmSpec.supportedSigningKeySpecs.contains(keySpec)
    )
      Right(algorithmSpec)
    else
      supportedAlgorithmSpecs
        .find(_.supportedSigningKeySpecs.contains(keySpec))
        .toRight(errFn())

  private[crypto] def ensureCryptoKeySpec[KeySpec, E](
      keySpec: KeySpec,
      supportedKeySpecs: Set[KeySpec],
      errFnKey: (KeySpec, Set[KeySpec]) => E,
  ): Either[E, Unit] =
    Either.cond(
      supportedKeySpecs.contains(keySpec),
      (),
      errFnKey(keySpec, supportedKeySpecs),
    )

  private[crypto] def ensureCryptoAlgorithmSpec[AlgorithmSpec, E](
      algorithmSpec: AlgorithmSpec,
      supportedAlgorithmSpecs: Set[AlgorithmSpec],
      errFnAlgorithm: (AlgorithmSpec, Set[AlgorithmSpec]) => E,
  ): Either[E, Unit] =
    Either.cond(
      supportedAlgorithmSpecs.contains(algorithmSpec),
      (),
      errFnAlgorithm(algorithmSpec, supportedAlgorithmSpecs),
    )

  /** Ensures that a given key specification is supported by the selected crypto algorithm. It also
    * checks if this crypto algorithm is part of the set of supported algorithms.
    */
  private[crypto] def ensureCryptoSpec[KeySpec, AlgorithmSpec, E](
      keySpec: KeySpec,
      algorithmSpec: AlgorithmSpec,
      supportedKeySpecs: Set[KeySpec],
      supportedAlgorithmSpecs: Set[AlgorithmSpec],
      errFnKey: (KeySpec, Set[KeySpec]) => E,
      errFnAlgorithm: (AlgorithmSpec, Set[AlgorithmSpec]) => E,
  ): Either[E, Unit] =
    for {
      _ <- ensureCryptoKeySpec(keySpec, supportedKeySpecs, errFnKey)
      _ <- ensureCryptoAlgorithmSpec(algorithmSpec, supportedAlgorithmSpecs, errFnAlgorithm)
    } yield ()

  private[crypto] def ensureFormat[E](
      actual: CryptoKeyFormat,
      acceptedFormats: Set[CryptoKeyFormat],
      errFn: (CryptoKeyFormat, Set[CryptoKeyFormat]) => E,
  ): Either[E, Unit] =
    Either.cond(
      acceptedFormats.contains(actual),
      (),
      errFn(actual, acceptedFormats),
    )

  /** @param errFn
    *   An error function that takes the key's fingerprint, its actual key usages, and the expected
    *   usages, and is invoked when these do not match.
    */
  private[crypto] def ensureUsage[E](
      usage: NonEmpty[Set[SigningKeyUsage]],
      keyUsage: NonEmpty[Set[SigningKeyUsage]],
      fingerprint: Fingerprint,
      errFn: (Fingerprint, Set[SigningKeyUsage], Set[SigningKeyUsage]) => E,
  ): Either[E, Unit] =
    Either.cond(
      compatibleUsageForSignAndVerify(keyUsage, usage),
      (),
      errFn(fingerprint, keyUsage.forgetNE, usage.forgetNE),
    )

  private[crypto] def ensureSignatureFormat[E](
      actual: SignatureFormat,
      acceptedFormats: Set[SignatureFormat],
      errFn: (SignatureFormat, Set[SignatureFormat]) => E,
  ): Either[E, Unit] =
    Either.cond(
      acceptedFormats.contains(actual),
      (),
      errFn(actual, acceptedFormats),
    )

}
