// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import com.digitalasset.canton.config.CantonRequireTypes.{String300, String68}
import com.digitalasset.canton.config.RequireTypes.ExistingFile
import com.digitalasset.canton.config.{
  DefaultProcessingTimeouts,
  GeneratorsConfig,
  PemFile,
  PositiveFiniteDuration,
}
import com.digitalasset.canton.crypto.provider.jce.JcePrivateCrypto
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.util.BinaryFileUtil
import com.digitalasset.canton.{BaseTest, Generators}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.protobuf.ByteString
import magnolify.scalacheck.auto.*
import org.scalacheck.*

import scala.annotation.nowarn
import scala.util.Random

object GeneratorsCrypto {
  import Generators.*
  import GeneratorsConfig.*
  import com.digitalasset.canton.data.GeneratorsDataTime.*
  import org.scalatest.EitherValues.*

  implicit val signingKeyUsageArb: Arbitrary[SigningKeyUsage] = genArbitrary
  implicit val signingAlgorithmSpecArb: Arbitrary[SigningAlgorithmSpec] = genArbitrary
  implicit val signingKeySpecArb: Arbitrary[SigningKeySpec] = genArbitrary
  implicit val symmetricKeySchemeArb: Arbitrary[SymmetricKeyScheme] = genArbitrary
  implicit val encryptionAlgorithmSpecArb: Arbitrary[EncryptionAlgorithmSpec] = genArbitrary
  implicit val encryptionKeySpecArb: Arbitrary[EncryptionKeySpec] = genArbitrary
  implicit val hashAlgorithmArb: Arbitrary[HashAlgorithm] = genArbitrary
  implicit val saltAlgorithmArb: Arbitrary[SaltAlgorithm] = genArbitrary
  @nowarn("msg=Der in object CryptoKeyFormat is deprecated")
  implicit val cryptoKeyFormatArb: Arbitrary[CryptoKeyFormat] = genArbitrary

  implicit val signingKeySpecsNESArb: Arbitrary[NonEmpty[Set[SigningKeySpec]]] =
    Generators.nonEmptySet[SigningKeySpec]
  implicit val encryptionKeySpecsNESArb: Arbitrary[NonEmpty[Set[EncryptionKeySpec]]] =
    Generators.nonEmptySet[EncryptionKeySpec]
  implicit val symmetricKeySchemeNESArb: Arbitrary[NonEmpty[Set[SymmetricKeyScheme]]] =
    Generators.nonEmptySet[SymmetricKeyScheme]
  implicit val hashAlgorithmNESArb: Arbitrary[NonEmpty[Set[HashAlgorithm]]] =
    Generators.nonEmptySet[HashAlgorithm]
  implicit val cryptoKeyFormatNESArb: Arbitrary[NonEmpty[Set[CryptoKeyFormat]]] =
    Generators.nonEmptySet[CryptoKeyFormat]

  implicit val fingerprintArb: Arbitrary[Fingerprint] = Arbitrary(
    Generators.lengthLimitedStringGen(String68).map(s => Fingerprint.tryFromString(s.str))
  )

  val validUsageGen: Gen[Set[SigningKeyUsage]] = for {
    usages <- Gen.atLeastOne(SigningKeyUsage.All)
    if SigningKeyUsage.isUsageValid(NonEmptyUtil.fromUnsafe(usages.toSet))
  } yield usages.toSet

  // Generator for a key that contains the usages passed as parameter
  def signingKeyWithUsages(withUsages: Set[SigningKeyUsage]): Gen[SigningPublicKey] = for {
    keySpec <- Arbitrary.arbitrary[SigningKeySpec]
    usage <- nonEmptySetGen(Arbitrary(Gen.oneOf(SigningKeyUsage.All.toList)))
      .map(_ ++ withUsages)
      .suchThat(usagesNE => SigningKeyUsage.isUsageValid(usagesNE))
  } yield JcePrivateCrypto.generateSigningKeypair(keySpec, usage).value.publicKey

  @nowarn("msg=Raw in object SignatureFormat is deprecated")
  implicit val signatureFormatArb: Arbitrary[SignatureFormat] = genArbitrary

  implicit val signatureDelegationArb: Arbitrary[SignatureDelegation] = Arbitrary(
    for {
      periodFrom <- Arbitrary.arbitrary[CantonTimestamp]
      periodDuration <- Gen.choose(1, 86400L).map(PositiveFiniteDuration.ofSeconds)
      period = SignatureDelegationValidityPeriod(periodFrom, periodDuration)

      signingKeySpec <- Arbitrary
        .arbitrary[SigningKeySpec]

      /** The session signing keys inside the signature delegation are a special type of signing key
        * where the format is fixed (i.e. DerX509Spki) and their scheme is identified by the
        * 'sessionKeySpec' protobuf field. Therefore, we cannot use the usual
        * Arbitrary.arbitrary[SigningKey] because it produces keys in a Symbolic format.
        */
      sessionKey = JcePrivateCrypto
        .generateSigningKeypair(
          signingKeySpec,
          SigningKeyUsage.ProtocolOnly,
        )
        .value

      format <- Arbitrary.arbitrary[SignatureFormat]
      signature <- Arbitrary.arbitrary[ByteString]
      algorithmO <- Arbitrary.arbitrary[Option[SigningAlgorithmSpec]]

    } yield SignatureDelegation
      .create(
        sessionKey.publicKey,
        period,
        Signature.create(
          format = format,
          signature = signature,
          signedBy = sessionKey.id,
          signingAlgorithmSpec = algorithmO,
          signatureDelegation = None,
        ),
      )
      .value
  )

  // Needed to ensure we go via `create()`, which migrates `Raw`
  implicit val signatureArb: Arbitrary[Signature] = Arbitrary(
    for {
      signature <- Arbitrary.arbitrary[ByteString]
      longTermKey <- Arbitrary.arbitrary[Fingerprint]
      signingAlgorithmSpec <- Arbitrary.arbitrary[Option[SigningAlgorithmSpec]]
      format <- Arbitrary.arbitrary[SignatureFormat]
      signatureDelegation <- Arbitrary.arbitrary[Option[SignatureDelegation]]
      signedBy = signatureDelegation.map(_.sessionKey.id).getOrElse(longTermKey)
    } yield Signature.create(format, signature, signedBy, signingAlgorithmSpec, signatureDelegation)
  )

  implicit val hashArb: Arbitrary[Hash] = Arbitrary(
    for {
      hashAlgorithm <- hashAlgorithmArb.arbitrary
      hash <- Gen
        .stringOfN(hashAlgorithm.length.toInt, Gen.alphaNumChar)
        .map(ByteString.copyFromUtf8)
    } yield Hash.tryCreate(hash, hashAlgorithm)
  )

  implicit val multiHashSignatureArb: Arbitrary[MultiHashSignature] = Arbitrary(
    for {
      signature <- signatureArb.arbitrary
      // Includes the empty inclusion path of a tree over a single item
      depth <- Gen.choose(0, 5)
      siblings <- Gen.listOfN(depth, hashArb.arbitrary)
      index <- Gen.choose(0, (1 << depth) - 1)
      salt <- Gen
        .listOfN(MultiHashSignature.LeafSalt.Length, Arbitrary.arbitrary[Byte])
        .map(bytes => ByteString.copyFrom(bytes.toArray))
    } yield MultiHashSignature.create(
      signature,
      InclusionPath.tryCreate(index, siblings),
      MultiHashSignature.LeafSalt.create(salt).value,
    )
  )

  implicit val saltArb: Arbitrary[Salt] = Arbitrary(
    for {
      saltAlgorithm <- saltAlgorithmArb.arbitrary
      salt <- Gen
        .stringOfN(saltAlgorithm.length.toInt, Gen.alphaNumChar)
        .map(ByteString.copyFromUtf8)
    } yield Salt.create(salt, saltAlgorithm).value
  )

  private lazy val loggerFactoryNotUsed =
    NamedLoggerFactory.unnamedKey("test", "NotUsed-GeneratorsCrypto")

  private lazy val crypto = SymbolicCrypto.create(
    BaseTest.testedReleaseProtocolVersion,
    DefaultProcessingTimeouts.testing,
    loggerFactoryNotUsed,
  )

  private val encryptionKeyPairPerSpecCount = 5

  // Creating real instance of keys is expensive,
  // so we create a small number of them and then pick one of them randomly
  private lazy val encryptionKeyPairs: Map[EncryptionKeySpec, Seq[EncryptionKeyPair]] =
    Seq(EncryptionKeySpec.EcP256, EncryptionKeySpec.Rsa2048).map { keySpec =>
      keySpec ->
        (0 until encryptionKeyPairPerSpecCount).map { _ =>
          JcePrivateCrypto.generateEncryptionKeypair(keySpec).value
        }
    }.toMap

  implicit val encryptionKeyPairArb: Arbitrary[EncryptionKeyPair] = Arbitrary(
    Arbitrary
      .arbitrary[EncryptionKeySpec]
      .map { keySpec =>
        val randomIndex = Random.nextInt(encryptionKeyPairPerSpecCount)
        encryptionKeyPairs(keySpec)(randomIndex)
      }
  )

  implicit val encryptionPrivateKeyArb: Arbitrary[EncryptionPrivateKey] = Arbitrary(
    encryptionKeyPairArb.arbitrary.map(_.privateKey)
  )

  implicit val encryptionPublicKeyArb: Arbitrary[EncryptionPublicKey] = Arbitrary(
    encryptionKeyPairArb.arbitrary.map(_.publicKey)
  )

  implicit val signingKeyPairArb: Arbitrary[SigningKeyPair] = Arbitrary(
    for {
      keySpec <- Arbitrary.arbitrary[SigningKeySpec]
      usage <- validUsageGen
    } yield JcePrivateCrypto
      .generateSigningKeypair(keySpec, NonEmptyUtil.fromUnsafe(usage))
      .value
  )

  implicit val signingPublicKeyArb: Arbitrary[SigningPublicKey] = Arbitrary(
    signingKeyPairArb.arbitrary.map(_.publicKey)
  )

  implicit val signingPrivateKeyArb: Arbitrary[SigningPrivateKey] = Arbitrary(
    signingKeyPairArb.arbitrary.map(_.privateKey)
  )

  implicit val cryptoKeyPairArb: Arbitrary[CryptoKeyPair[PublicKey, PrivateKey]] =
    arbitraryForAllSubclasses(classOf[CryptoKeyPair[PublicKey, PrivateKey]])(
      GeneratorForClass(encryptionKeyPairArb.arbitrary, classOf[EncryptionKeyPair]),
      GeneratorForClass(signingKeyPairArb.arbitrary, classOf[SigningKeyPair]),
    )

  implicit val publicKeyArb: Arbitrary[PublicKey] =
    arbitraryForAllSubclasses(classOf[PublicKey])(
      GeneratorForClass(signingPublicKeyArb.arbitrary, classOf[SigningPublicKey]),
      GeneratorForClass(encryptionPublicKeyArb.arbitrary, classOf[EncryptionPublicKey]),
    )

  // Test key intended for signing an unassignment result message.
  lazy val testSigningKey: SigningPublicKey =
    crypto.generateSymbolicSigningKey(usage = SigningKeyUsage.ProtocolOnly)

  def sign(
      signingKeyId: Fingerprint,
      strToSign: String,
      purpose: HashPurpose,
      usage: NonEmpty[Set[SigningKeyUsage]],
  ): Signature = {
    val hash = crypto.pureCrypto.build(purpose).addWithoutLengthPrefix(strToSign).finish()
    crypto.sign(hash, signingKeyId, usage)
  }

  implicit val symmetricKeyArb: Arbitrary[SymmetricKey] =
    Arbitrary(
      for {
        key <- Gen
          .containerOfN[Array, Byte](
            SymmetricKeyScheme.Aes128Gcm.keySizeInBytes,
            Arbitrary.arbitrary[Byte],
          )
          .map(ByteString.copyFrom)
        scheme <- Arbitrary.arbitrary[SymmetricKeyScheme]
      } yield SymmetricKey.create(CryptoKeyFormat.Raw, key, scheme).value
    )

  implicit def asymmetricEncryptedArb[T]: Arbitrary[AsymmetricEncrypted[T]] =
    Arbitrary(
      for {
        ciphertext <- Arbitrary.arbitrary[ByteString]
        encryptionAlgorithmSpec <- Arbitrary.arbitrary[EncryptionAlgorithmSpec]
        fingerprint <- Gen
          .stringOfN(68, Gen.alphaChar)
          .map(str => Fingerprint.tryFromString(String68.tryCreate(str)))
      } yield AsymmetricEncrypted.apply(ciphertext, encryptionAlgorithmSpec, fingerprint)
    )

  private lazy val certChainFile = PemFile(
    ExistingFile.tryCreate("community/app/src/test/resources/tls/public-api.crt")
  )

  private lazy val validatedPemString: ValidatedPemCertificate = ValidatedPemCertificate
    .create(
      BinaryFileUtil.readByteStringFromFile(certChainFile.pemFile.unwrap.getPath).value
    )
    .value

  implicit val validatedPemFile: Arbitrary[Option[ValidatedPemCertificate]] = Arbitrary(
    Gen.oneOf(None, Some(validatedPemString))
  )

  implicit val secureRandomnessArb: Arbitrary[SecureRandomness] = Arbitrary(
    Arbitrary
      .arbitrary[ByteString]
      .map(byteString => SecureRandomness.fromByteString(16)(byteString.substring(0, 16)).value)
  )

  implicit val pbkdfSchemeArb: Arbitrary[PbkdfScheme] = genArbitrary

  implicit val passwordBasedEncryptedArb: Arbitrary[PasswordBasedEncrypted] = Arbitrary(
    for {
      ciphertext <- Arbitrary.arbitrary[ByteString]
      symmetricKeyScheme <- Arbitrary.arbitrary[SymmetricKeyScheme]
      pbkdfScheme <- Arbitrary.arbitrary[PbkdfScheme]
      secureRandomness <- Arbitrary.arbitrary[SecureRandomness]
    } yield PasswordBasedEncrypted(
      ciphertext = ciphertext,
      symmetricKeyScheme = symmetricKeyScheme,
      pbkdfScheme = pbkdfScheme,
      salt = secureRandomness,
    )
  )

  implicit val keyName: Arbitrary[KeyName] = Arbitrary(
    Arbitrary.arbitrary[String300].map(KeyName.apply)
  )

  implicit val encryptionPublicKeyWithNameArb: Arbitrary[EncryptionPublicKeyWithName] = Arbitrary(
    for {
      publicKey <- Arbitrary.arbitrary[EncryptionPublicKey]
      nameO <- Gen.option(Arbitrary.arbitrary[KeyName])
    } yield EncryptionPublicKeyWithName(
      publicKey = publicKey,
      name = nameO,
    )
  )

  implicit val signingPublicKeyWithNameArb: Arbitrary[SigningPublicKeyWithName] = Arbitrary(
    for {
      publicKey <- Arbitrary.arbitrary[SigningPublicKey]
      nameO <- Gen.option(Arbitrary.arbitrary[KeyName])
    } yield SigningPublicKeyWithName(
      publicKey = publicKey,
      name = nameO,
    )
  )

  implicit val publicKeyWithNameArb: Arbitrary[PublicKeyWithName] =
    arbitraryForAllSubclasses(classOf[PublicKeyWithName])(
      GeneratorForClass(
        encryptionPublicKeyWithNameArb.arbitrary,
        classOf[EncryptionPublicKeyWithName],
      ),
      GeneratorForClass(signingPublicKeyWithNameArb.arbitrary, classOf[SigningPublicKeyWithName]),
    )

}
