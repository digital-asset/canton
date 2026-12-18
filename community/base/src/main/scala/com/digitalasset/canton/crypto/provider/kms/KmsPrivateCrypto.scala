// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.provider.kms

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.kms.{
  Kms,
  KmsEncryptionPublicKey,
  KmsError,
  KmsKeyId,
  KmsSigningPublicKey,
}
import com.digitalasset.canton.crypto.store.KmsMetadataStore.KmsMetadata
import com.digitalasset.canton.crypto.store.{CryptoPublicStore, KmsCryptoPrivateStore}
import com.digitalasset.canton.health.{
  CloseableHealthComponent,
  ComponentHealthState,
  CompositeHealthElement,
  HealthQuasiComponent,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.metrics.{CryptoMetrics, DecryptionMetrics, SigningMetrics}
import com.digitalasset.canton.serialization.DeserializationError
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{ByteString256, ByteString4096, EitherTUtil}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString

import scala.concurrent.ExecutionContext

class KmsPrivateCrypto(
    kms: Kms,
    private[kms] val privateStore: KmsCryptoPrivateStore,
    private[kms] val publicStore: CryptoPublicStore,
    override val signingSchemes: SigningCryptoSchemes,
    override val encryptionSchemes: EncryptionCryptoSchemes,
    override val signingMetrics: SigningMetrics,
    override val decryptionMetrics: DecryptionMetrics,
    override protected val timeouts: ProcessingTimeout,
    override protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext)
    extends CryptoPrivateApi
    with CloseableHealthComponent
    with NamedLogging
    with CompositeHealthElement[String, HealthQuasiComponent] {

  override def name: String = "kms-private-crypto"

  setDependency("kms", kms)

  override protected def combineDependentStates: ComponentHealthState = kms.getState

  override protected def initialHealthState: ComponentHealthState =
    ComponentHealthState.NotInitializedState

  private def getPublicSigningKey(
      keyId: KmsKeyId
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, SigningKeyGenerationError, KmsSigningPublicKey] =
    kms
      .getPublicSigningKey(keyId)
      .leftMap[SigningKeyGenerationError](err =>
        SigningKeyGenerationError.GeneralKmsError(err.show)
      )

  /** This function and [[registerEncryptionKey]] is used to register a key directly to the store
    * (i.e. pre-generated) and bypass the default key generation procedure. As we are overriding the
    * usual way to create new keys, by using pre-generated ones, we need to add their public
    * material to a node's public store.
    */
  def registerSigningKey(
      keyId: KmsKeyId,
      usage: NonEmpty[Set[SigningKeyUsage]],
      keyName: Option[KeyName] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SigningKeyGenerationError, SigningPublicKey] =
    for {
      publicKeyForKms <- getPublicSigningKey(keyId)
      publicKey <- publicKeyForKms
        .convertToSigningPublicKey(usage)
        .leftMap[SigningKeyGenerationError](err =>
          SigningKeyGenerationError.GeneralKmsError(err.show)
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- CryptoKeyValidation
        .ensureCryptoKeySpec(
          publicKey.keySpec,
          signingSchemes.keySpecs.allowed,
          SigningKeyGenerationError.UnsupportedKeySpec.apply,
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- EitherT.right(publicStore.storeSigningKey(publicKey, keyName))
      _ <- EitherT.right(
        privateStore.storeKeyMetadata(
          KmsMetadata(publicKey.id, keyId, KeyPurpose.Signing, Some(publicKey.usage))
        )
      )
    } yield publicKey

  def generateSigningKey(
      keySpec: SigningKeySpec,
      usage: NonEmpty[Set[SigningKeyUsage]],
      name: Option[KeyName],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SigningKeyGenerationError, SigningPublicKey] =
    for {
      _ <- CryptoKeyValidation
        .ensureCryptoKeySpec(
          keySpec,
          signingSchemes.keySpecs.allowed,
          SigningKeyGenerationError.UnsupportedKeySpec.apply,
        )
        .toEitherT[FutureUnlessShutdown]
      keyId <- kms
        .generateSigningKeyPair(keySpec, name)
        .leftMap[SigningKeyGenerationError](err =>
          SigningKeyGenerationError.GeneralKmsError(err.show)
        )
      _ <- kms
        .keyExistsAndIsActive(keyId)
        .leftMap[SigningKeyGenerationError](err =>
          SigningKeyGenerationError.GeneralKmsError(err.show)
        )
      publicKeyForKms <- getPublicSigningKey(keyId)
      publicKey <- publicKeyForKms
        .convertToSigningPublicKey(usage)
        .leftMap[SigningKeyGenerationError](err =>
          SigningKeyGenerationError.GeneralKmsError(err.show)
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- EitherT.right(
        privateStore.storeKeyMetadata(
          KmsMetadata(publicKey.id, keyId, KeyPurpose.Signing, Some(publicKey.usage))
        )
      )
    } yield publicKey

  override def signBytes(
      bytes: ByteString,
      signingKeyId: Fingerprint,
      usage: NonEmpty[Set[SigningKeyUsage]],
      signingAlgorithmSpec: SigningAlgorithmSpec,
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, SigningError, Signature] =
    for {
      metadata <- EitherT.right(
        privateStore
          .getKeyMetadata(signingKeyId)
      )
      signature <- metadata match {
        case Some(KmsMetadata(_, kmsKeyId, _, _)) =>
          ByteString4096.create(bytes) match {
            case Left(err) =>
              EitherT
                .leftT[FutureUnlessShutdown, Signature](
                  SigningError.InvariantViolation(s"data to sign does not adhere to bound: $err")
                )
                .leftWiden[SigningError]
            case Right(bytes) =>
              for {
                // This assumes that the public key's usage and key spec is the same as the private key used for signing
                pubKey <- publicStore
                  .signingKey(signingKeyId)
                  .toRight[SigningError](SigningError.UnknownSigningKey(signingKeyId))
                _ <- CryptoKeyValidation
                  .ensureUsage(
                    usage,
                    pubKey.usage,
                    pubKey.id,
                    SigningError.InvalidKeyUsage.apply,
                  )
                  .toEitherT[FutureUnlessShutdown]
                validAlgorithmSpec <- CryptoKeyValidation
                  .selectSigningAlgorithmSpec(
                    pubKey.keySpec,
                    signingAlgorithmSpec,
                    signingSchemes.algorithmSpecs.allowed,
                    () =>
                      SigningError.NoMatchingAlgorithmSpec(
                        "No matching algorithm spec for key spec " + pubKey.keySpec
                      ),
                  )
                  .toEitherT[FutureUnlessShutdown]
                signatureRaw <- EitherTUtil.timed(signingMetrics.signingLatency)(
                  kms
                    .sign(kmsKeyId, bytes, validAlgorithmSpec, pubKey.keySpec)
                    .leftMap[SigningError](err => SigningError.FailedToSign(err.show))
                )
              } yield Signature.create(
                SignatureFormat.fromSigningAlgoSpec(validAlgorithmSpec),
                signatureRaw,
                signingKeyId,
                Some(validAlgorithmSpec),
              )

          }
        case None =>
          EitherT
            .leftT[FutureUnlessShutdown, Signature](SigningError.UnknownSigningKey(signingKeyId))
            .leftWiden[SigningError]
      }
    } yield signature

  private def getPublicEncryptionKey(
      keyId: KmsKeyId
  )(implicit
      tc: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, KmsEncryptionPublicKey] =
    kms
      .getPublicEncryptionKey(keyId)
      .leftMap[EncryptionKeyGenerationError](err =>
        EncryptionKeyGenerationError.GeneralKmsError(err.show)
      )

  def registerEncryptionKey(
      keyId: KmsKeyId,
      keyName: Option[KeyName] = None,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, EncryptionPublicKey] =
    for {
      kmsPublicKey <- getPublicEncryptionKey(keyId)
      publicKey <- kmsPublicKey.convertToEncryptionPublicKey
        .leftMap[EncryptionKeyGenerationError](err =>
          EncryptionKeyGenerationError.GeneralKmsError(err.show)
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- CryptoKeyValidation
        .ensureCryptoKeySpec(
          publicKey.keySpec,
          encryptionSchemes.keySpecs.allowed,
          EncryptionKeyGenerationError.UnsupportedKeySpec.apply,
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- EitherT.right(publicStore.storeEncryptionKey(publicKey, keyName))
      _ <- EitherT.right(
        privateStore.storeKeyMetadata(KmsMetadata(publicKey.id, keyId, KeyPurpose.Encryption))
      )
    } yield publicKey

  override def generateEncryptionKey(
      keySpec: EncryptionKeySpec,
      name: Option[KeyName],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, EncryptionKeyGenerationError, EncryptionPublicKey] =
    for {
      _ <- CryptoKeyValidation
        .ensureCryptoKeySpec(
          keySpec,
          encryptionSchemes.keySpecs.allowed,
          EncryptionKeyGenerationError.UnsupportedKeySpec.apply,
        )
        .toEitherT[FutureUnlessShutdown]
      keyId <- kms
        .generateAsymmetricEncryptionKeyPair(keySpec, name)
        .leftMap[EncryptionKeyGenerationError](err =>
          EncryptionKeyGenerationError.GeneralKmsError(err.show)
        )
      _ <- kms
        .keyExistsAndIsActive(keyId)
        .leftMap[EncryptionKeyGenerationError](err =>
          EncryptionKeyGenerationError.GeneralKmsError(err.show)
        )
      kmsPublicKey <- getPublicEncryptionKey(keyId)
      publicKey <- kmsPublicKey.convertToEncryptionPublicKey
        .leftMap[EncryptionKeyGenerationError](err =>
          EncryptionKeyGenerationError.GeneralKmsError(err.show)
        )
        .toEitherT[FutureUnlessShutdown]
      _ <- EitherT.right(
        privateStore.storeKeyMetadata(KmsMetadata(publicKey.id, keyId, KeyPurpose.Encryption))
      )
    } yield publicKey

  override def decrypt[M](encrypted: AsymmetricEncrypted[M])(
      deserialize: ByteString => Either[DeserializationError, M]
  )(implicit tc: TraceContext): EitherT[FutureUnlessShutdown, DecryptionError, M] =
    for {
      _ <- CryptoKeyValidation
        .ensureCryptoAlgorithmSpec(
          encrypted.encryptionAlgorithmSpec,
          encryptionSchemes.algorithmSpecs.allowed,
          DecryptionError.UnsupportedAlgorithmSpec.apply,
        )
        .toEitherT[FutureUnlessShutdown]
      metadata <- EitherT.right(
        privateStore
          .getKeyMetadata(encrypted.encryptedFor)
      )
      plaintext <- metadata match {
        case Some(KmsMetadata(_, kmsKeyId, _, _)) =>
          for {
            ciphertext <- ByteString256
              .create(encrypted.ciphertext)
              .toEitherT[FutureUnlessShutdown]
              .leftMap(err =>
                DecryptionError.InvariantViolation(
                  s"data to decrypt does not adhere to bound: $err"
                )
              )
            plaintext <- EitherTUtil.timed(decryptionMetrics.decryptLatency)(
              kms
                .decryptAsymmetric(kmsKeyId, ciphertext, encrypted.encryptionAlgorithmSpec)
                .leftMap[DecryptionError] {
                  case KmsError.KmsInvalidCiphertextError(_, reason) =>
                    DecryptionError.FailedToDecrypt(reason)
                  // Any other KMS failure (outage, throttling, permissions, misconfiguration, ...)
                  // is local to this node, as we cannot tell whether the ciphertext is valid.
                  case err => DecryptionError.KmsFailure(err.show)
                }
            )
            message <- EitherT
              .fromEither[FutureUnlessShutdown](deserialize(plaintext.unwrap))
              .leftMap[DecryptionError](DecryptionError.FailedToDeserialize.apply)
          } yield message
        case None =>
          EitherT
            .leftT[FutureUnlessShutdown, M](
              DecryptionError.UnknownEncryptionKey(encrypted.encryptedFor)
            )
            .leftWiden[DecryptionError]
      }
    } yield plaintext

  override def onClosed(): Unit =
    // not closing kms here as that one will be closed by Crypto / KmsCryptoPrivateStore
    ()

}

object KmsPrivateCrypto {

  def create(
      kms: Kms,
      signingSchemes: SigningCryptoSchemes,
      encryptionSchemes: EncryptionCryptoSchemes,
      cryptoPublicStore: CryptoPublicStore,
      kmsCryptoPrivateStore: KmsCryptoPrivateStore,
      cryptoMetrics: CryptoMetrics,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit executionContext: ExecutionContext): KmsPrivateCrypto =
    new KmsPrivateCrypto(
      kms,
      kmsCryptoPrivateStore,
      cryptoPublicStore,
      signingSchemes,
      encryptionSchemes,
      cryptoMetrics.signingMetrics,
      cryptoMetrics.decryptionMetrics,
      timeouts,
      loggerFactory,
    )

}
