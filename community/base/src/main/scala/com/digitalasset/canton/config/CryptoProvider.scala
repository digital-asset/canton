// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import cats.Eq
import com.digitalasset.canton.crypto.{
  CryptoKeyFormat,
  EncryptionAlgorithmSpec,
  EncryptionKeySpec,
  HashAlgorithm,
  PbkdfScheme,
  SignatureFormat,
  SigningAlgorithmSpec,
  SigningKeySpec,
  SymmetricKeyScheme,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty

sealed trait CryptoProvider extends PrettyPrintingFromCompanion {

  def name: String

  // TODO(i23777): make all the crypto parameters PV-dependent
  def signingAlgorithms: CryptoProviderScheme[SigningAlgorithmSpec]
  def signingKeys: CryptoProviderScheme[SigningKeySpec]
  def encryptionAlgorithms: CryptoProviderScheme[EncryptionAlgorithmSpec]
  def encryptionKeys: CryptoProviderScheme[EncryptionKeySpec]
  def symmetric: CryptoProviderScheme[SymmetricKeyScheme]
  def hash: CryptoProviderScheme[HashAlgorithm]
  def pbkdf: Option[CryptoProviderScheme[PbkdfScheme]]

  def supportedCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]]

  def supportedCryptoKeyFormatsForProtocol(
      protocolVersion: ProtocolVersion
  ): NonEmpty[Set[CryptoKeyFormat]]

  def supportedSignatureFormats: NonEmpty[Set[SignatureFormat]]

  def supportedSignatureFormatsForProtocol(
      protocolVersion: ProtocolVersion
  ): NonEmpty[Set[SignatureFormat]]

  override def prettyCompanion: PrettyPrintingCompanion[CryptoProvider] = CryptoProvider
}

object CryptoProvider extends PrettyPrintingCompanion[CryptoProvider] {
  implicit val eqCryptoProvider: Eq[CryptoProvider] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[CryptoProvider] = prettyOfString(_.name)

  case object Jce extends CryptoProvider {
    override def name: String = "JCE"

    override def signingAlgorithms: CryptoProviderScheme[SigningAlgorithmSpec] =
      CryptoProviderScheme(
        SigningAlgorithmSpec.Ed25519,
        NonEmpty(
          Set,
          SigningAlgorithmSpec.Ed25519,
          SigningAlgorithmSpec.EcDsaSha256,
          SigningAlgorithmSpec.EcDsaSha384,
          SigningAlgorithmSpec.MlDsa65,
        ),
      )

    override def signingKeys: CryptoProviderScheme[SigningKeySpec] =
      CryptoProviderScheme(
        SigningKeySpec.EcCurve25519,
        NonEmpty.mk(
          Set,
          SigningKeySpec.EcCurve25519,
          SigningKeySpec.EcP256,
          SigningKeySpec.EcP384,
          SigningKeySpec.EcSecp256k1,
          SigningKeySpec.MlDsa65,
        ),
      )

    override def encryptionAlgorithms: CryptoProviderScheme[EncryptionAlgorithmSpec] =
      CryptoProviderScheme(
        EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc,
        NonEmpty.mk(
          Set,
          EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc,
          EncryptionAlgorithmSpec.RsaOaepSha256,
        ),
      )

    override def encryptionKeys: CryptoProviderScheme[EncryptionKeySpec] =
      CryptoProviderScheme(
        EncryptionKeySpec.EcP256,
        NonEmpty.mk(
          Set,
          EncryptionKeySpec.EcP256,
          EncryptionKeySpec.Rsa2048,
        ),
      )

    override def symmetric: CryptoProviderScheme[SymmetricKeyScheme] =
      CryptoProviderScheme(
        SymmetricKeyScheme.Aes128Gcm,
        NonEmpty.mk(Set, SymmetricKeyScheme.Aes128Gcm),
      )

    override def hash: CryptoProviderScheme[HashAlgorithm] =
      CryptoProviderScheme(HashAlgorithm.Sha256, NonEmpty.mk(Set, HashAlgorithm.Sha256))

    override def pbkdf: Option[CryptoProviderScheme[PbkdfScheme]] =
      Some(
        CryptoProviderScheme(PbkdfScheme.Argon2idMode1, NonEmpty.mk(Set, PbkdfScheme.Argon2idMode1))
      )

    override def supportedCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]] =
      NonEmpty(
        Set,
        CryptoKeyFormat.Raw,
        CryptoKeyFormat.DerX509Spki,
        CryptoKeyFormat.DerPkcs8Pki,
      )

    override def supportedCryptoKeyFormatsForProtocol(
        protocolVersion: ProtocolVersion
    ): NonEmpty[Set[CryptoKeyFormat]] =
      NonEmpty(
        Set,
        CryptoKeyFormat.Raw,
        CryptoKeyFormat.DerX509Spki,
        CryptoKeyFormat.DerPkcs8Pki,
      )

    override def supportedSignatureFormats: NonEmpty[Set[SignatureFormat]] =
      NonEmpty(
        Set,
        SignatureFormat.Der,
        SignatureFormat.Concat,
      )

    override def supportedSignatureFormatsForProtocol(
        protocolVersion: ProtocolVersion
    ): NonEmpty[Set[SignatureFormat]] =
      NonEmpty(
        Set,
        SignatureFormat.Der,
        SignatureFormat.Concat,
      )
  }

  /** The KMS crypto provider is based on the JCE crypto provider because the non-signing/encryption
    * part, as well as the public crypto operations (i.e., encrypting, or verifying a signature),
    * are implemented in software using the JCE.
    *
    * We select [[com.digitalasset.canton.crypto.SigningAlgorithmSpec.EcDsaSha256]] and
    * [[com.digitalasset.canton.crypto.EncryptionAlgorithmSpec.RsaOaepSha256]] as the default
    * signing/encryption algorithm specifications for a KMS provider. Neither AWS nor GCP KMS
    * supports `Ecies`. `EcDsaSha256` is the default for historical reasons, as AWS and GCP KMS
    * initially did not support `Ed25519`. The same applies to the key specifications. If the chosen
    * KMS supports other algorithms, such as `Ed25519`, the default scheme can be configured
    * accordingly.
    */
  case object Kms extends CryptoProvider {
    override def name: String = "KMS"

    override def signingAlgorithms: CryptoProviderScheme[SigningAlgorithmSpec] =
      CryptoProviderScheme(
        SigningAlgorithmSpec.EcDsaSha256,
        NonEmpty(
          Set,
          SigningAlgorithmSpec.Ed25519,
          SigningAlgorithmSpec.EcDsaSha256,
          SigningAlgorithmSpec.EcDsaSha384,
          SigningAlgorithmSpec.MlDsa65,
        ),
      )

    override def signingKeys: CryptoProviderScheme[SigningKeySpec] =
      CryptoProviderScheme(
        SigningKeySpec.EcP256,
        NonEmpty.mk(
          Set,
          SigningKeySpec.EcCurve25519,
          SigningKeySpec.EcP256,
          SigningKeySpec.EcP384,
          SigningKeySpec.EcSecp256k1,
          SigningKeySpec.MlDsa65,
        ),
      )

    override def encryptionAlgorithms: CryptoProviderScheme[EncryptionAlgorithmSpec] =
      CryptoProviderScheme(
        EncryptionAlgorithmSpec.RsaOaepSha256,
        NonEmpty.mk(
          Set,
          EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc,
          EncryptionAlgorithmSpec.RsaOaepSha256,
        ),
      )

    override def encryptionKeys: CryptoProviderScheme[EncryptionKeySpec] =
      CryptoProviderScheme(
        EncryptionKeySpec.Rsa2048,
        NonEmpty.mk(
          Set,
          EncryptionKeySpec.EcP256,
          EncryptionKeySpec.Rsa2048,
        ),
      )

    override def supportedCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]] =
      NonEmpty(
        Set,
        CryptoKeyFormat.Raw,
        CryptoKeyFormat.DerX509Spki,
        CryptoKeyFormat.DerPkcs8Pki,
      )

    override def supportedCryptoKeyFormatsForProtocol(
        protocolVersion: ProtocolVersion
    ): NonEmpty[Set[CryptoKeyFormat]] =
      NonEmpty(
        Set,
        CryptoKeyFormat.Raw,
        CryptoKeyFormat.DerX509Spki,
        CryptoKeyFormat.DerPkcs8Pki,
      )

    override def supportedSignatureFormats: NonEmpty[Set[SignatureFormat]] =
      NonEmpty(
        Set,
        SignatureFormat.Der,
        SignatureFormat.Concat,
      )

    override def supportedSignatureFormatsForProtocol(
        protocolVersion: ProtocolVersion
    ): NonEmpty[Set[SignatureFormat]] =
      NonEmpty(
        Set,
        SignatureFormat.Der,
        SignatureFormat.Concat,
      )

    override def symmetric: CryptoProviderScheme[SymmetricKeyScheme] = Jce.symmetric

    override def hash: CryptoProviderScheme[HashAlgorithm] = Jce.hash

    override def pbkdf: Option[CryptoProviderScheme[PbkdfScheme]] = Jce.pbkdf
  }
}
