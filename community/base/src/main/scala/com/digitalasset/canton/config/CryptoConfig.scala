// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import com.digitalasset.canton.crypto.{
  CryptoSpec,
  EncryptionAlgorithmSpec,
  EncryptionKeySpec,
  HashAlgorithm,
  PbkdfScheme,
  SigningAlgorithmSpec,
  SigningKeySpec,
  SymmetricKeyScheme,
}
import com.digitalasset.nonempty.NonEmpty

final case class CryptoProviderScheme[S <: CryptoSpec](default: S, supported: NonEmpty[Set[S]]) {
  require(supported.contains(default))

  /** The supported schemes that are experimental. */
  def experimental: Set[S] = supported.filter(_.experimental)

  /** The supported schemes that are post-quantum cryptography (PQC) schemes. */
  def pqc: Set[S] = supported.filter(_.pqc)
}

/** Configures the optional default and allowed schemes of kind S.
  *
  * @param default
  *   The optional scheme to use. If none is specified, use the provider's default scheme of kind S.
  * @param allowed
  *   The optional allowed schemes to use. If none is specified, all the provider's supported
  *   schemes of kind S are allowed.
  */
final case class CryptoSchemeConfig[S](
    default: Option[S] = None,
    allowed: Option[NonEmpty[Set[S]]] = None,
)

/** Stores the configuration of the signing scheme.
  *
  * @param algorithms
  *   the algorithm specifications
  * @param keys
  *   the key specifications
  */
final case class SigningSchemeConfig(
    algorithms: CryptoSchemeConfig[SigningAlgorithmSpec] = CryptoSchemeConfig(),
    keys: CryptoSchemeConfig[SigningKeySpec] = CryptoSchemeConfig(),
)

/** Stores the configuration of the encryption scheme.
  *
  * @param algorithms
  *   the algorithm specifications
  * @param keys
  *   the key specifications
  */
final case class EncryptionSchemeConfig(
    algorithms: CryptoSchemeConfig[EncryptionAlgorithmSpec] = CryptoSchemeConfig(),
    keys: CryptoSchemeConfig[EncryptionKeySpec] = CryptoSchemeConfig(),
)

/** Cryptography configuration.
  * @param provider
  *   the crypto provider implementation to use
  * @param signing
  *   the signing key scheme configuration
  * @param encryption
  *   the encryption scheme configuration
  * @param symmetric
  *   the symmetric key scheme configuration
  * @param hash
  *   the hash algorithm configuration
  * @param pbkdf
  *   the password-based key derivation function configuration
  * @param kms
  *   optional support for a KMS
  * @param sessionSigningKeys
  *   session signing keys' configuration
  * @param privateKeyStore
  *   private key store configuration to allow for encrypted key storage
  * @param parallelism
  *   Maximum number of cryptographic operations (e.g., signature verifications) that can be
  *   performed in parallel.
  * @param enableExperimental
  *   Whether to enable experimental cryptographic schemes. Should not be used in production
  *   environments.
  */
final case class CryptoConfig(
    provider: CryptoProvider = CryptoProvider.Jce,
    signing: SigningSchemeConfig = SigningSchemeConfig(),
    encryption: EncryptionSchemeConfig = EncryptionSchemeConfig(),
    symmetric: CryptoSchemeConfig[SymmetricKeyScheme] = CryptoSchemeConfig(),
    hash: CryptoSchemeConfig[HashAlgorithm] = CryptoSchemeConfig(),
    pbkdf: CryptoSchemeConfig[PbkdfScheme] = CryptoSchemeConfig(),
    kms: Option[KmsConfig] = None,
    sessionSigningKeys: SessionSigningKeysConfig = SessionSigningKeysConfig.disabled,
    privateKeyStore: PrivateKeyStoreConfig = PrivateKeyStoreConfig(),
    parallelism: CryptoParallelismConfig = CryptoParallelismConfig(),
    enableExperimental: Boolean = false,
)
