// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.validation.ValidationParam
import com.digitalasset.canton.version.ProtocolVersion

/** Centralized static upper-bound limits for wire deserialization and DoS protection across
  * Canton's crypto module.
  */
object CryptoLimits {

  // TODO(#35622): Replace MaxValue with actual crypto limits in future PR
  // private val TargetPV = ProtocolVersion.nextValidationBoundPV

  // --- Symmetric & Password-Based Encryption ---
  /** Upper bound for raw symmetric key bytes (AES-128 / AES-256). */
  val MaxSymmetricKeySizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for random salt bytes in key derivation (PBKDF / Argon2id). */
  val MaxSaltSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for asymmetric ciphertexts (ECIES / RSA OAEP), capped at max gRPC frame limit. */
  val MaxAsymmetricCiphertextSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for password-based encrypted ciphertexts (wraps arbitrary exported payloads such
    * as key pairs or topology files).
    */
  val MaxPasswordBasedCiphertextSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  // --- Asymmetric Encryption Keys ---
  /** Upper bound for encryption public key bytes (EC-P256, RSA-2048/4096, ML-KEM). */
  val MaxEncryptionPublicKeySizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for serialized key pair bytes (public + private key + protobuf metadata). Gives ~2
    * KB buffer for protobuf metadata over the 64 KB + 64 KB keys.
    */
  val MaxKeyPairSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for encryption private key bytes (EC-P256, RSA-2048/4096, ML-KEM). */
  val MaxEncryptionPrivateKeySizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  // --- Signing Keys & Signatures ---
  /** Upper bound for signing public key bytes (Ed25519, EC-P256/P384/secp256k1, ML-DSA-65). */
  val MaxSigningPublicKeySizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for signing private key bytes (Ed25519, EC-P256/P384/secp256k1, ML-DSA-65). */
  val MaxSigningPrivateKeySizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Upper bound for raw signature bytes (classical, session key delegation, ML-DSA-65). */
  val MaxSignatureSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  // --- Hashes & Digests ---
  /** Upper bound for serialized hash bytes (SHA-256 / SHA-512 multi-hashes). */
  val MaxHashSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)

  /** Generous Layer 1 protobuf wire bound for nonces (exact expected domain length is 20 bytes). */
  val MaxNonceSizeBytes: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.minimum -> PositiveInt.MaxValue)
}
