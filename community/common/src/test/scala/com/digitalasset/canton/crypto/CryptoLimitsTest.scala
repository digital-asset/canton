// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.validation.ProtoUnvalidatedByteString
import com.google.protobuf.ByteString
import org.scalatest.EitherValues
import org.scalatest.wordspec.AnyWordSpec

class CryptoLimitsTest extends AnyWordSpec with BaseTest with EitherValues {

  private val pvv = testedProtocolVersionValidation

  "CryptoLimits wire validation" should {

    "successfully deserialize valid payloads through wired proto methods" in {
      // 1. Nonce (20 bytes domain standard)
      val validNonce = ProtoUnvalidatedByteString(ByteString.copyFrom(new Array[Byte](20)))
      Nonce.fromProtoPrimitive(pvv, validNonce).value

      // 2. SymmetricKey (AES-128 expects 16 bytes)
      val validKeyProto = v30.SymmetricKey(
        format = v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_RAW,
        key = ByteString.copyFrom(new Array[Byte](16)),
        scheme = v30.SymmetricKeyScheme.SYMMETRIC_KEY_SCHEME_AES128GCM,
      )
      SymmetricKey.fromProtoV30(pvv, validKeyProto).value

      // 3. Hash (build a real hash, then deserialize it)
      val actualHash = Hash.digest(
        HashPurpose.AuthenticationToken,
        ByteString.copyFromUtf8("test"),
        HashAlgorithm.Sha256,
      )
      val validHashBytes = ProtoUnvalidatedByteString(actualHash.getCryptographicEvidence)
      Hash.fromProtoPrimitive(pvv, validHashBytes, "hash").value
    }

    "reject invalid UntypedVersionedMessage envelopes in CryptoKeyPair.fromByteString" in {
      import com.digitalasset.canton.ProtoDeserializationError.{FieldNotSet, InvariantViolation}
      import com.digitalasset.canton.version.v1.UntypedVersionedMessage

      val unsupportedVersion = ProtoUnvalidatedByteString(
        UntypedVersionedMessage(
          UntypedVersionedMessage.Wrapper.Data(ByteString.EMPTY),
          version = 99,
        ).toByteString
      )
      CryptoKeyPair.fromByteString(pvv, unsupportedVersion).left.value shouldBe a[
        InvariantViolation
      ]

      val missingData = ProtoUnvalidatedByteString(
        UntypedVersionedMessage(
          UntypedVersionedMessage.Wrapper.Empty,
          version = 30,
        ).toByteString
      )
      CryptoKeyPair.fromByteString(pvv, missingData).left.value shouldBe a[FieldNotSet]
    }

    /*
     * TODO(#35622): Re-enable when CryptoLimits are tightened from PositiveInt.MaxValue
     *
     * "reject oversized payloads when validating at target PV" in {
     *   val oversizedNonce = ProtoUnvalidatedByteString(ByteString.copyFrom(new Array[Byte](129)))
     *   Nonce.fromProtoPrimitive(pvv, oversizedNonce).isLeft shouldBe true
     *
     *   val oversizedKeyProto = v30.SymmetricKey(
     *     format = v30.CryptoKeyFormat.CRYPTO_KEY_FORMAT_RAW,
     *     key = ByteString.copyFrom(new Array[Byte](1025)),
     *     scheme = v30.SymmetricKeyScheme.SYMMETRIC_KEY_SCHEME_AES128GCM,
     *   )
     *   SymmetricKey.fromProtoV30(pvv, oversizedKeyProto).isLeft shouldBe true
     *
     *   val oversizedHash = ProtoUnvalidatedByteString(ByteString.copyFrom(new Array[Byte](64 * 1024 + 1)))
     *   Hash.fromProtoPrimitive(pvv, oversizedHash, "hash").isLeft shouldBe true
     * }
     */
  }
}
