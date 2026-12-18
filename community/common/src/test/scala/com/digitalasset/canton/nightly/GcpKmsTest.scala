// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.nightly

import com.digitalasset.canton.annotations.RequiresExternalKms
import com.digitalasset.canton.config.KmsConfig
import com.digitalasset.canton.crypto.kms.Kms
import com.digitalasset.canton.crypto.kms.KmsError.{
  KmsDecryptError,
  KmsInvalidCiphertextError,
  KmsKeyDisabledError,
}
import com.digitalasset.canton.crypto.kms.gcp.GcpKms
import com.digitalasset.canton.crypto.provider.kms.HasPredefinedGcpKmsKeys
import com.digitalasset.canton.util.{ByteString256, ResourceUtil}
import com.google.protobuf.ByteString
import org.scalatest.wordspec.FixtureAsyncWordSpec

@RequiresExternalKms
class GcpKmsTest extends FixtureAsyncWordSpec with HasPredefinedGcpKmsKeys with ExternalKmsTest {
  override type KmsType = GcpKms

  override protected def supportedSchemes: Kms.SupportedSchemes = GcpKms

  override protected def reportsInvalidCiphertext: Boolean = true

  override protected def defaultKmsConfig: KmsConfig.Gcp =
    KmsConfig.Gcp.defaultTestConfig

  override protected def newKms(config: KmsConfig.Gcp = defaultKmsConfig): GcpKms =
    GcpKms
      .create(config, timeouts, loggerFactory)
      .valueOrFail("create GCP KMS client")

  "GCP KMS" must {
    behave like kms()
    behave like externalKms(
      wrongKmsConfig = KmsConfig.Gcp(
        locationId = "wrong-region",
        projectId = "",
        keyRingId = "",
      )
    )

    "create MULTI-REGION symmetric key, encrypt/decrypt and delete that key" in { _ =>
      ResourceUtil.withResourceM(newKms(KmsConfig.Gcp.multiRegionTestConfig)) { kms =>
        for {
          keyIdMulti <- kms
            .generateSymmetricEncryptionKey()
            .valueOrFail("create KMS key")
            .failOnShutdown
          keyExists <- keyActivenessCheckAndDelete(kms, keyIdMulti).failOnShutdown
        } yield keyExists.left.value shouldBe a[KmsKeyDisabledError]
      }
    }

    // Canary test: Canton recognizes a malformed ciphertext by the error message GCP returns, as GCP
    // has no structured signal for it. If this test fails, GCP changed the message and the error
    // classification in the decryption code must be updated.
    "report a malformed ciphertext as `INVALID_ARGUMENT: Decryption failed.`" in { _ =>
      ResourceUtil.withResourceM(newKms()) { kms =>
        for {
          key <- kmsAsymmetricEncryptionKey.failOnShutdown
          malformed = ByteString256
            .create(ByteString.copyFrom(Array.fill[Byte](256)(0x42)))
            .valueOrFail("ciphertext does not conform with bound")
          result <- kms
            .decryptAsymmetric(key.keyId, malformed, key.encryptionAlgorithmSpec)
            .value
            .failOnShutdown
        } yield {
          val err = result.left.value
          err shouldBe a[KmsInvalidCiphertextError]
          err.asInstanceOf[KmsInvalidCiphertextError].reason should (include("INVALID_ARGUMENT") and
            include("Decryption failed."))
        }
      }
    }

    "not report a decryption with a non-existent key as `Decryption failed.`" in { _ =>
      ResourceUtil.withResourceM(newKms()) { kms =>
        for {
          key <- kmsAsymmetricEncryptionKey.failOnShutdown
          malformed = ByteString256
            .create(ByteString.copyFrom(Array.fill[Byte](256)(0x42)))
            .valueOrFail("ciphertext does not conform with bound")
          result <- kms
            .decryptAsymmetric(
              kmsKeyIdWrong,
              malformed,
              key.encryptionAlgorithmSpec,
            )
            .value
            .failOnShutdown
        } yield {
          val err = result.left.value
          err shouldBe a[KmsDecryptError]
          err.asInstanceOf[KmsDecryptError].reason should not include "Decryption failed."
        }
      }
    }
  }

}
