// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.nightly

import com.digitalasset.canton.annotations.RequiresExternalKms
import com.digitalasset.canton.config.KmsConfig
import com.digitalasset.canton.crypto.kms.Kms
import com.digitalasset.canton.crypto.kms.KmsError.{KmsDeleteKeyError, KmsKeyDisabledError}
import com.digitalasset.canton.crypto.kms.aws.AwsKms
import com.digitalasset.canton.crypto.provider.kms.HasPredefinedAwsKmsKeys
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.digitalasset.canton.tracing.{NoReportingTracerProvider, TraceContext}
import com.digitalasset.canton.util.ResourceUtil
import com.digitalasset.canton.util.Thereafter.syntax.*
import org.scalatest.wordspec.FixtureAsyncWordSpec
import org.slf4j.event.Level.INFO
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.kms.KmsAsyncClient
import software.amazon.awssdk.services.kms.model.ListResourceTagsRequest

import scala.jdk.CollectionConverters.*
import scala.jdk.FutureConverters.*

@RequiresExternalKms
class AwsKmsTest extends FixtureAsyncWordSpec with ExternalKmsTest with HasPredefinedAwsKmsKeys {
  override type KmsType = AwsKms

  override protected def supportedSchemes: Kms.SupportedSchemes = AwsKms

  override protected def reportsInvalidCiphertext: Boolean = true

  override protected def defaultKmsConfig: KmsConfig.Aws =
    KmsConfig.Aws.defaultTestConfig

  override protected def newKms(config: KmsConfig.Aws = defaultKmsConfig) =
    AwsKms
      .create(
        config,
        timeouts,
        loggerFactory,
        NoReportingTracerProvider,
      )
      .valueOrFail("create AWS KMS client")

  "AWS KMS" must {
    behave like kms()
    behave like externalKms(
      wrongKmsConfig = KmsConfig.Aws(
        region = "wrong-region"
      )
    )

    "create MULTI-REGION symmetric key, encrypt/decrypt and delete that key" in { _ =>
      ResourceUtil.withResourceM(newKms(KmsConfig.Aws.multiRegionTestConfig)) { kms =>
        for {
          keyIdMulti <- kms
            .generateSymmetricEncryptionKey()
            .valueOrFail("create KMS key")
            .failOnShutdown
          keyExists <- keyActivenessCheckAndDelete(kms, keyIdMulti).failOnShutdown
        } yield keyExists.left.value shouldBe a[KmsKeyDisabledError]
      }
    }

    "create symmetric keys with custom tags" in { _ =>
      val customTags = Map("environment" -> "test", "owner" -> "canton-nightly")
      val config = KmsConfig.Aws.defaultTestConfig.copy(customTags = customTags)

      ResourceUtil.withResourceM(KmsAsyncClient.builder.region(Region.of(config.region)).build()) {
        kmsClient =>
          ResourceUtil
            .withResourceM(newKms(config)) { kms =>
              for {
                keyId <- kms
                  .generateSymmetricEncryptionKey()
                  .valueOrFail("create KMS key")
                assertion <- eventually()(
                  FutureUnlessShutdown
                    .outcomeF(
                      kmsClient
                        .listResourceTags(
                          ListResourceTagsRequest.builder
                            .keyId(keyId.unwrap)
                            .build()
                        )
                        .asScala
                        .map(_.tags().asScala.map(tag => tag.tagKey() -> tag.tagValue()).toMap)
                    )
                    .map(_ should contain allElementsOf customTags)
                ).thereafterF(_ => kms.deleteKey(keyId).valueOrFailShutdown("delete key"))
              } yield assertion
            }
            .failOnShutdown
      }
    }

    "log requests and responses with trace contexts" in { fixture =>
      ResourceUtil.withResourceM(newKms(KmsConfig.Aws.testConfigWithAudit)) { kms =>
        TraceContext.withNewTraceContext("awk_kms") { tc =>
          val traceId = tc.traceId.value

          def checkTraceId(le: LogEntry) = le.mdc.get("trace-id").value shouldBe traceId

          loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(INFO))(
            for {
              // Run a request that will fail to test that we log on failed requests as well
              deleteKeyFailed <- kms
                .deleteKey(kmsKeyIdWrong)(executionContext, tc)
                .value
                .failOnShutdown

              // Run a successful encrypt / decrypt tests
              symmetricKeyId <- kmsSymmetricEncryptionKeyId.failOnShutdown
              _ <- encryptDecryptSymmetricTest(kms, symmetricKeyId, tc = tc).failOnShutdown
              signingKey <- kmsSigningKey.failOnShutdown
              _ <- signVerifyTest(fixture.pureCrypto, kms, signingKey, tc = tc).failOnShutdown
            } yield {
              kms.close()
              deleteKeyFailed.left.value shouldBe a[KmsDeleteKeyError]
            },
            LogEntry.assertLogSeq(
              Seq(
                (
                  le => {
                    // Logged by the KMS retry wrapper once the failed delete bubbles up
                    le.warningMessage should (include("KMS operation") and include(
                      "deleting key"
                    ) and include("key_wrong_id"))
                    checkTraceId(le)
                  },
                  "failed delete operation",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      // Make sure plaintext is not logged
                      "SignRequest"
                    ) and not include plainTextData)
                    checkTraceId(le)
                  },
                  "signing request",
                ),
                (
                  le => {
                    le.infoMessage should include(
                      "GetPublicKeyRequest"
                    )
                    checkTraceId(le)
                  },
                  "get public key request",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      "Received response"
                    ) and include("GetPublicKeyResponse") and not include plainTextData)
                    checkTraceId(le)
                  },
                  "get public key response",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      "Received response"
                    ) and include("SignResponse") and not include plainTextData)
                    checkTraceId(le)
                  },
                  "signing response",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      // Make sure plaintext is not logged
                      "EncryptRequest"
                    ) and not include plainTextData)
                    checkTraceId(le)
                  },
                  "encrypt request",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      "Received response"
                    ) and include("EncryptResponse") and not include plainTextData and include(
                      "** Ciphertext placeholder **"
                    ))
                    checkTraceId(le)
                  },
                  "encrypt response",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      // Make sure plaintext is not logged
                      "DecryptRequest"
                    ) and not include plainTextData and include(
                      "** Ciphertext placeholder **"
                    ))
                    checkTraceId(le)
                  },
                  "decrypt request",
                ),
                (
                  le => {
                    le.infoMessage should include(
                      // Make sure plaintext is not logged
                      "DeleteKeyRequest"
                    )
                    checkTraceId(le)
                  },
                  "delete key request",
                ),
                (
                  le => {
                    le.infoMessage should (include(
                      "Received response"
                    ) and include("DecryptResponse") and not include plainTextData)
                    checkTraceId(le)
                  },
                  "decrypt response",
                ),
                (
                  le => {
                    le.warningMessage should (include("Request") and include("failed"))
                    le.throwable.value.getMessage should include("Invalid keyId 'key_wrong_id'")
                    checkTraceId(le)
                  },
                  "failed delete response",
                ),
                (
                  le => {
                    // Logged by `kms.close()` above, which is inside the suppression window
                    le.infoMessage should (include("aws-kms") and include("Component is closed"))
                  },
                  "component closed",
                ),
              )
            ),
          )
        }
      }
    }
  }
}
