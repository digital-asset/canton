// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.kms.gcp

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class GcpKmsTest extends AnyWordSpec with Matchers {

  "GcpKms.isTransientCredentialRefreshFailure" should {
    "detect a failed subject token fetch in the cause chain" in {
      // A GitHub OIDC 504 only shows in the cause, the outer message names no reason
      val tokenFetch = new java.io.IOException(
        "Error getting subject token from metadata server: 504 Gateway Timeout"
      )
      val refresh = new java.io.IOException("Unable to refresh sourceCredentials", tokenFetch)
      val outer =
        new RuntimeException("UNAUTHENTICATED: Failed computing credential metadata", refresh)

      GcpKms.isTransientCredentialRefreshFailure(outer) shouldBe true
    }

    "not retry a plain UNAUTHENTICATED error" in {
      // A wrong or revoked credential is permanent, a retry only delays the failure
      val outer = new RuntimeException("UNAUTHENTICATED: Failed computing credential metadata")

      GcpKms.isTransientCredentialRefreshFailure(outer) shouldBe false
    }

    "not retry a failed source credential refresh without a subject token failure" in {
      // A revoked source credential also reports this message and is permanent
      val refresh = new java.io.IOException("Unable to refresh sourceCredentials")
      val outer =
        new RuntimeException("UNAUTHENTICATED: Failed computing credential metadata", refresh)

      GcpKms.isTransientCredentialRefreshFailure(outer) shouldBe false
    }

    "handle a throwable without a message" in {
      GcpKms.isTransientCredentialRefreshFailure(new RuntimeException()) shouldBe false
    }
  }
}
