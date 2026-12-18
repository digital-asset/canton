// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.auth

import com.daml.jwt.{JwksUrl, JwtVerifier, WithExecuteUnsafe}
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.user.IdentityProviderConfig
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import org.scalatest.wordspec.AsyncWordSpec

import scala.concurrent.Future

class IdentityProviderAwareAuthServiceSpec
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext {

  private val authService = new IdentityProviderAwareAuthService(
    identityProviderConfigLoader = new IdentityProviderConfigLoader {
      override def getIdentityProviderConfig(issuer: String)(implicit
          loggingContext: LoggingContextWithTrace
      ): Future[IdentityProviderConfig] =
        Future.failed(new IllegalStateException("unexpected identity provider config lookup"))
    },
    jwtVerifierLoader = new JwtVerifierLoader {
      override def loadJwtVerifier(jwksUrl: JwksUrl, keyId: Option[String]): Future[JwtVerifier] =
        Future.failed(new IllegalStateException("unexpected JWT verifier lookup"))
    },
    loggerFactory = loggerFactory,
    enableScopeOnlyJwt = false,
  )

  "IdentityProviderAwareAuthService" should {
    "not expose raw decoding errors of a malformed token" in {
      authService
        .decodeToken(Some("Bearer sensitive-invalid-token"), "test-service")
        .map(
          _ shouldBe AuthService.Result(
            ClaimSet.Unauthenticated,
            Some(s"Failed to authorize the token: ${WithExecuteUnsafe.SanitizedMessage}"),
          )
        )
    }
  }
}
