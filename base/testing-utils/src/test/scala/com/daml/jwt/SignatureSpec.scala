// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.jwt

import com.auth0.jwt.algorithms.Algorithm
import org.scalactic.source
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.security.KeyPair
import java.security.interfaces.{ECPrivateKey, ECPublicKey, RSAPrivateKey, RSAPublicKey}
import java.security.spec.ECGenParameterSpec

class SignatureSpec extends AnyWordSpec with Matchers {
  import SignatureSpec.*

  "Jwt" when {

    "decoding a malformed token" should {
      "return a sanitized error" in {
        JwtDecoder.decode(Jwt("sensitive-invalid-token")) shouldBe Left(
          Error(Symbol("JwtDecoder.decode"), WithExecuteUnsafe.SanitizedMessage)
        )
      }
    }

    "using HMAC256 signatures" should {

      "work with a valid secret" in {
        val secret = "secret key"
        val jwtHeader = """{"alg": "HS256", "typ": "JWT"}"""
        val jwtPayload = """{"dummy":"dummy"}"""
        val jwt = DecodedJwt[String](jwtHeader, jwtPayload)

        val signedJwt = JwtSigner
          .HMAC256(secret)
          .sign(jwt)
          .assertRight
        val verifier = HMAC256Verifier(secret).assertRight
        verifier
          .verify(signedJwt)
          .assertRight
      }

      "fail with a correct signature but a different alg in the header" in {
        val secret = "secret key"
        // The signer computes a valid HS256 signature for the header and payload. Only alg is wrong.
        val signedJwt = JwtSigner
          .HMAC256(secret)
          .sign(DecodedJwt("""{"alg": "HS512", "typ": "JWT"}""", """{"dummy":"dummy"}"""))
          .assertRight
        val verifier = HMAC256Verifier(secret).assertRight
        verifier.verify(signedJwt) shouldBe Left(
          Error(Symbol("JwtVerifier.verify"), WithExecuteUnsafe.AlgorithmMismatchMessage)
        )
      }

      "work with just a payload" in {
        val secret = "secret key"
        val jwtPayload = """{"dummy":"dummy"}"""

        val signedJwt = JwtSigner
          .HMAC256(secret)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = HMAC256Verifier(secret).assertRight
        verifier
          .verify(signedJwt)
          .assertRight
      }

      "fail with an invalid secret" in {
        val secret = "secret key"
        val jwtPayload = """{"dummy":"dummy"}"""

        val signedJwt = JwtSigner
          .HMAC256(secret)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = HMAC256Verifier("invalid " + secret).assertRight

        verifier.verify(signedJwt) shouldBe Left(
          Error(Symbol("JwtVerifier.verify"), WithExecuteUnsafe.InvalidSignatureMessage)
        )
      }

      "fail with an expired token" in {
        val secret = "secret key"
        val expiredAt = java.time.Instant.now().minusSeconds(3600).getEpochSecond
        val jwtPayload = s"""{"dummy":"dummy","exp":$expiredAt}"""

        val signedJwt = JwtSigner
          .HMAC256(secret)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = HMAC256Verifier(secret).assertRight

        verifier.verify(signedJwt) shouldBe Left(
          Error(Symbol("JwtVerifier.verify"), WithExecuteUnsafe.TokenExpiredMessage)
        )
      }

      "fail with a token signed using a different algorithm" in {
        val kpg = java.security.KeyPairGenerator.getInstance("RSA")
        kpg.initialize(2048)
        val privateKey = kpg.generateKeyPair().getPrivate.asInstanceOf[RSAPrivateKey]

        val signedJwt = JwtSigner
          .RSA256(privateKey)
          .signPayload("""{"dummy":"dummy"}""")
          .assertRight
        val verifier = HMAC256Verifier("secret key").assertRight

        verifier.verify(signedJwt) shouldBe Left(
          Error(
            Symbol("JwtVerifier.verify"),
            WithExecuteUnsafe.AlgorithmMismatchMessage,
          )
        )
      }
    }

    "using RSA256 signatures" should {

      "work with a valid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("RSA")
        kpg.initialize(2048)
        val keyPair = kpg.generateKeyPair()
        val privateKey = keyPair.getPrivate.asInstanceOf[RSAPrivateKey]
        val publicKey = keyPair.getPublic.asInstanceOf[RSAPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""

        val signedJwt = JwtSigner
          .RSA256(privateKey)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = RSA256Verifier(publicKey).assertRight
        verifier
          .verify(signedJwt)
          .assertRight
      }

      "fail with an invalid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("RSA")
        kpg.initialize(2048)
        val keyPair1 = kpg.generateKeyPair()
        val privateKey = keyPair1.getPrivate.asInstanceOf[RSAPrivateKey]

        val keyPair2 = kpg.generateKeyPair()
        val publicKey = keyPair2.getPublic.asInstanceOf[RSAPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""

        val signedJwt = JwtSigner
          .RSA256(privateKey)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = RSA256Verifier(publicKey).assertRight
        verifier
          .verify(signedJwt)
          .swap
          .left
          .map(jwt => fail(s"JWT $jwt was unexpectedly verified"))
      }
    }

    "using ECDA256 signatures" should {
      "work with a valid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("EC")
        val ecGenParameterSpec = new ECGenParameterSpec("secp256r1")
        kpg.initialize(ecGenParameterSpec)
        val keyPair: KeyPair = kpg.generateKeyPair()

        val privateKey = keyPair.getPrivate.asInstanceOf[ECPrivateKey]
        val publicKey = keyPair.getPublic.asInstanceOf[ECPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""

        val signedJwt = JwtSigner
          .ES256(privateKey)
          .signPayload(jwtPayload)
          .assertRight
        val verifier = ECDSAVerifier(Algorithm.ECDSA256(publicKey, null)).assertRight
        verifier
          .verify(signedJwt)
          .assertRight
      }
      "fail with a invalid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("EC")
        val ecGenParameterSpec = new ECGenParameterSpec("secp256r1")
        kpg.initialize(ecGenParameterSpec)
        val keyPair1: KeyPair = kpg.generateKeyPair()

        val privateKey1 = keyPair1.getPrivate.asInstanceOf[ECPrivateKey]

        val keyPair2: KeyPair = kpg.generateKeyPair()
        val publicKey2 = keyPair2.getPublic.asInstanceOf[ECPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""
        val success = {
          val signedJwt = JwtSigner
            .ES256(privateKey1)
            .signPayload(jwtPayload)
            .assertRight
          val verifier = ECDSAVerifier(Algorithm.ECDSA256(publicKey2, null)).assertRight
          verifier
            .verify(signedJwt)
            .swap
            .left
            .map(jwt => fail(s"JWT $jwt was unexpectedly verified"))
        }

        success.isRight shouldBe true
      }
    }
    "using ECDSA512 signatures" should {
      "work with a valid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("EC")
        val ecGenParameterSpec = new ECGenParameterSpec("secp521r1")
        kpg.initialize(ecGenParameterSpec)
        val keyPair: KeyPair = kpg.generateKeyPair()

        val privateKey = keyPair.getPrivate.asInstanceOf[ECPrivateKey]
        val publicKey = keyPair.getPublic.asInstanceOf[ECPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""
        val signedJwt = JwtSigner
          .ES512(privateKey)
          .signPayload(jwtPayload)
          .assertRight

        val verifier = ECDSAVerifier(Algorithm.ECDSA512(publicKey, null)).assertRight
        verifier
          .verify(signedJwt)
          .assertRight
      }
      "fail with a invalid key" in {
        val kpg = java.security.KeyPairGenerator.getInstance("EC")
        val ecGenParameterSpec = new ECGenParameterSpec("secp521r1")
        kpg.initialize(ecGenParameterSpec)
        val keyPair1: KeyPair = kpg.generateKeyPair()

        val privateKey1 = keyPair1.getPrivate.asInstanceOf[ECPrivateKey]

        val keyPair2: KeyPair = kpg.generateKeyPair()
        val publicKey2 = keyPair2.getPublic.asInstanceOf[ECPublicKey]

        val jwtPayload = """{"dummy":"dummy"}"""
        val success = {
          val signedJwt = JwtSigner
            .ES512(privateKey1)
            .signPayload(jwtPayload)
            .assertRight
          val verifier = ECDSAVerifier(Algorithm.ECDSA512(publicKey2, null)).assertRight
          verifier
            .verify(signedJwt)
            .swap
            .left
            .map(jwt => fail(s"JWT $jwt was unexpectedly verified"))
        }

        success.isRight shouldBe true
      }
    }

  }
}

object SignatureSpec {

  private implicit final class AssertRight[A](private val ea: Either[Error, A]) extends AnyVal {
    def assertRight(implicit pos: source.Position) =
      ea.fold(e => org.scalatest.Assertions.fail(e.prettyPrint), identity)
  }

}
