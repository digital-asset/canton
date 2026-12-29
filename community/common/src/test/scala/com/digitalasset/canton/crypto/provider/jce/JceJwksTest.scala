// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.provider.jce

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.util.HexString
import com.google.protobuf.ByteString
import io.circe.Json
import org.bouncycastle.asn1.edec.EdECObjectIdentifiers
import org.bouncycastle.asn1.nist.NISTObjectIdentifiers
import org.bouncycastle.asn1.x509.{AlgorithmIdentifier, SubjectPublicKeyInfo}
import org.bouncycastle.jcajce.interfaces.EdDSAPublicKey
import org.scalatest.wordspec.AsyncWordSpec

import java.util.Base64

// The bulk of the tests for JceJwks are in JceCryptoTest.  This contains a few
// extra tests that don't exercise the main Crypto API.
class JceJwksTest extends AsyncWordSpec with BaseTest {

  // The Ed25519 example key from RFC 8037 appendix A.1:
  // <https://datatracker.ietf.org/doc/html/rfc8037#appendix-A.1>.
  private lazy val ed25519ExampleFromRfc8037Raw = HexString
    .parse("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
    .value
  private lazy val ed25519ExampleFromRfc8037Pub = SigningPublicKey
    .create(
      CryptoKeyFormat.DerX509Spki,
      ByteString.copyFrom(
        new SubjectPublicKeyInfo(
          new AlgorithmIdentifier(EdECObjectIdentifiers.id_Ed25519),
          ed25519ExampleFromRfc8037Raw,
        ).getEncoded
      ),
      SigningKeySpec.EcCurve25519,
      SigningKeyUsage.ProtocolOnly,
    )
    .valueOrFail("create public key")

  "JceJwks" must {

    "match the example RSA JWK Thumbprint from RFC 7638" in {
      JceJwks.thumbprint(
        Map(
          "e" -> Json.fromString("AQAB"),
          "kty" -> Json.fromString("RSA"),
          "n" -> Json.fromString(
            "0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw"
          ),
        )
      ) shouldBe "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs"
    }

    "match the example Ed25519 JWK Thumbprint from RFC 8037" in {
      val jwk = JceJwks
        .toJwk(ed25519ExampleFromRfc8037Pub)
        .valueOrFail("toJwk")
        .toJsonObject
      jwk.get("kid") shouldBe Some(Json.fromString("kPrK_qmxVWaYVA9wwBF6Iuo3vVzz7TxHCTwXBygrS4k"))
      withClue("alg=EdDSA is deprecated, use alg=Ed25519") {
        jwk.get("alg") shouldBe Some(Json.fromString("Ed25519"))
      }
    }

    // The ML-DSA-65 example JWK from RFC 9964 appendix A:
    // <https://datatracker.ietf.org/doc/html/rfc9964#appendix-A>.
    val rfc9964Kid = "Suiu29qbfuaBaR4Ats-c6XQBePB_OpAxAwcTR_0KXVM"
    val rfc9964Pub =
      "QksvJn5Y1bO0TXGs_Gpla7JpUNV8YdsciAvPof6rRD8JQquL2619cIq7w1YHj22ZolInH-YsdAkeuUr7m5JkxQqIjg3-2AzV" +
        "-yy9NmfmDVOevkSTAhnNT67RXbs0VaJkgCufSbzkLudVD-_91GQqVa3mk4aKRgy-wD9PyZpOMLzP-opHXlOVOWZ067galJN1" +
        "h4gPbb0nvxxPWp7kPN2LDlOzt_tJxzrfvC1PjFQwNSDCm_l-Ju5X2zQtlXyJOTZSLQlCtB2C7jdyoAVwrftUXBFDkisElvgm" +
        "oKlwBks23fU0tfjhwc0LVWXqhGtFQx8GGBQ-zol3e7P2EXmtIClf4KbgYq5u7Lwu848qwaItyTt7EmM2IjxVth64wHlVQruy" +
        "3GXnIurcaGb_qWg764qZmteoPl5uAWwuTDX292Sa071S7GfsHFxue5lydxIYvpVUu6dyfwuExEubCovYMfz_LJd5zNTKMMat" +
        "dbBJg-Qd6JPuXznqc1UYC3CccEXCLTOgg_auB6EUdG0b_cy-5bkEOHm7Wi4SDipGNig_ShzUkkot5qSqPZnd2I9IqqToi_0e" +
        "p2nYLBB3ny3teW21Qpccoom3aGPt5Zl7fpzhg7Q8zsJ4sQ2SuHRCzgQ1uxYlFx21VUtHAjnFDSoMOkGyo4gH2wcLR7-z59EP" +
        "PNl51pljyNefgCnMSkjrBPyz1wiET-uqi23f8Bq2TVk1jmUFxOwdfLsU7SIS30WOzvwD_gMDexUFpMlEQyL1-Y36kaTLjEWG" +
        "Ci2tx1FTULttQx5JpryPW6lW5oKw5RMyGpfRliYCiRyQePYqipZGoxOHpvCWhCZIN4meDY7H0RxWWQEpiyCzRQgWkOtMViwa" +
        "o6Jb7wZWbLNMebwLJeQJXWunk-gTEeQaMykVJobwDUiX-E_E7fSybVRTZXherY1jrvZKh8C5Gi5VADg5Vs319uN8-dVILRyO" +
        "OlvjjxclmsRcn6HEvTvxd9MS7lKm2gI8BXIqhzgnTdqNGwTpmDHPV8hygqJWxWXCltBSSgY6OkGkioMAmXjZjYq_Ya9o6AE7" +
        "WU_hUdm-wZmQLExwtJWEIBdDxrUxA9L9JL3weNyQtaGItPjXcheZiNBBbJTUxXwIYLnXtT1M0mHzMqGFFWXVKsN_AIdHyv4y" +
        "DzY9m-tuQRfbQ_2K7r5eDOL1Tj8DZ-s8yXG74MMBqOUvlglJNgNcbuPKLRPbSDoN0E3BYkfeDgiUrXy34a5-vU-PkAWCsgAh" +
        "539wJUUBxqw90V1Du7eTHFKDJEMSFYwusbPhEX4ZTwoeTHg--8Ysn4HCFWLQ00pfBCteqvMvMflcWwVfTnogcPsJb1bEFVSc" +
        "3nTzhk6Ln8J-MplyS0Y5mGBEtVko_WlyeFsoDCWj4hqrgU7L-ww8vsCRSQfskH8lodiLzj0xmugiKjWUXbYq98x1zSnB9dmP" +
        "y5P3UNwwMQdpebtR38N9I-jup4Bzok0-JsaOe7EORZ8ld7kAgDWa4K7BAxjc2eD540Apwxs-VLGFVkXbQgYYeDNG2tW1Xt20" +
        "-XezJqZVUl6-IZXsqc7DijwNInO3fT5o8ZAcLKUUlzSlEXe8sIlHaxjLoJ-oubRtlKKUbzWOHeyxmYZSxYqQhSQj4sheedGX" +
        "JEYWJ-Y5DRqB-xpy-cftxL10fdXIUhe1hWFBAoQU3b5xRY8KCytYnfLhsFF4O49xhnax3vuumLpJbCqTXpLureoKg5PvWfnp" +
        "FPB0P-ZWQN35mBzqbb3ZV6U0rU55DvyXTuiZOK2Z1TxbaAd1OZMmg0cpuzewgueV-Nh_UubIqNto5RXCd7vqgqdXDUKAiWyY" +
        "egYIkD4wbGMqIjxV8Oo2ggOcSj9UQPS1rD5u0rLckAzsxyty9Q5JsmKa0w8Eh7Jwe4Yob4xPVWWbJfm916avRgzDxXo5gmY7" +
        "txdGFYHhlolJKdhBU9h6f0gtKEtbiUzhp4IWsqAR8riHQs7lLVEz6P537a4kL1r5FjfDf_yjJDBQmy_kdWMDqaNln-MlKK8e" +
        "ENjUO-qZGy0Ql4bMZtNbHXjfJUuSzapA-RqYfkqSLKgQUOW8NTDKhUk73yqCU3TQqDEKaGAoTsPscyMm7u_8QrvUK8kbc-Xn" +
        "xrWZ0BZJBjdinzh2w-QvjbWQ5mqFp4OMgY94__tIU8vvCUNJiYA1RdyodlfPfH5-avpxOCvBD6C7ZIDyQ-6huGEQEAb6DP8y" +
        "dWIZQ8xY603DoEKKXkJWcP6CJo3nHFEdj_vcEbDQ-WESDpcQFa1fRIiGuALj-sEWcjGdSHyE8QATOcuWl4TLVzRPKAf4tCXx" +
        "1zyvhJbXQu0jf0yfzVpOhPun4n-xqK4SxPBCeuJOkQ2VG9jDXWH4pnjbAcrqjveJqVti7huMXTLGuqU2uoihBw6mGqu_WSlO" +
        "P2-XTEyRyvxbv2t-z9V6GPt1V9ceBukA0oGwtJqgD-q7NXFK8zhw7desI5PZMXf3nuVgbJ3xdvAlzkmm5f9RoqQS6_hqwPQE" +
        "cclq1MEZ3yML5hc99TDtZWy9gGkhR0Hs3QJxxgP7bEqGFP-HjTPnJsrGaT6TjKP7qCxJlcFKLUr5AU_kxMULeUysWWtSGJ9m" +
        "pxBvsyW1Juo"

    "match the example ML-DSA-65 JWK Thumbprint from RFC 9964" in {
      // The thumbprint of an AKP key is computed over alg, kty and pub (RFC 9964 section 6).
      JceJwks.thumbprint(
        Map(
          "alg" -> Json.fromString("ML-DSA-65"),
          "kty" -> Json.fromString("AKP"),
          "pub" -> Json.fromString(rfc9964Pub),
        )
      ) shouldBe rfc9964Kid
    }

    "convert the ML-DSA-65 example public key from RFC 9964 to the example JWK" in {
      // The RFC gives the raw FIPS 204 public key, while Canton stores it as X.509 SPKI.
      val spki = new SubjectPublicKeyInfo(
        new AlgorithmIdentifier(NISTObjectIdentifiers.id_ml_dsa_65),
        Base64.getUrlDecoder.decode(rfc9964Pub),
      )
      val publicKey = SigningPublicKey
        .create(
          CryptoKeyFormat.DerX509Spki,
          ByteString.copyFrom(spki.getEncoded),
          SigningKeySpec.MlDsa65,
          SigningKeyUsage.ProtocolOnly,
        )
        .valueOrFail("create public key")

      JceJwks.toJwk(publicKey).valueOrFail("toJwk").toJsonObject shouldBe Map(
        "kid" -> Json.fromString(rfc9964Kid),
        "kty" -> Json.fromString("AKP"),
        "alg" -> Json.fromString("ML-DSA-65"),
        "pub" -> Json.fromString(rfc9964Pub),
        "use" -> Json.fromString("sig"),
      )
    }

    // BouncyCastle only returns a key implementing [[java.security.interfaces.EdECPublicKey]] ONLY
    // if its multi-release classes (META-INF/versions/15) are active. This is not the case for the
    // fat jar we produce for canton.
    //
    // However, these keys always implement the [[org.bouncycastle.jcajce.interfaces.EdDSAPublicKey]]
    // interface.
    //
    // This test reproduces the same error by mimicking such an implementation.
    "convert an Ed25519 key that only implements the BouncyCastle EdDSAPublicKey interface" in {
      final case class BcEd25519(pointEncoding: Array[Byte]) extends EdDSAPublicKey {
        override def getPointEncoding: Array[Byte] = pointEncoding
        override def getAlgorithm: String = "Ed25519"
        override def getFormat: String = "X.509"
        override def getEncoded: Array[Byte] = throw new UnsupportedOperationException()
      }

      val attributes =
        JceJwks.JwkFactory.EcCurve25519.additionalAttributes(
          BcEd25519(ed25519ExampleFromRfc8037Raw)
        )
      attributes shouldBe Right(
        Map(
          "crv" -> Json.fromString("Ed25519"),
          "x" -> Json.fromString("11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"),
        )
      )
    }
  }
}
