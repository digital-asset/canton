// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.daml.jwt

import com.auth0.jwt.algorithms.Algorithm
import org.bouncycastle.asn1.{ASN1Integer, ASN1Sequence}
import org.bouncycastle.jce.provider.BouncyCastleProvider
import org.bouncycastle.util.BigIntegers

import java.nio.charset.Charset
import java.security.interfaces.{ECPrivateKey, EdECPrivateKey, RSAPrivateKey}
import java.security.{PrivateKey, Signature}

trait JwtSigner {

  /** Kept for backwards-compat with older tests, prefer signPayload. */
  def sign(jwt: DecodedJwt[String]): Either[Error, Jwt]

  def alg: String
  def kid: Option[String]

  final def signPayload(payload: String): Either[Error, Jwt] = {
    val header = kid match {
      case Some(keyId) => s"""{"alg": "$alg", "typ": "JWT", "kid": "$keyId"}"""
      case None => s"""{"alg": "$alg", "typ": "JWT"}"""
    }
    sign(DecodedJwt(header, payload))
  }
}

object JwtSigner extends WithExecuteUnsafe {

  private val charset = Charset.forName("ASCII")

  // Used for some of the more exotic algorithms.  Having a dedicated provider here is fine since JwtSigner is only used in tests.
  private lazy val bouncyCastleProvider: BouncyCastleProvider = new BouncyCastleProvider()

  final case class HMAC256(secret: String, kid: Option[String] = None) extends JwtSigner {
    def alg = "HS256"
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)

        algorithm <- executeUnsafe(Algorithm.HMAC256(secret), Symbol("HMAC256.sign"))

        signature <- executeUnsafe(
          algorithm.sign(base64Jwt.header, base64Jwt.payload),
          Symbol("HMAC256.sign"),
        )

        base64Signature <- base64Encode(signature)

      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  final case class RSA256(privateKey: RSAPrivateKey, kid: Option[String] = None) extends JwtSigner {
    def alg = "RS256"
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)

        algorithm <- executeUnsafe(Algorithm.RSA256(null, privateKey), Symbol("RSA256.sign"))

        signature <- executeUnsafe(
          algorithm.sign(base64Jwt.header, base64Jwt.payload),
          Symbol("RSA256.sign"),
        )

        base64Signature <- base64Encode(signature)

      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  sealed class ECDSA(privateKey: ECPrivateKey, algorithm: ECPrivateKey => Algorithm) {
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)

        algorithm <- executeUnsafe(algorithm(privateKey), Symbol(algorithm.getClass.getTypeName))

        signature <- executeUnsafe(
          algorithm.sign(base64Jwt.header, base64Jwt.payload),
          Symbol(algorithm.getClass.getTypeName),
        )

        base64Signature <- base64Encode(signature)

      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  final case class ES256(privateKey: ECPrivateKey, kid: Option[String] = None)
      extends ECDSA(privateKey, Algorithm.ECDSA256)
      with JwtSigner {
    def alg = "ES256"
  }

  final case class ES384(privateKey: ECPrivateKey, kid: Option[String] = None)
      extends ECDSA(privateKey, Algorithm.ECDSA384)
      with JwtSigner {
    def alg = "ES384"
  }

  final case class ES512(privateKey: ECPrivateKey, kid: Option[String] = None)
      extends ECDSA(privateKey, Algorithm.ECDSA512)
      with JwtSigner {
    def alg = "ES512"
  }

  /** ES256K (ECDSA over secp256k1 with SHA-256, RFC 8812). Implemented with BouncyCastle, as the
    * default JCA provider does not support secp256k1.
    */
  final case class ES256K(privateKey: ECPrivateKey, kid: Option[String] = None) extends JwtSigner {
    def alg = "ES256K"
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)
        bytesToSign = base64Jwt.header ++ Array('.': Byte) ++ base64Jwt.payload
        signature <- executeUnsafe(
          {
            val sig = Signature.getInstance("SHA256withECDSA", bouncyCastleProvider)
            sig.initSign(privateKey)
            sig.update(bytesToSign)
            // JCA produces a DER-encoded signature, JWS requires the fixed-size R || S form.
            val derSeq = ASN1Sequence.getInstance(sig.sign())
            val r = ASN1Integer.getInstance(derSeq.getObjectAt(0)).getValue
            val s = ASN1Integer.getInstance(derSeq.getObjectAt(1)).getValue
            BigIntegers.asUnsignedByteArray(32, r) ++ BigIntegers.asUnsignedByteArray(32, s)
          },
          Symbol("ES256K.sign"),
        )
        base64Signature <- base64Encode(signature)
      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  /** Ed25519 signer using the fully-specified `Ed25519` algorithm identifier from RFC 9864. */
  final case class Ed25519(privateKey: EdECPrivateKey, kid: Option[String] = None)
      extends Ed25519Signer {
    def alg = "Ed25519"
  }

  /** Ed25519 signer using the deprecated polymorphic `EdDSA` identifier from RFC 8037. */
  final case class EdDSA(privateKey: EdECPrivateKey, kid: Option[String] = None)
      extends Ed25519Signer {
    def alg = "EdDSA"
  }

  sealed trait Ed25519Signer extends JwtSigner {
    def privateKey: EdECPrivateKey
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)
        bytesToSign = base64Jwt.header ++ Array('.': Byte) ++ base64Jwt.payload
        signature <- executeUnsafe(
          {
            val sig = Signature.getInstance("Ed25519", bouncyCastleProvider)
            sig.initSign(privateKey)
            sig.update(bytesToSign)
            sig.sign()
          },
          Symbol("EdDSA.sign"),
        )
        base64Signature <- base64Encode(signature)
      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  /** ML-DSA-65, implemented with BouncyCastle. The JWS signature is the raw ML-DSA signature.
    */
  final case class MlDsa65(privateKey: PrivateKey, kid: Option[String] = None) extends JwtSigner {
    def alg = "ML-DSA-65"
    def sign(jwt: DecodedJwt[String]): Either[Error, Jwt] =
      for {
        base64Jwt <- base64Encode(jwt)
        bytesToSign = base64Jwt.header ++ Array('.': Byte) ++ base64Jwt.payload
        signature <- executeUnsafe(
          {
            val sig = Signature.getInstance("ML-DSA-65", bouncyCastleProvider)
            sig.initSign(privateKey)
            sig.update(bytesToSign)
            sig.sign()
          },
          Symbol("MlDsa65.sign"),
        )
        base64Signature <- base64Encode(signature)
      } yield Jwt(
        s"${str(base64Jwt.header): String}.${str(base64Jwt.payload)}.${str(base64Signature): String}"
      )
  }

  private def str(bs: Array[Byte]) = new String(bs, charset)

  private def base64Encode(a: DecodedJwt[String]): Either[Error, DecodedJwt[Array[Byte]]] =
    a.transform(base64Encode)

  private def base64Encode(str: String): Either[Error, Array[Byte]] =
    base64Encode(str.getBytes)

  private def base64Encode(bs: Array[Byte]): Either[Error, Array[Byte]] =
    Base64
      .encodeWithoutPadding(bs)
      .left
      .map(_.within(Symbol("JwtSigner.base64Encode")))
}
