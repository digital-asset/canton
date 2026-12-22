// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.crypto.SigningKeySpec
import com.digitalasset.canton.crypto.provider.jce
import com.digitalasset.canton.util.EqInstances.eqMLDSAParameterSpec
import io.circe.Json
import io.circe.syntax.*
import org.bouncycastle.jcajce.interfaces.{EdDSAPublicKey, MLDSAPublicKey}
import org.bouncycastle.jcajce.spec.MLDSAParameterSpec
import org.bouncycastle.util.BigIntegers

import java.nio.charset.StandardCharsets.UTF_8
import java.security.interfaces.{ECPublicKey, EdECPublicKey}
import java.security.{MessageDigest, PublicKey as JavaPublicKey}
import java.util.Base64
import scala.collection.immutable.SortedMap

object JceJwks {
  private[crypto] def toJwk(publicKey: SigningPublicKey): Either[JwksError, Jwk] =
    for {
      jwkFactory <- JwkFactory.fromKeySpec(publicKey.keySpec)

      javaPublicKey <- jce.JceJavaKeyConverter
        .toJava(publicKey)
        .leftMap(err => JwksError.JceJavaKeyConversionError(err))

      additionalAttributes <- jwkFactory.additionalAttributes(javaPublicKey)
      thumbprintAttributes = additionalAttributes ++ jwkFactory.thumbprintAttributes

      jwk = Jwk(
        kid = thumbprint(thumbprintAttributes),
        kty = jwkFactory.kty,
        alg = jwkFactory.alg,
        additionalAttributes = additionalAttributes,
      )
    } yield jwk

  private def base64Url(bytes: Array[Byte]): String =
    Base64.getUrlEncoder.withoutPadding().encodeToString(bytes)

  private[crypto] sealed trait JwkFactory {

    /** `kty` as defined by the JWK specification. */
    def kty: Jwk.Kty

    /** `alg` as defined by the JWK specification. */
    def alg: Jwk.Alg

    /** Retrieve the required attributes to encode the public key. */
    def additionalAttributes(javaPublicKey: JavaPublicKey): Either[JwksError, Map[String, Json]]

    /** The members that make up the RFC 7638 thumbprint. By default `kty` (plus the key
      * parameters), AKP keys additionally require `alg`.
      */
    def thumbprintAttributes: Map[String, Json] = Map("kty" -> Json.fromString(kty.value))
  }

  private[crypto] object JwkFactory {
    def fromKeySpec: (SigningKeySpec => Either[JwksError, JwkFactory]) = {
      case SigningKeySpec.EcP256 => Right(JwkFactory.EcP256: JwkFactory)
      case SigningKeySpec.EcP384 => Right(JwkFactory.EcP384)
      case SigningKeySpec.EcCurve25519 => Right(JwkFactory.EcCurve25519)
      case SigningKeySpec.EcSecp256k1 => Right(JwkFactory.EcSecp256k1)
      case SigningKeySpec.MlDsa65 => Right(JwkFactory.MlDsa65)
    }

    case object EcP256 extends JwkFactory {
      override def kty = Jwk.Kty.EC
      override def alg = Jwk.Alg.ES256
      override def additionalAttributes(javaPublicKey: JavaPublicKey) = javaPublicKey match {
        case ec: ECPublicKey => {
          val w = ec.getW
          val x = base64Url(BigIntegers.asUnsignedByteArray(32, w.getAffineX))
          val y = base64Url(BigIntegers.asUnsignedByteArray(32, w.getAffineY))
          Right(
            Map(
              "crv" -> Json.fromString("P-256"),
              "x" -> Json.fromString(x),
              "y" -> Json.fromString(y),
            )
          )
        }

        case _ =>
          Left(JwksError.KeyParameterExtractionError("EcP256: Expecting ECPublicKey"))
      }
    }

    case object EcP384 extends JwkFactory {
      override def kty = Jwk.Kty.EC
      override def alg = Jwk.Alg.ES384
      override def additionalAttributes(javaPublicKey: JavaPublicKey) = javaPublicKey match {
        case ec: ECPublicKey => {
          val w = ec.getW
          val x = base64Url(BigIntegers.asUnsignedByteArray(48, w.getAffineX))
          val y = base64Url(BigIntegers.asUnsignedByteArray(48, w.getAffineY))
          Right(
            Map(
              "crv" -> Json.fromString("P-384"),
              "x" -> Json.fromString(x),
              "y" -> Json.fromString(y),
            )
          )
        }

        case _ =>
          Left(JwksError.KeyParameterExtractionError("EcP384: Expecting ECPublicKey"))
      }
    }

    /** Ed25519-based JWKS as defined in <https://datatracker.ietf.org/doc/html/rfc9864> */
    case object EcCurve25519 extends JwkFactory {
      override def kty = Jwk.Kty.OKP
      override def alg = Jwk.Alg.Ed25519
      override def additionalAttributes(javaPublicKey: JavaPublicKey) = javaPublicKey match {
        case eced: EdECPublicKey => {
          // The encoding of the "x" parameter is defined in
          // <https://datatracker.ietf.org/doc/html/rfc8032>.
          // This boils down to little endian encoding with a sign bit.
          val point = eced.getPoint
          val bigEndian = BigIntegers.asUnsignedByteArray(32, point.getY)
          val bytes = bigEndian.reverse
          if (point.isXOdd) bytes(31) = (bytes(31) | 0x80).toByte
          Right(ed25519Attributes(bytes))
        }

        // BouncyCastle only returns an EdECPublicKey if its multi-release classes are active.
        // Otherwise, it returns a key implementing only its own interface, which directly
        // provides the encoding defined in <https://datatracker.ietf.org/doc/html/rfc8032>.
        case bced: EdDSAPublicKey =>
          Right(ed25519Attributes(bced.getPointEncoding))

        case _ =>
          Left(
            JwksError.KeyParameterExtractionError(
              "EcCurve25519: Expecting EdECPublicKey or EdDSAPublicKey"
            )
          )
      }

      private def ed25519Attributes(pointEncoding: Array[Byte]): Map[String, Json] =
        Map(
          "crv" -> Json.fromString("Ed25519"),
          "x" -> Json.fromString(base64Url(pointEncoding)),
        )
    }

    /** EcSecp256k1-based JWKS as defined in <https://datatracker.ietf.org/doc/html/rfc8812> */
    case object EcSecp256k1 extends JwkFactory {
      override def kty = Jwk.Kty.EC
      override def alg = Jwk.Alg.ES256K
      override def additionalAttributes(javaPublicKey: JavaPublicKey) = javaPublicKey match {
        case ec: ECPublicKey => {
          val w = ec.getW
          val x = base64Url(BigIntegers.asUnsignedByteArray(32, w.getAffineX))
          val y = base64Url(BigIntegers.asUnsignedByteArray(32, w.getAffineY))
          Right(
            Map(
              "crv" -> Json.fromString("secp256k1"),
              "x" -> Json.fromString(x),
              "y" -> Json.fromString(y),
            )
          )
        }

        case _ =>
          Left(
            JwksError.KeyParameterExtractionError("EcSecp256k1: Expecting ECPublicKey")
          )
      }
    }

    /** ML-DSA-65-based JWKs as defined in <https://datatracker.ietf.org/doc/html/rfc9964> */
    case object MlDsa65 extends JwkFactory {
      private val publicKeySize = 1952

      override def kty = Jwk.Kty.AKP
      override def alg = Jwk.Alg.MlDsa65

      override def additionalAttributes(javaPublicKey: JavaPublicKey) = javaPublicKey match {
        case mldsa: MLDSAPublicKey if mldsa.getParameterSpec === MLDSAParameterSpec.ml_dsa_65 =>
          val raw = mldsa.getPublicData
          Either.cond(
            raw.length === publicKeySize,
            Map("pub" -> Json.fromString(base64Url(raw))),
            JwksError.KeyParameterExtractionError(
              s"MlDsa65: Expecting a $publicKeySize byte public key but got ${raw.length}"
            ),
          )

        case _ =>
          Left(JwksError.KeyParameterExtractionError("MlDsa65: Expecting MLDSAPublicKey"))
      }

      override def thumbprintAttributes = Map(
        "kty" -> Json.fromString(kty.value),
        "alg" -> Json.fromString(alg.value),
      )
    }
  }

  /** As defined by <https://datatracker.ietf.org/doc/html/rfc7638>: hash of the required elements
    * of the JWK as JSON. The JSON uses compact notation (noSpaces) and lexiographically sorted
    * members (SortedMap).
    */
  private[crypto] def thumbprint(attributes: Map[String, Json]): String =
    base64Url(
      MessageDigest
        .getInstance("SHA-256")
        .digest(SortedMap.from(attributes).asJson.noSpaces.getBytes(UTF_8))
    )
}
