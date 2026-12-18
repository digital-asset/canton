// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{DefaultDeserializationError, DeterministicEncoding}
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString

/** A seed to derive further salts from.
  *
  * Unlike [[Salt]] this seed will not be shipped to another participant.
  */
final case class SaltSeed private (unwrap: ByteString)

object SaltSeed {

  /** Default length for a salt seed is 128 bits */
  val defaultLength = 16

  private[crypto] def apply(bytes: ByteString): SaltSeed =
    new SaltSeed(bytes)

  def generate(length: Int = defaultLength)(randomOps: RandomOps): SaltSeed =
    SaltSeed(randomOps.generateRandomByteString(length))
}

/** Indicates the algorithm used to generate and derive salts. */
sealed trait SaltAlgorithm extends Product with Serializable with PrettyPrintingFromCompanion {
  def toProtoOneOf: v30.Salt.Algorithm
  def length: Long
}

object SaltAlgorithm {

  /** Uses an HMAC algorithm as a pseudo-random function to generate/derive salts. */
  final case class Hmac(hmacAlgorithm: HmacAlgorithm) extends SaltAlgorithm {
    override def toProtoOneOf: v30.Salt.Algorithm =
      v30.Salt.Algorithm.Hmac(hmacAlgorithm.toProtoEnum)
    override def length: Long = hmacAlgorithm.hashAlgorithm.length
    override def prettyCompanion: PrettyPrintingCompanion[Hmac] = Hmac
  }
  object Hmac extends PrettyPrintingCompanion[Hmac] {
    override protected val pretty: Pretty[Hmac] = prettyOfClass(
      param("hmacAlgorithm", _.hmacAlgorithm.name.unquoted)
    )
  }

  def fromProtoOneOf(
      field: String,
      saltAlgorithmP: v30.Salt.Algorithm,
  ): ParsingResult[SaltAlgorithm] =
    saltAlgorithmP match {
      case v30.Salt.Algorithm.Empty => Left(ProtoDeserializationError.FieldNotSet(field))
      case v30.Salt.Algorithm.Hmac(hmacAlgorithmP) =>
        HmacAlgorithm.fromProtoEnum(hmacAlgorithmP, "hmac").map(Hmac.apply)
    }
}

/** A (pseudo-)random salt used for hashing to prevent pre-computed hash attacks.
  *
  * The algorithm that was used to generate/derive the salt is kept to support the verification of
  * the salt generation.
  */
final case class Salt private (private val salt: ByteString, private val algorithm: SaltAlgorithm)
    extends PrettyPrintingFromCompanion {

  require(!salt.isEmpty, "Salt must not be empty")
  require(
    salt.size().toLong === algorithm.length,
    s"Salt size ${salt.size()} must match salt algorithm length ${algorithm.length}",
  )

  /** Returns the serialization used for networking/storing, must NOT be used for hashing. */
  def toProtoV30: v30.Salt = v30.Salt(salt = salt, algorithm = algorithm.toProtoOneOf)

  /** Returns the salt used for hashing, must NOT be used for networking/storing. */
  def forHashing: ByteString = salt

  def size: Int = salt.size()

  @VisibleForTesting
  private[crypto] def unwrap: ByteString = salt

  override def prettyCompanion: PrettyPrintingCompanion[Salt] = Salt
}

object Salt extends PrettyPrintingCompanion[Salt] {
  override protected val pretty: Pretty[Salt] = prettyOfParam(_.salt)

  private[crypto] def create(bytes: ByteString, algorithm: SaltAlgorithm): Either[SaltError, Salt] =
    Either.cond(
      !bytes.isEmpty && bytes.size().toLong === algorithm.length,
      new Salt(bytes, algorithm),
      SaltError.InvalidSaltCreation(bytes, algorithm),
    )

  private def deriveSalt(
      seed: ByteString,
      bytes: ByteString,
      hmacOps: HmacOps,
  ): Either[SaltError, Salt] = {
    val saltAlgorithm = SaltAlgorithm.Hmac(hmacOps.defaultHmacAlgorithm)
    for {
      hmac <- hmacOps
        .computeHmacWithSecret(seed, bytes, saltAlgorithm.hmacAlgorithm)
        .leftMap(SaltError.HmacGenerationError.apply)
      salt <- create(hmac.unwrap, saltAlgorithm)
    } yield salt
  }

  /** Derives a salt from a `seed` salt and an `index`. */
  def deriveSalt(seed: SaltSeed, index: Int, hmacOps: HmacOps): Either[SaltError, Salt] =
    deriveSalt(seed.unwrap, DeterministicEncoding.encodeInt(index), hmacOps)

  def tryDeriveSalt(seed: SaltSeed, index: Int, hmacOps: HmacOps): Salt =
    deriveSalt(seed, index, hmacOps).valueOr(err => throw new IllegalStateException(err.toString))

  def tryDeriveSalt(seed: Salt, bytes: ByteString, hmacOps: HmacOps): Salt =
    deriveSalt(seed.forHashing, bytes, hmacOps).valueOr(err =>
      throw new IllegalStateException(err.toString)
    )

  def fromProtoV30(pvv: ProtocolVersionValidation, saltP: v30.Salt): ParsingResult[Salt] =
    for {
      saltAlgorithm <- SaltAlgorithm.fromProtoOneOf("algorithm", saltP.algorithm)
      validatedBytes <- ProtoValidation.validateLength(
        bytes = saltP.salt,
        field = "salt",
        pvv = pvv,
        maxLength = CryptoLimits.MaxSaltSizeBytes,
      )
      salt <- create(validatedBytes, saltAlgorithm).leftMap(err =>
        ProtoDeserializationError.CryptoDeserializationError(
          DefaultDeserializationError(err.toString)
        )
      )
    } yield salt

  // TODO(#37595): Remove backwards-compatibility bridge once downstream callers thread pvv
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  def fromProtoV30(saltP: v30.Salt): ParsingResult[Salt] =
    fromProtoV30(ProtocolVersionValidation.NoValidation, saltP)

}

sealed trait SaltError extends Product with Serializable with PrettyPrintingFromCompanion

object SaltError {
  final case class InvalidSaltCreation(bytes: ByteString, algorithm: SaltAlgorithm)
      extends SaltError {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidSaltCreation] = InvalidSaltCreation
  }
  object InvalidSaltCreation extends PrettyPrintingCompanion[InvalidSaltCreation] {
    override protected val pretty: Pretty[InvalidSaltCreation] =
      prettyOfClass(
        param("bytes", _.bytes),
        param("algorithm", _.algorithm),
      )
  }

  final case class HmacGenerationError(error: HmacError) extends SaltError {
    override def prettyCompanion: PrettyPrintingCompanion[HmacGenerationError] = HmacGenerationError
  }
  object HmacGenerationError extends PrettyPrintingCompanion[HmacGenerationError] {
    override protected val pretty: Pretty[HmacGenerationError] = prettyOfClass(
      param("error", _.error)
    )
  }
}
