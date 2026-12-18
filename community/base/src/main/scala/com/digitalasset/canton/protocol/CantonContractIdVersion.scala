// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol

import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.checked
import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.daml.lf.data.Bytes
import com.google.protobuf.ByteString

import scala.annotation.nowarn

object CantonContractIdVersion {
  val versionPrefixBytesSize = 2

  /** Maximum contract-id-version supported in protocol-version */
  @nowarn("msg=parameter protocolVersion in method maximumSupportedVersion is never used")
  def maximumSupportedVersion(
      protocolVersion: ProtocolVersion
  ): Either[String, CantonContractIdVersion] =
    // TODO(#23971) Use V2 by default in dev
    Right(AuthenticatedContractIdVersionV12)

  def extractCantonContractIdVersion(
      contractId: LfContractId
  ): Either[String, CantonContractIdVersion] =
    contractId match {
      case v1: LfContractId.V1 => extractCantonContractIdVersionV1(v1)
      case v2: LfContractId.V2 => extractCantonContractIdVersionV2(v2)
    }

  private def extractCantonContractIdVersionV1(
      contractId: LfContractId.V1
  ): Either[String, CantonContractIdV1Version] = {
    val suffix = contractId.suffix
    for {
      version <- CantonContractIdVersion.fromContractSuffixV1(suffix)
      unprefixedSuffix = suffix.slice(versionPrefixBytesSize, suffix.length)
      _ <- Hash
        .fromByteString(unprefixedSuffix.toByteString)
        .leftMap(err => s"Malformed contract id suffix: ${err.message}")
    } yield version
  }

  def extractCantonContractIdVersionV2(
      contractId: LfContractId.V2
  ): Either[String, CantonContractIdV2Version] =
    fromContractSuffixV2(contractId.suffix)

  // Only use when the contract has been authenticated
  def tryCantonContractIdVersion(contractId: LfContractId): CantonContractIdVersion =
    extractCantonContractIdVersion(contractId).valueOr { err =>
      throw new IllegalArgumentException(
        s"Unable to unwrap object of type ${getClass.getSimpleName}: $err"
      )
    }

  private def fromContractSuffixV1(
      contractSuffix: Bytes
  ): Either[String, CantonContractIdV1Version] =
    if (contractSuffix.startsWith(AuthenticatedContractIdVersionV12.versionPrefixBytes)) {
      Right(AuthenticatedContractIdVersionV12)
    } else if (contractSuffix.startsWith(AuthenticatedContractIdVersionV11.versionPrefixBytes)) {
      Right(AuthenticatedContractIdVersionV11)
    } else if (contractSuffix.startsWith(AuthenticatedContractIdVersionV10.versionPrefixBytes)) {
      Right(AuthenticatedContractIdVersionV10)
    } else {
      Left(
        s"Malformed contract ID: Suffix '${contractSuffix.toHexString}' is not a supported contract-id V1 prefix"
      )
    }

  private def fromContractSuffixV2(
      contractSuffix: Bytes
  ): Either[String, CantonContractIdV2Version] =
    if (
      contractSuffix.startsWith(CantonContractIdV2Version0.versionPrefixBytesAbsolute) ||
      contractSuffix.startsWith(CantonContractIdV2Version0.versionPrefixBytesRelative)
    ) {
      Right(CantonContractIdV2Version0)
    } else {
      Left(
        s"Malformed contract ID: Suffix '${contractSuffix.toHexString}' is not a supported contract-id V2 prefix"
      )
    }

  /** The list of all known contract ID versions.
    *
    * Lazily initialized to work around bug https://github.com/scala/bug/issues/9115
    */
  lazy val allV1: Seq[CantonContractIdV1Version] =
    Seq(
      AuthenticatedContractIdVersionV10,
      AuthenticatedContractIdVersionV11,
      AuthenticatedContractIdVersionV12,
    )

  lazy val maxV1: CantonContractIdV1Version = AuthenticatedContractIdVersionV12

  lazy val all: Seq[CantonContractIdVersion] = allV1 :+ CantonContractIdV2Version0
}

sealed trait CantonContractIdVersion
    extends Ordered[CantonContractIdVersion]
    with Serializable
    with Product {

  type AuthenticationData <: ContractAuthenticationData

  protected def comparisonKey: Int

  def contractHashingMethod: LfHash.HashingMethod

  override final def compare(that: CantonContractIdVersion): Int =
    this.comparisonKey.compare(that.comparisonKey)
}

sealed abstract class CantonContractIdV1Version(
    override protected val comparisonKey: Int
) extends CantonContractIdVersion {
  require(
    versionPrefixBytes.length === CantonContractIdVersion.versionPrefixBytesSize,
    s"Version prefix of size ${versionPrefixBytes.length} should have size ${CantonContractIdVersion.versionPrefixBytesSize}",
  )

  override type AuthenticationData = ContractAuthenticationDataV1

  def versionPrefixBytes: Bytes

  def fromDiscriminator(discriminator: LfHash, unicum: Unicum): LfContractId.V1 =
    LfContractId.V1(discriminator, unicum.toContractIdSuffix(this))
}

case object AuthenticatedContractIdVersionV10 extends CantonContractIdV1Version(10) {
  lazy val versionPrefixBytes: Bytes = Bytes.fromByteArray(Array(0xca.toByte, 0x10.toByte))
  override def contractHashingMethod: LfHash.HashingMethod = LfHash.HashingMethod.Legacy
}

case object AuthenticatedContractIdVersionV11 extends CantonContractIdV1Version(11) {
  lazy val versionPrefixBytes: Bytes = Bytes.fromByteArray(Array(0xca.toByte, 0x11.toByte))

  /** It is ok to use UpgradeFriendlyUnsafe (see #32688), as there are mitigations in place (see
    * #32950).
    */
  override def contractHashingMethod: LfHash.HashingMethod =
    LfHash.HashingMethod.UpgradeFriendlyUnsafe
}

case object AuthenticatedContractIdVersionV12 extends CantonContractIdV1Version(12) {
  lazy val versionPrefixBytes: Bytes = Bytes.fromByteArray(Array(0xca.toByte, 0x12.toByte))
  override def contractHashingMethod: LfHash.HashingMethod = LfHash.HashingMethod.TypedNormalForm
}

sealed trait CantonContractIdV2Version extends CantonContractIdVersion {
  def versionPrefixBytesRelative: Bytes
  def versionPrefixBytesAbsolute: Bytes
  override type AuthenticationData = ContractAuthenticationDataV2

  override def contractHashingMethod: LfHash.HashingMethod = LfHash.HashingMethod.TypedNormalForm
}

case object CantonContractIdV2Version0 extends CantonContractIdV2Version {
  override lazy val versionPrefixBytesRelative: Bytes = Bytes.fromByteArray(Array(0x00.toByte))
  override lazy val versionPrefixBytesAbsolute: Bytes = Bytes.fromByteArray(Array(0x80.toByte))
  override protected def comparisonKey: Int = 256
}

object ContractIdSyntax {
  implicit class LfContractIdSyntax(private val contractId: LfContractId) extends AnyVal {
    def toProtoPrimitive: String = contractId.coid

    /** An [[LfContractId]] consists of
      *   - a version (1 byte)
      *   - a discriminator (32 bytes)
      *   - a suffix (at most 94 bytes) Those 1 + 32 + 94 = 127 bytes are base-16 encoded, so this
      *     makes 254 chars at most. See
      *     https://github.com/digital-asset/daml/blob/main/daml-lf/spec/contract-id.rst
      */
    def toLengthLimitedString: String255 = checked(String255.tryCreate(contractId.coid))
    def encodeDeterministically: ByteString = ByteString.copyFromUtf8(toProtoPrimitive)
  }

  implicit val orderingLfContractId: Ordering[LfContractId] =
    Ordering.by[LfContractId, String](_.coid)
}
