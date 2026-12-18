// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol

import cats.Eq
import cats.syntax.either.*
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.digitalasset.daml.lf.transaction.{
  ContractInstanceCoder,
  CreationTime,
  FatContractInstance,
  Versioned,
}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Lens

/** Wraps a [[com.digitalasset.daml.lf.transaction.FatContractInstance]] and ensures the following
  * invariants via smart constructors:
  *   - The contract instance can be serialized
  *   - The contract ID format is known
  */
sealed trait GenContractInstance extends PrettyPrintingFromCompanion {
  type InstCreatedAtTime <: CreationTime

  val inst: FatContractInstance { type CreatedAtTime = InstCreatedAtTime }
  def metadata: ContractMetadata
  def serialization: ByteString

  def contractId: LfContractId = inst.contractId
  def templateId: LfTemplateId = inst.templateId
  def stakeholders: Set[LfPartyId] = inst.stakeholders
  def signatories: Set[LfPartyId] = inst.signatories
  def contractKeyWithMaintainers: Option[LfGlobalKeyWithMaintainers] =
    inst.contractKeyWithMaintainers
  def toLf: LfNodeCreate = inst.toCreateNode

  override def prettyCompanion: PrettyPrintingCompanion[GenContractInstance] =
    GenContractInstance

  def encoded: ByteString = serialization

  def contractAuthenticationData(
      pvv: ProtocolVersionValidation
  ): Either[String, ContractAuthenticationData] =
    ContractInstance.contractAuthenticationData(pvv, inst)

  def traverseCreatedAt[NewCreatedAtTime <: CreationTime](
      f: InstCreatedAtTime => Either[String, NewCreatedAtTime]
  ): Either[String, GenContractInstance { type InstCreatedAtTime <: NewCreatedAtTime }]
}

object GenContractInstance extends PrettyPrintingCompanion[GenContractInstance] {
  implicit val eqContractInstance: Eq[ContractInstance] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[GenContractInstance] =
    ContractInstance.prettyGenContractInstance
}

object ContractInstance {
  private final case class ContractInstanceImpl[Time <: CreationTime](
      override val inst: FatContractInstance { type CreatedAtTime = Time },
      override val metadata: ContractMetadata,
      override val serialization: ByteString,
  ) extends GenContractInstance {
    override type InstCreatedAtTime = Time

    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf", "org.wartremover.warts.Equals"))
    override def traverseCreatedAt[NewCreatedAtTime <: CreationTime](
        f: Time => Either[String, NewCreatedAtTime]
    ): Either[String, GenContractInstance { type InstCreatedAtTime <: NewCreatedAtTime }] =
      inst.traverseCreateAt(f).flatMap { fci =>
        if (fci eq inst)
          Right(
            this.asInstanceOf[GenContractInstance { type InstCreatedAtTime <: NewCreatedAtTime }]
          )
        else
          ContractInstance.create[NewCreatedAtTime](fci)
      }
  }

  def unapply[Time <: CreationTime](
      contractInstance: GenContractInstance { type InstCreatedAtTime = Time }
  ): Some[(FatContractInstance { type CreatedAtTime = Time }, ContractMetadata, ByteString)] =
    Some((contractInstance.inst, contractInstance.metadata, contractInstance.serialization))

  def contractAuthenticationData(
      pvv: ProtocolVersionValidation,
      inst: FatContractInstance,
  ): Either[String, ContractAuthenticationData] =
    CantonContractIdVersion
      .extractCantonContractIdVersion(inst.contractId)
      .flatMap(contractAuthenticationData(pvv, _, inst))

  private[protocol] def contractAuthenticationData(
      pvv: ProtocolVersionValidation,
      contractIdVersion: CantonContractIdVersion,
      inst: FatContractInstance,
  ): Either[String, contractIdVersion.AuthenticationData] =
    if (inst.authenticationData.toByteArray.nonEmpty)
      ContractAuthenticationData
        .fromLfBytes(pvv, contractIdVersion, inst.authenticationData)
        .leftMap(err => s"Failed parsing disclosed contract authentication data: $err")
    else Left("Missing authentication data in provided disclosed contract")

  def create[Time <: CreationTime](
      inst: FatContractInstance { type CreatedAtTime <: Time }
  ): Either[String, GenContractInstance { type InstCreatedAtTime <: Time }] =
    for {
      _ <- CantonContractIdVersion
        .extractCantonContractIdVersion(inst.contractId)
        .leftMap(err => s"Invalid disclosed contract id: ${err.toString}")
      serialization <- encodeInst(inst)
      metadata <- ContractMetadata.create(
        signatories = inst.signatories,
        stakeholders = inst.stakeholders,
        maybeKeyWithMaintainersVersioned =
          inst.contractKeyWithMaintainers.map(Versioned(inst.version, _)),
      )
    } yield ContractInstanceImpl[inst.CreatedAtTime](inst, metadata, serialization)

  def decode(bytes: ByteString): Either[String, GenContractInstance] =
    for {
      decoded <- ContractInstanceCoder
        .decodeFatContractInstance(bytes)
        .leftMap(e => s"Failed to decode contract instance: $e")
      contract <- create[decoded.CreatedAtTime](decoded)
    } yield contract

  def decodeWithCreatedAt(bytes: ByteString): Either[String, ContractInstance] =
    decode(bytes).flatMap { decoded =>
      decoded.traverseCreatedAt {
        case createdAt: CreationTime.CreatedAt => Right(createdAt)
        case _ =>
          Left(
            s"Creation time must be CreatedAt for contract instances with id ${decoded.contractId}"
          )
      }
    }

  def decodeCreated(bytes: ByteString): Either[String, NewContractInstance] = decode(bytes)

  def assignCreationTime(created: NewContractInstance, let: CantonTimestamp): ContractInstance =
    created match {
      case c: ContractInstanceImpl[?] =>
        c.copy(inst = c.inst.updateCreateAt(let.toLf))
    }

  private def encodeInst(inst: FatContractInstance): Either[String, ByteString] =
    ContractInstanceCoder
      .encodeFatContractInstance(inst)
      .leftMap(e => s"Failed to encode contract instance: $e")

  val prettyGenContractInstance: Pretty[GenContractInstance] = {
    import com.digitalasset.canton.logging.pretty.PrettyUtil.*
    prettyOfClass(
      param("contractId", _.contractId),
      param("metadata", _.metadata),
      param("created at", _.inst.createdAt),
    )
  }

  @VisibleForTesting
  def createWithSerialization[Time <: CreationTime](
      inst: FatContractInstance { type CreatedAtTime = Time },
      metadata: ContractMetadata,
      serialization: ByteString,
  ): GenContractInstance =
    ContractInstanceImpl(
      inst = inst,
      metadata = metadata,
      serialization = serialization,
    )

  /** DO NOT USE IN PRODUCTION, as it does not necessarily check object invariants. */
  @VisibleForTesting
  object Optics {
    @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
    def instUnsafe: Lens[GenContractInstance, FatContractInstance] =
      Lens[GenContractInstance, FatContractInstance](_.inst) { fatContractInst => genContractInst =>
        val castedFatContractInst = fatContractInst.asInstanceOf[
          FatContractInstance { type CreatedAtTime = genContractInst.InstCreatedAtTime }
        ]
        // Retrieve created at to trigger ClassCastException in case of incorrect type parameter
        val _ = castedFatContractInst.createdAt

        // As only `serialization` is transmitted / persisted, we must change it as well;
        // otherwise, any changes would be lost.
        // To achieve that we call create instead of copy.
        create(castedFatContractInst).valueOr(err =>
          throw new IllegalArgumentException(
            s"Unable to create a GenContractInstance from the provided FatContractInstance: $err\n$fatContractInst"
          )
        )
      }
  }
}
