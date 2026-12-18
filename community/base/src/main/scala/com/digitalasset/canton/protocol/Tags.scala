// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol

import cats.syntax.either.*
import cats.{Eq, Order}
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.serialization.{DeserializationError, HasCryptographicEvidence}
import com.digitalasset.canton.store.db.DbDeserializationException
import com.digitalasset.canton.topology.SynchronizerId
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{ByteStringUtil, HexString}
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{LedgerTransactionId, ProtoDeserializationError, ReassignmentCounter}
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import slick.jdbc.{GetResult, SetParameter}

import scala.collection.mutable.ArrayBuffer

/** The root hash of a Merkle tree used as an identifier for requests.
  *
  * Extends [[com.digitalasset.canton.serialization.HasCryptographicEvidence]] so that
  * [[RootHash]]'s serialization can be used to compute the hash of an inner Merkle node from its
  * children using [[RootHash.getCryptographicEvidence]]. Serialization to Protobuf fields can be
  * done with [[RootHash.toProtoPrimitive]]
  *
  * Here is how we use it:
  *   1. Every participant gets a “partially blinded” Merkle tree, defining the locations of the
  *      views they are privy to.
  *   1. That Merkle tree has a root. That root has a hash. That’s the root hash.
  *   1. The mediator receives a fully blinded Merkle tree, with the same hash.
  *   1. The submitting participant will send for each receiving participant an additional “root
  *      hash message” in the same batch. That message will contain the same hash, with recipients
  *      (participant, mediator).
  *   1. The mediator will check that all participants mentioned in the tree received a root hash
  *      message and that all hashes are equal.
  *   1. Once the mediator sends out the verdict, the verdict will include the tree structure and
  *      thus the root hash. Hence, the participant will now have certainty about the mediator
  *      having checked all root hash messages and having observed the same tree structure.
  */
@SuppressWarnings(Array("org.wartremover.warts.FinalCaseClass")) // This class is mocked in tests
case class RootHash(private val hash: Hash)
    extends PrettyPrintingFromCompanion
    with HasCryptographicEvidence {
  def unwrap: Hash = hash

  override def getCryptographicEvidence: ByteString = hash.getCryptographicEvidence

  def toProtoPrimitive: ByteString = getCryptographicEvidence

  def asLedgerTransactionId: Either[String, LedgerTransactionId] =
    LedgerTransactionId.fromString(hash.toHexString)

  override def prettyCompanion: PrettyPrintingCompanion[RootHash] = RootHash
}

object RootHash extends PrettyPrintingCompanion[RootHash] {
  implicit val eqRootHash: Eq[RootHash] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[RootHash] = prettyOfParam(_.unwrap)

  implicit val setParameterRootHash: SetParameter[RootHash] = (rh, pp) =>
    pp >> rh.unwrap.toLengthLimitedHexString

  implicit val getResultRootHash: GetResult[RootHash] = GetResult { r =>
    RootHash(Hash.tryFromHexString(r.<<))
  }

  implicit val setParameterRootHashO: SetParameter[Option[RootHash]] = (rh, pp) =>
    pp >> rh.map(_.unwrap.toLengthLimitedHexString)

  implicit val getResultRootHashO: GetResult[Option[RootHash]] = { r =>
    r.<<[Option[String]].map(Hash.tryFromHexString).map(RootHash(_))
  }

  def fromByteString(bytes: ByteString): Either[DeserializationError, RootHash] =
    Hash.fromByteString(bytes).map(RootHash(_))

  def fromProtoPrimitive(bytes: ByteString): ParsingResult[RootHash] =
    Hash.fromProtoPrimitive(bytes).map(RootHash(_))
}

/** A hash-based transaction id. */
final case class UpdateId(private val hash: Hash) extends HasCryptographicEvidence {
  def unwrap: Hash = hash

  def toRootHash: RootHash = RootHash(hash)

  def toProtoPrimitive: ByteString = getCryptographicEvidence

  override def getCryptographicEvidence: ByteString = hash.getCryptographicEvidence

  def asLedgerTransactionId: Either[String, LedgerTransactionId] =
    LedgerTransactionId.fromString(hash.toHexString)

  def tryAsLedgerTransactionId: LedgerTransactionId =
    LedgerTransactionId.assertFromString(hash.toHexString)

  def toHexString: String = hash.toHexString
}

object UpdateId {

  /** The all-zeros transaction ID. This transaction ID is used as the creating transaction ID for
    * contracts whose creation transaction ID is unknown.
    */
  val zero: UpdateId = {
    val algo = HashAlgorithm.Sha256
    new UpdateId(
      Hash.tryFromByteStringRaw(ByteString.copyFrom(new Array[Byte](algo.length.toInt)), algo)
    )
  }

  def fromProtoPrimitive(bytes: ByteString): ParsingResult[UpdateId] =
    Hash
      .fromByteString(bytes)
      .bimap(ProtoDeserializationError.CryptoDeserializationError.apply, UpdateId(_))

  def tryFromProtoPrimitive(bytes: ByteString): UpdateId =
    fromProtoPrimitive(bytes).valueOr(err => throw new IllegalArgumentException(err.toString))

  def tryFromByteArray(bytes: Array[Byte]): UpdateId =
    fromProtoPrimitive(ByteString.copyFrom(bytes)).valueOr(err =>
      throw new IllegalArgumentException(err.toString)
    )

  def fromRootHash(rootHash: RootHash): UpdateId = UpdateId(rootHash.unwrap)

  def fromLedgerString(txId: String): Either[DeserializationError, UpdateId] =
    Hash.fromHexString(txId).map(UpdateId.apply)

  /** Ordering for [[UpdateId]]s based on the serialized hash */
  implicit val orderUpdateId: Order[UpdateId] =
    Order.by[UpdateId, ByteString](_.hash.getCryptographicEvidence)(
      ByteStringUtil.orderByteString
    )

  implicit val orderingUpdateId: Ordering[UpdateId] = orderUpdateId.toOrdering

  implicit val prettyUpdateId: Pretty[UpdateId] = {
    import Pretty.*
    prettyOfParam(_.hash)
  }

  implicit def setParameterUpdateId(implicit setHash: SetParameter[Hash]): SetParameter[UpdateId] =
    setHash.contramap(_.hash)

  implicit def getResultUpdateId(implicit getHash: GetResult[Hash]): GetResult[UpdateId] =
    getHash.andThen(UpdateId(_))

  implicit def setParameterOptionUpdateId(implicit
      setHash: SetParameter[Option[Hash]]
  ): SetParameter[Option[UpdateId]] = setHash.contramap(_.map(_.hash))

  implicit def getResultOptionUpdateId(implicit
      getHash: GetResult[Option[Hash]]
  ): GetResult[Option[UpdateId]] = getHash.andThen(_.map(UpdateId(_)))
}

/** A hash-based transaction view id
  *
  * Views from different requests may have the same view hash.
  */
@SuppressWarnings(Array("org.wartremover.warts.FinalCaseClass")) // This class is mocked in tests
case class ViewHash(private val hash: Hash) extends PrettyPrintingFromCompanion {
  def unwrap: Hash = hash

  def toProtoPrimitive: ByteString = hash.getCryptographicEvidence

  def toRootHash: RootHash = RootHash(hash)

  override def prettyCompanion: PrettyPrintingCompanion[ViewHash] = ViewHash
}

object ViewHash extends PrettyPrintingCompanion[ViewHash] {

  override protected val pretty: Pretty[ViewHash] = prettyOfClass(unnamedParam(_.hash))

  def fromProtoPrimitive(hash: ByteString): ParsingResult[ViewHash] =
    Hash.fromProtoPrimitive(hash).map(ViewHash(_))

  def fromRootHash(hash: RootHash): ViewHash = ViewHash(hash.unwrap)

  /** Ordering for [[ViewHash]] based on the serialized hash */
  implicit val orderViewHash: Order[ViewHash] =
    Order.by[ViewHash, ByteString](_.hash.getCryptographicEvidence)(ByteStringUtil.orderByteString)
}

/** A confirmation request is identified by the sequencer timestamp. */
final case class RequestId(private val ts: CantonTimestamp) extends PrettyPrintingFromCompanion {
  def unwrap: CantonTimestamp = ts

  def toProtoPrimitive: Long = ts.toProtoPrimitive

  override def prettyCompanion: PrettyPrintingCompanion[RequestId] = RequestId
}

object RequestId extends PrettyPrintingCompanion[RequestId] {

  override protected val pretty: Pretty[RequestId] = prettyOfClass(unnamedParam(_.ts))

  implicit val requestIdOrdering: Ordering[RequestId] =
    Ordering.by[RequestId, CantonTimestamp](_.unwrap)
  implicit val requestIdOrder: Order[RequestId] = Order.fromOrdering[RequestId]

  def fromProtoPrimitive(requestIdP: Long): ParsingResult[RequestId] =
    CantonTimestamp.fromProtoPrimitive(requestIdP).map(RequestId(_))
}

sealed abstract class ReassignmentId extends PrettyPrintingFromCompanion {
  protected val version: Byte
  protected val payload: ByteString

  def toBytes: ByteString = {
    val buf = new ArrayBuffer[Byte](1 + payload.size)
    buf += version
    buf ++= payload.toByteArray
    ByteString.copyFrom(buf.toArray)
  }

  def toProtoPrimitive: String = HexString.toHexString(toBytes)
  def toProtoV30: v30.ReassignmentId = v30.ReassignmentId(id = toProtoPrimitive)

  override def prettyCompanion: PrettyPrintingCompanion[ReassignmentId] = ReassignmentId
}

object ReassignmentId extends PrettyPrintingCompanion[ReassignmentId] {
  implicit val eqReassignmentId: Eq[ReassignmentId] = Eq.fromUniversalEquals

  @VisibleForTesting
  override protected val pretty: Pretty[ReassignmentId] =
    prettyOfString(rid => s"ReassignmentId(${rid.toProtoPrimitive})")

  @VisibleForTesting
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  def tryCreate(hex: String): ReassignmentId =
    fromProtoPrimitive(hex, ProtocolVersionValidation.NoValidation).valueOr(err =>
      throw new IllegalArgumentException(err.message)
    )

  def fromProtoPrimitive(
      str: String,
      pvv: ProtocolVersionValidation,
  ): ParsingResult[ReassignmentId] =
    fromProtoPrimitive(str, field = "reassignment_id", pvv)

  private def fromProtoPrimitive(
      hex: String,
      field: String,
      pvv: ProtocolVersionValidation,
  ): ParsingResult[ReassignmentId] =
    for {
      firstByteInChars <- Either
        .cond(
          hex.nonEmpty,
          hex.take(2),
          ProtoDeserializationError
            .ValueConversionError(
              field = field,
              error = "no ReassignmentId version",
            ),
        )
      versionByte <-
        HexString
          .parseToByteString(firstByteInChars)
          .toRight(
            ProtoDeserializationError
              .StringConversionError(error = "invalid hex", field = Some(field))
          )
      reassignmentId <- versionByte.byteAt(0) match {
        case V0.version =>
          fromProtoPrimitiveV0(hex = hex, field = field, pvv = pvv)
        case b =>
          Left(
            ProtoDeserializationError
              .ValueConversionError(field = field, error = s"invalid version: ${b.toInt}")
          )
      }
    } yield reassignmentId

  private def fromProtoPrimitiveV0(
      hex: String,
      field: String,
      pvv: ProtocolVersionValidation,
  ) =
    ProtoValidation
      .validateLength(hex.toSeq, field, pvv, V0.maxLengthString)
      .flatMap(hexString =>
        HexString
          .parseToByteString(hexString.toString)
          .toRight("invalid hex")
          .leftMap(err => ProtoDeserializationError.StringConversionError(err, Some(field)))
      )
      .map(fromBytes)

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      reassignmentIdP: v30.ReassignmentId,
  ): ParsingResult[ReassignmentId] =
    ProtoValidation.validateThen(reassignmentIdP.id, "id", pvv) { case (str, field) =>
      fromProtoPrimitive(str, field, pvv)
    }

  def fromBytes(bytes: ByteString): ReassignmentId = V0(bytes.substring(1))

  def fromBytes(bytes: Array[Byte]): ReassignmentId =
    fromBytes(ByteString.copyFrom(bytes))

  def apply(
      source: Source[SynchronizerId],
      target: Target[SynchronizerId],
      unassignmentTs: CantonTimestamp,
      contractIdCounters: Iterable[(LfContractId, ReassignmentCounter)],
  ): ReassignmentId = V0(source, target, unassignmentTs, contractIdCounters.toMap)

  def single(
      source: Source[SynchronizerId],
      target: Target[SynchronizerId],
      unassignmentTs: CantonTimestamp,
      contractId: LfContractId,
      reassignmentCounter: ReassignmentCounter,
  ): ReassignmentId = apply(source, target, unassignmentTs, Seq((contractId, reassignmentCounter)))

  final case class V0 private[ReassignmentId] (override val payload: ByteString)
      extends ReassignmentId {
    override val version: Byte = V0.version
  }

  object V0 {
    private[ReassignmentId] val version: Byte = 0x00

    // (1 version byte + 2 bytes multi hash + 32 bytes sha256 digest) * 2 for hex string encoding
    private[ReassignmentId] val maxLengthString: ValidationParam[PositiveInt] =
      ValidationParam(
        ProtocolVersion.v38 ->
          PositiveInt.tryCreate((1 + 2 + HashAlgorithm.Sha256.length.toInt) * 2)
      )

    def apply(
        source: Source[SynchronizerId],
        target: Target[SynchronizerId],
        unassignmentTs: CantonTimestamp,
        contractIdCounters: Map[LfContractId, ReassignmentCounter],
    ): ReassignmentId = {
      val builder = Hash.build(HashPurpose.ReassignmentId, HashAlgorithm.Sha256)
      builder.addString(source.unwrap.toProtoPrimitive)
      builder.addString(target.unwrap.toProtoPrimitive)
      builder.addLong(unassignmentTs.toProtoPrimitive)
      contractIdCounters.view.toSeq.sortBy(_._1.coid).foreach {
        case (contractId, reassignmentCounter) =>
          builder.addString(contractId.coid)
          builder.addLong(reassignmentCounter.toProtoPrimitive)
      }
      V0(builder.finish().getCryptographicEvidence)
    }
  }

  // The node's own database: the ids were validated when they were stored.
  @SuppressWarnings(Array("com.digitalasset.canton.NoProtocolVersionValidation"))
  implicit val getResultReassignmentId: GetResult[ReassignmentId] =
    GetResult(r =>
      fromProtoPrimitive(r.nextString(), ProtocolVersionValidation.NoValidation).valueOr(err =>
        throw new DbDeserializationException(
          s"Failed to deserialize reassignment id: ${err.message}"
        )
      )
    )
  implicit val setResultReassignmentId: SetParameter[ReassignmentId] = (v, pp) =>
    pp >> v.toProtoPrimitive
}
