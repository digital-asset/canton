// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology

import cats.kernel.{Eq, Order}
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.ProtoDeserializationError.{FieldNotSet, ValueConversionError}
import com.digitalasset.canton.config.CantonRequireTypes.{String255, String3, String300}
import com.digitalasset.canton.config.RequireTypes.{InvariantViolation, NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.data.SynchronizerSuccessor
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.resource.ToDbPrimitive
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.db.DbDeserializationException
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.PhysicalSynchronizerId.primaryDelimiter
import com.digitalasset.canton.topology.admin.v30 as adminProtoV30
import com.digitalasset.canton.topology.admin.v30.Synchronizer.Kind
import com.digitalasset.canton.version.{HashingSchemeVersion, ProtocolVersion}
import com.digitalasset.canton.{LedgerParticipantId, LfPartyId, ProtoDeserializationError}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import io.circe.Encoder
import slick.jdbc.{GetResult, PositionedParameters, SetParameter}

import scala.language.implicitConversions

/** Top level trait representing an identity within the system */
sealed trait Identity
    extends HasUniqueIdentifier
    with Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def toProtoPrimitive: String = uid.toProtoPrimitive

  /** returns the string representation used in console filters (maps to the uid) */
  def filterString: String = uid.toProtoPrimitive

  override def prettyCompanion: PrettyPrintingCompanion[this.type] = Identity
}

object Identity extends PrettyPrintingCompanion[Identity] {
  override protected val pretty: Pretty[Identity] = prettyOfParam(_.uid)
}

sealed trait NodeIdentity extends Identity {
  def member: Member
}

sealed trait MemberCode {

  def threeLetterId: String3

  def toProtoPrimitive: String = threeLetterId.unwrap

}

object MemberCode {

  implicit val eqMemberCode: Eq[MemberCode] = Eq.fromUniversalEquals

  def fromProtoPrimitive_(code: String): Either[String, MemberCode] =
    String3.create(code).flatMap {
      case MediatorId.Code.threeLetterId => Right(MediatorId.Code)
      case ParticipantId.Code.threeLetterId => Right(ParticipantId.Code)
      case SequencerId.Code.threeLetterId => Right(SequencerId.Code)
      case _ => Left(s"Unknown three letter type $code")
    }

  def fromProtoPrimitive(
      code: String,
      field: String,
  ): ParsingResult[MemberCode] =
    fromProtoPrimitive_(code).leftMap(ValueConversionError(field, _))

}

/** A member in a synchronizer such as a participant and or synchronizer entities
  *
  * A member can be addressed and talked to on the transaction level through the sequencer.
  */
sealed trait Member extends Identity with Product with Serializable {

  def code: MemberCode

  def description: String

  override def toProtoPrimitive: String = toLengthLimitedString.unwrap

  def toLengthLimitedString: String300 =
    String300.tryCreate(
      s"${code.threeLetterId.unwrap}${UniqueIdentifier.delimiter}${uid.toProtoPrimitive}"
    )

  override def prettyCompanion: PrettyPrintingCompanion[Member] = Member
}

object Member extends PrettyPrintingCompanion[Member] {
  implicit val eqMember: Eq[Member] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[Member] =
    prettyOfString(inst =>
      inst.code.threeLetterId.unwrap + UniqueIdentifier.delimiter + inst.uid.show
    )

  def fromProtoPrimitive_(member: String): Either[String, Member] = {
    // The first three letters of the string identify the type of member
    val (typ, uidS) = member.splitAt(3)

    def mapToType(code: MemberCode, uid: UniqueIdentifier): Either[String, Member] =
      code match {
        case MediatorId.Code => Right(MediatorId(uid))
        case ParticipantId.Code => Right(ParticipantId(uid))
        case SequencerId.Code => Right(SequencerId(uid))
      }

    // expecting COD::<uid>
    val dlen = UniqueIdentifier.delimiter.length

    for {
      _ <- Either.cond(
        member.length > 3 + (2 * dlen),
        (),
        s"Invalid member `$member`, expecting <three-letter-code>::id::fingerprint.",
      )
      _ <- Either.cond(
        member.substring(3, 3 + dlen) === UniqueIdentifier.delimiter,
        (),
        s"Expected delimiter ${UniqueIdentifier.delimiter} after three letter code of `$member`",
      )
      code <- MemberCode.fromProtoPrimitive_(typ)
      uid <- UniqueIdentifier.fromProtoPrimitive_(uidS.substring(dlen)).leftMap(_.message)
      member <- mapToType(code, uid)
    } yield member
  }

  def fromProtoPrimitive(
      member: String,
      fieldName: String,
  ): ParsingResult[Member] =
    fromProtoPrimitive_(member).leftMap(ValueConversionError(fieldName, _))

  // Use the same ordering as for what we use in the database
  implicit val memberOrdering: Ordering[Member] = Ordering.by(_.toLengthLimitedString.unwrap)

  /** Instances for slick to set and get members. Not exposed by default as other types derived from
    * [[Member]] have their own persistence schemes ([[ParticipantId]]).
    */
  object DbStorageImplicits {
    implicit val memberIdToDbPrimitive: ToDbPrimitive[Member, String300] =
      ToDbPrimitive(_.toLengthLimitedString)
    implicit val getResultMember: GetResult[Member] = GetResult { r =>
      Member
        .fromProtoPrimitive_(r.nextString())
        .valueOr(err => throw new DbDeserializationException(err))
    }
  }
}

sealed trait Synchronizer
    extends HasUniqueIdentifier
    with PrettyPrintingFromCompanion
    with Product
    with Serializable {

  def logical: SynchronizerId

  def toProtoPrimitive: String

  def isCompatibleWith(other: Synchronizer): Boolean = (this, other) match {
    case (a: PhysicalSynchronizerId, b: PhysicalSynchronizerId) => a === b
    case (a, b) => a.logical === b.logical
  }

  def toProtoV30: adminProtoV30.Synchronizer = {
    import adminProtoV30.Synchronizer.*

    this match {
      case lsid: SynchronizerId =>
        adminProtoV30.Synchronizer(Kind.Id(lsid.toProtoPrimitive))

      case psid: PhysicalSynchronizerId =>
        adminProtoV30.Synchronizer(Kind.PhysicalId(psid.toProtoPrimitive))
    }
  }
}

object Synchronizer {
  implicit val eqSynchronizer: Eq[Synchronizer] = Eq.fromUniversalEquals

  def fromProtoV30(proto: adminProtoV30.Synchronizer): ParsingResult[Synchronizer] =
    proto.kind match {
      case Kind.Empty => FieldNotSet("kind").asLeft
      case Kind.Id(lsidP) => SynchronizerId.fromProtoPrimitive(lsidP, "id")
      case Kind.PhysicalId(psidP) =>
        OpaquePhysicalSynchronizerId
          .fromProtoPrimitive(psidP, "physical_id")
          .flatMap(_.parseAsPhysical().leftMap(err => ValueConversionError("physical_id", err)))
    }

  /** Parses a string protobuf field to either a logical or physical synchronizer ID. Fails if the
    * string can't be parsed to either.
    *
    * @param value
    *   value to parse
    * @param fieldName
    *   name of the proto field
    */
  def fromLogicalOrPhysicalString(
      value: String,
      fieldName: String,
  ): Either[ProtoDeserializationError, Synchronizer] =
    SynchronizerId
      .fromProtoPrimitive(value, fieldName)
      .orElse(
        OpaquePhysicalSynchronizerId
          .fromProtoPrimitive(value, fieldName)
          .flatMap(_.parseAsPhysical().leftMap(err => ValueConversionError(fieldName, err)))
      )

  implicit val getResultSynchronizer: GetResult[Synchronizer] = GetResult { r =>
    val str = r.nextString()
    fromLogicalOrPhysicalString(str, "synchronizer_id").valueOr(err =>
      throw new DbDeserializationException(err.message)
    )
  }

  implicit val setParameterSynchronizer: SetParameter[Synchronizer] = (v: Synchronizer, pp) =>
    pp >> v.toProtoPrimitive
}

final case class SynchronizerId(uid: UniqueIdentifier) extends Synchronizer with Identity {
  def unwrap: UniqueIdentifier = uid
  def toLengthLimitedString: String255 = uid.toLengthLimitedString

  override def logical: SynchronizerId = this
}

object SynchronizerId {
  implicit val orderSynchronizerId: Order[SynchronizerId] =
    Order.by[SynchronizerId, String](_.toProtoPrimitive)
  implicit val synchronizerIdEncoder: Encoder[SynchronizerId] =
    Encoder.encodeString.contramap(_.unwrap.toProtoPrimitive)

  val orderingIdentifierThenNamespace =
    Ordering.by[SynchronizerId, UniqueIdentifier](_.uid)(
      UniqueIdentifier.orderingIdentifierThenNamespace
    )

  // Instances for slick (db) queries
  implicit val getResultSynchronizerId: GetResult[SynchronizerId] =
    UniqueIdentifier.getResult.andThen(SynchronizerId(_))

  implicit val getResultSynchronizerIdO: GetResult[Option[SynchronizerId]] =
    UniqueIdentifier.getResultO.andThen(_.map(SynchronizerId(_)))

  implicit val synchronizerIdToDbPrimitive: ToDbPrimitive[SynchronizerId, String255] =
    ToDbPrimitive(_.toLengthLimitedString)

  def fromProtoPrimitive(
      proto: String,
      fieldName: String,
  ): ParsingResult[SynchronizerId] =
    UniqueIdentifier.fromProtoPrimitive(proto, fieldName).map(SynchronizerId(_))

  def tryFromString(str: String): SynchronizerId = SynchronizerId(
    UniqueIdentifier.tryFromProtoPrimitive(str)
  )

  def fromString(str: String): Either[String, SynchronizerId] =
    UniqueIdentifier.fromProtoPrimitive_(str).map(SynchronizerId(_)).leftMap(_.message)
}

/** An opaque representation of [[PhysicalSynchronizerId]] that does not parse or validate its
  * [[com.digitalasset.canton.version.ProtocolVersion]]. Intended use: for LSUs, nodes that didn't
  * yet upgrade to the latest minor may not be aware of a new PV. They should be able to parse and
  * process the `LsuAnnouncement`, `LsuSequencerConnectionSuccessor` topology mappings. From the
  * successor connection configuration creation on, a [[PhysicalSynchronizerId]] should be used as
  * the node is expected to know how to connect the successor with its PV.
  */
final case class OpaquePhysicalSynchronizerId(
    logical: SynchronizerId,
    serial: NonNegativeInt,
    protocolVersionNumber: Int,
) extends PrettyPrintingFromCompanion {
  val protocolVersionString: String = protocolVersionNumber match {
    case Int.MaxValue => "dev"
    case _ => protocolVersionNumber.toString
  }
  def suffix: String = s"$protocolVersionString${PhysicalSynchronizerId.secondaryDelimiter}$serial"
  def uid: UniqueIdentifier = logical.uid

  def toLengthLimitedString: String300 =
    String300.tryCreate(
      s"${logical.toLengthLimitedString}${PhysicalSynchronizerId.primaryDelimiter}$suffix"
    )

  def toProtoPrimitive: String = toLengthLimitedString.unwrap

  def parseAsPhysical(allowDeletedPv: Boolean = true): Either[String, PhysicalSynchronizerId] =
    ProtocolVersion
      .create(protocolVersionString, allowDeleted = allowDeletedPv)
      .map(protocolVersion => PhysicalSynchronizerId(logical, serial, protocolVersion))

  override def prettyCompanion: PrettyPrintingCompanion[OpaquePhysicalSynchronizerId] =
    OpaquePhysicalSynchronizerId
}

object OpaquePhysicalSynchronizerId extends PrettyPrintingCompanion[OpaquePhysicalSynchronizerId] {
  implicit val eqOpaquePhysicalSynchronizerId: Eq[OpaquePhysicalSynchronizerId] =
    Eq.fromUniversalEquals

  def apply(
      logical: SynchronizerId,
      serial: NonNegativeInt,
      protocolVersionNumber: Int,
  ): OpaquePhysicalSynchronizerId =
    new OpaquePhysicalSynchronizerId(logical, serial, protocolVersionNumber)

  implicit val aPhysicalSynchronizerIdOrdering: Ordering[OpaquePhysicalSynchronizerId] =
    Ordering.by(psid =>
      (psid.logical.toLengthLimitedString.unwrap, psid.serial, psid.protocolVersionNumber)
    )

  def fromString(raw: String): Either[String, OpaquePhysicalSynchronizerId] = {
    val elements = raw.split(primaryDelimiter)
    val elementsCount = elements.sizeIs

    if (elementsCount === 3) {
      for {
        lsid <- SynchronizerId.fromString(elements.take(2).mkString(primaryDelimiter))
        suffix = elements(2)
        suffixComponents = suffix.split("-")
        _ <- Either.cond(
          suffixComponents.lengthCompare(2) === 0,
          (),
          s"Cannot parse $suffix as a physical synchronizer id suffix",
        )
        pv <- suffixComponents(0) match {
          case "dev" => Right(Int.MaxValue)
          case _ =>
            suffixComponents(0).toIntOption.toRight(
              s"Cannot parse ${suffixComponents(0)} to an int"
            )
        }
        serialInt <- suffixComponents(1).toIntOption.toRight(
          s"Cannot parse ${suffixComponents(1)} to an int"
        )
        serial <- NonNegativeInt.create(serialInt).leftMap(_.message)
      } yield OpaquePhysicalSynchronizerId(lsid, serial, pv)
    } else
      Left(s"Unable to parse `$raw` as physical synchronizer id")
  }

  def fromProtoPrimitive(
      proto: String,
      field: String,
  ): ParsingResult[OpaquePhysicalSynchronizerId] =
    fromString(proto).leftMap(ValueConversionError(field, _))

  def tryFromString(raw: String): OpaquePhysicalSynchronizerId =
    fromString(raw).valueOr(err => throw new IllegalArgumentException(err))

  override protected val pretty: Pretty[OpaquePhysicalSynchronizerId] =
    prettyOfString(id =>
      id.logical.show ++ PhysicalSynchronizerId.primaryDelimiter ++ id.protocolVersionString.show ++
        PhysicalSynchronizerId.secondaryDelimiter ++ id.serial.show
    )

  def unparseablePSIdMessage(successor: SynchronizerSuccessor, err: String): String =
    s"Successor synchronizer ${successor.psid} is not supported by this node's binary. Please upgrade Canton before ${successor.upgradeTime} to ensure continuous operation: $err"
}

final case class PhysicalSynchronizerId(
    logical: SynchronizerId,
    serial: NonNegativeInt,
    protocolVersion: ProtocolVersion,
) extends Synchronizer {
  def suffix: String = s"$protocolVersion${PhysicalSynchronizerId.secondaryDelimiter}$serial"
  def uid: UniqueIdentifier = logical.uid

  def toLengthLimitedString: String300 = opaque.toLengthLimitedString

  /** Synchronizer identifier to use for the computation of the external signing hash
    */
  // TODO(i30737): Change again to logical once mediator state is transferred
  def forExternalTransactionHashing: Synchronizer = this

  override def toProtoPrimitive: String = toLengthLimitedString.unwrap

  override def prettyCompanion: PrettyPrintingCompanion[PhysicalSynchronizerId] =
    PhysicalSynchronizerId

  def incrementSerial: Either[InvariantViolation, PhysicalSynchronizerId] =
    serial.increment.map(next => this.copy(serial = next.toNonNegative))

  val opaque: OpaquePhysicalSynchronizerId =
    OpaquePhysicalSynchronizerId(logical, serial, protocolVersion.v)
}

object PhysicalSynchronizerId extends PrettyPrintingCompanion[PhysicalSynchronizerId] {
  implicit val eqPhysicalSynchronizerId: Eq[PhysicalSynchronizerId] = Eq.fromUniversalEquals

  private[topology] val primaryDelimiter: String = "::" // Between lsid and suffix
  private[topology] val secondaryDelimiter: String = "-" // Between components of the suffix

  override protected val pretty: Pretty[PhysicalSynchronizerId] =
    prettyOfString(id =>
      id.logical.show ++ PhysicalSynchronizerId.primaryDelimiter ++ id.protocolVersion.show ++
        PhysicalSynchronizerId.secondaryDelimiter ++ id.serial.show
    )

  def apply(
      synchronizerId: SynchronizerId,
      staticSynchronizerParameters: StaticSynchronizerParameters,
  ): PhysicalSynchronizerId =
    PhysicalSynchronizerId(
      synchronizerId,
      staticSynchronizerParameters.serial,
      staticSynchronizerParameters.protocolVersion,
    )

  implicit val physicalSynchronizerIdOrdering: Ordering[PhysicalSynchronizerId] =
    Ordering.by(psid =>
      (psid.logical.toLengthLimitedString.unwrap, psid.serial, psid.protocolVersion)
    )

  def fromProtoPrimitive(proto: String, field: String): ParsingResult[PhysicalSynchronizerId] =
    OpaquePhysicalSynchronizerId
      .fromString(proto)
      .flatMap(_.parseAsPhysical())
      .leftMap(ValueConversionError(field, _))

  def fromString(raw: String): Either[String, PhysicalSynchronizerId] =
    OpaquePhysicalSynchronizerId.fromString(raw).flatMap(_.parseAsPhysical())

  def tryFromString(raw: String): PhysicalSynchronizerId =
    OpaquePhysicalSynchronizerId
      .fromString(raw)
      .flatMap(_.parseAsPhysical())
      .valueOr(err => throw new IllegalArgumentException(err))

  implicit val getResultSynchronizerId: GetResult[PhysicalSynchronizerId] = GetResult { r =>
    OpaquePhysicalSynchronizerId
      .tryFromString(r.nextString())
      .parseAsPhysical(allowDeletedPv = true)
      .valueOr(err =>
        throw new DbDeserializationException(s"Cannot convert to physical synchronizer id: $err")
      )
  }

  implicit val getResultSynchronizerIdO: GetResult[Option[PhysicalSynchronizerId]] =
    GetResult { r =>
      r.nextStringOption()
        .map(
          OpaquePhysicalSynchronizerId
            .tryFromString(_)
            .parseAsPhysical(allowDeletedPv = true)
            .valueOr(err =>
              throw new DbDeserializationException(
                s"Cannot convert to physical synchronizer id: $err"
              )
            )
        )
    }

  implicit val setParameterSynchronizerId: SetParameter[PhysicalSynchronizerId] =
    (d: PhysicalSynchronizerId, pp: PositionedParameters) => pp >> d.toLengthLimitedString.unwrap
  implicit val setParameterSynchronizerIdO: SetParameter[Option[PhysicalSynchronizerId]] =
    (d: Option[PhysicalSynchronizerId], pp: PositionedParameters) =>
      pp >> d.map(_.toLengthLimitedString.unwrap)
}

/** A participant identifier */
final case class ParticipantId(uid: UniqueIdentifier) extends Member with NodeIdentity {

  override def code: MemberCode = ParticipantId.Code

  override val description: String = "participant"

  def adminParty: PartyId = PartyId(uid)
  def toLf: LedgerParticipantId = LedgerParticipantId.assertFromString(uid.toProtoPrimitive)

  override def member: Member = this
}

object ParticipantId {

  implicit val eqParticipantId: Eq[ParticipantId] = Eq.fromUniversalEquals

  object Code extends MemberCode {
    val threeLetterId: String3 = String3.tryCreate("PAR")
  }
  def apply(identifier: String, namespace: Namespace): ParticipantId =
    ParticipantId(UniqueIdentifier.tryCreate(identifier, namespace))

  /** create a participant from a string
    *
    * used in testing
    */
  @VisibleForTesting
  def apply(addr: String): ParticipantId =
    ParticipantId(UniqueIdentifier.tryCreate(addr, "default"))

  implicit val ordering: Ordering[ParticipantId] = Ordering.by(_.uid.toProtoPrimitive)

  val orderingIdentifierThenNamespace =
    Ordering.by[ParticipantId, UniqueIdentifier](_.uid)(
      UniqueIdentifier.orderingIdentifierThenNamespace
    )

  def fromProtoPrimitive(
      proto: String,
      fieldName: String,
  ): ParsingResult[ParticipantId] =
    Member.fromProtoPrimitive(proto, fieldName).flatMap {
      case x: ParticipantId => Right(x)
      case y =>
        Left(
          ProtoDeserializationError
            .ValueDeserializationError(s"Value $y is not of type `ParticipantId`", fieldName)
        )
    }

  def tryFromProtoPrimitive(str: String): ParticipantId =
    fromProtoPrimitive(str, "").valueOr(err => throw new IllegalArgumentException(err.message))

  /** Parse a participant from a bare unique identifier (no `PAR::` member prefix). */
  def fromProtoPrimitiveUid(
      uid: String,
      fieldName: String,
  ): ParsingResult[ParticipantId] =
    UniqueIdentifier.fromProtoPrimitive(uid, fieldName).map(ParticipantId(_))

  // Instances for slick (db) queries
  implicit val getResultParticipantId: GetResult[ParticipantId] =
    UniqueIdentifier.getResult.andThen(ParticipantId(_))
  implicit val participantIdToDbPrimitive: ToDbPrimitive[ParticipantId, String255] =
    ToDbPrimitive(_.uid.toLengthLimitedString)
}

object Party {
  implicit def partyToPartyId(party: Party): PartyId = party.partyId
}

sealed trait Party extends Identity with Product with Serializable {
  override def uid: UniqueIdentifier
  def partyId: PartyId
  def toLf: LfPartyId = LfPartyId.assertFromString(uid.toProtoPrimitive)
}

/** The `private` annotation, coupled with the @VisibleForTesting for methods that create
  * [[ExternalParty]], ensure that the class can be used only in tests.
  */
final case class ExternalParty private (
    partyId: PartyId,
    signingFingerprints: NonEmpty[Seq[Fingerprint]],
    signingThreshold: PositiveInt,
    preferredHashingSchemeVersion: HashingSchemeVersion,
) extends Party {
  override def uid: UniqueIdentifier = partyId.uid

  /** The annotation ensures that [[ExternalParty]] is used only in tests.
    */
  @VisibleForTesting
  private[canton] def copy(
      partyId: PartyId = partyId,
      signingFingerprints: NonEmpty[Seq[Fingerprint]] = signingFingerprints,
      signingThreshold: PositiveInt = signingThreshold,
      preferredHashingSchemeVersion: HashingSchemeVersion = preferredHashingSchemeVersion,
  ): ExternalParty =
    new ExternalParty(partyId, signingFingerprints, signingThreshold, preferredHashingSchemeVersion)
}

object ExternalParty {

  /** The annotation ensures that [[ExternalParty]] is used only in tests.
    */
  @VisibleForTesting
  def apply(
      partyId: PartyId,
      signingFingerprints: NonEmpty[Seq[Fingerprint]],
      signingThreshold: PositiveInt,
      preferredHashingSchemeVersion: HashingSchemeVersion,
  ) =
    new ExternalParty(partyId, signingFingerprints, signingThreshold, preferredHashingSchemeVersion)
}

/** A party identifier based on a unique identifier
  */
final case class PartyId(uid: UniqueIdentifier) extends Party {
  def partyId: PartyId = this
}

object PartyId {

  implicit val eqPartyId: Eq[PartyId] = Eq.fromUniversalEquals

  implicit val ordering: Ordering[PartyId] = Ordering.by(x => x.toProtoPrimitive)
  implicit val getResultPartyId: GetResult[PartyId] =
    UniqueIdentifier.getResult.andThen(PartyId(_))
  implicit val partyIdToDbPrimitive: ToDbPrimitive[PartyId, String255] =
    ToDbPrimitive(_.uid.toLengthLimitedString)

  def tryCreate(identifier: String, namespace: Namespace): PartyId =
    PartyId(UniqueIdentifier.tryCreate(identifier, namespace))
  def tryCreate(identifier: String, fingerprint: Fingerprint): PartyId =
    PartyId(UniqueIdentifier.tryCreate(identifier, fingerprint))

  def fromLfParty(lfParty: LfPartyId): Either[String, PartyId] =
    UniqueIdentifier.fromProtoPrimitive_(lfParty).map(PartyId(_)).leftMap(_.message)

  def tryFromLfParty(lfParty: LfPartyId): PartyId =
    fromLfParty(lfParty) match {
      case Right(partyId) => partyId
      case Left(e) => throw new IllegalArgumentException(e)
    }

  def fromProtoPrimitive(str: String, fieldName: String): ParsingResult[PartyId] = (for {
    lfPartyId <- LfPartyId.fromString(str)
    partyId <- fromLfParty(lfPartyId)
  } yield partyId).leftMap(ValueConversionError(fieldName, _))

  def tryFromProtoPrimitive(str: String): PartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive(str)
  )

}

/** Represents a mediator group, containing only mediators that have at least 1 signing key.
  * @param index
  *   uniquely identifies the group, just like [[MediatorId]] for single mediators.
  * @param active
  *   the active mediators belonging to the group
  * @param passive
  *   the passive mediators belonging to the group
  * @param threshold
  *   the minimum size of a quorum
  */
final case class MediatorGroup(
    index: MediatorGroupIndex,
    active: NonEmpty[Seq[MediatorId]],
    passive: Seq[MediatorId],
    threshold: PositiveInt,
) {
  def isActive: Boolean = active.sizeIs >= threshold.value

  def all: Seq[MediatorId] = active ++ passive
}

object MediatorGroup {
  type MediatorGroupIndex = NonNegativeInt
  val MediatorGroupIndex: NonNegativeInt.type = NonNegativeInt
}

final case class MediatorId(uid: UniqueIdentifier) extends Member with NodeIdentity {
  override def code: MemberCode = MediatorId.Code
  override val description: String = "mediator"
  override def member: Member = this
}

object MediatorId {
  object Code extends MemberCode {
    val threeLetterId = String3.tryCreate("MED")
  }

  def tryCreate(identifier: String, namespace: Namespace): MediatorId =
    MediatorId(UniqueIdentifier.tryCreate(identifier, namespace))

  def fromProtoPrimitiveUid(mediatorUid: String, fieldName: String): ParsingResult[MediatorId] =
    UniqueIdentifier.fromProtoPrimitive(mediatorUid, fieldName).map(MediatorId(_))

  def fromProtoPrimitive(
      mediatorId: String,
      fieldName: String,
  ): ParsingResult[MediatorId] = Member.fromProtoPrimitive(mediatorId, fieldName).flatMap {
    case medId: MediatorId => Right(medId)
    case _ =>
      Left(
        ProtoDeserializationError
          .ValueDeserializationError(s"Value `$mediatorId` is not of type MediatorId", fieldName)
      )
  }

}

/** Contains only sequencers from SequencerSynchronizerState that also have at least 1 signing key.
  *
  * When reading `threshold`, recall the contract of `SequencerSynchronizerState`: The system must
  * tolerate up to `min(threshold - 1, (active.size - 1)/3)` malicious active sequencers.
  */
final case class SequencerGroup(
    active: NonEmpty[Seq[SequencerId]],
    passive: Seq[SequencerId],
    threshold: PositiveInt,
)

final case class SequencerId(uid: UniqueIdentifier) extends Member with NodeIdentity {
  override def code: MemberCode = SequencerId.Code
  override val description: String = "sequencer"
  override def member: Member = this
}

object SequencerId {
  implicit val eqSequencerId: Eq[SequencerId] = Eq.fromUniversalEquals

  object Code extends MemberCode {
    val threeLetterId = String3.tryCreate("SEQ")
  }

  implicit val sequencerIdOrdering: Ordering[SequencerId] =
    Ordering.by(_.toProtoPrimitive)

  def tryCreate(identifier: String, namespace: Namespace): SequencerId =
    SequencerId(UniqueIdentifier.tryCreate(identifier, namespace))

  def fromProtoPrimitiveUid(sequencerUid: String, fieldName: String): ParsingResult[SequencerId] =
    UniqueIdentifier.fromProtoPrimitive(sequencerUid, fieldName).map(SequencerId(_))

  def fromProtoPrimitive(
      proto: String,
      fieldName: String,
  ): ParsingResult[SequencerId] =
    Member.fromProtoPrimitive(proto, fieldName).flatMap {
      case x: SequencerId => Right(x)
      case y =>
        Left(
          ProtoDeserializationError
            .ValueDeserializationError(s"Value $y is not of type `SequencerId`", fieldName)
        )
    }
}
