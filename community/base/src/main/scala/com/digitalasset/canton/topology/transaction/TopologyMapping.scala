// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.transaction

import cats.instances.order.*
import cats.syntax.apply.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import cats.{Eq, Monoid}
import com.digitalasset.canton.ProtoDeserializationError.{
  FieldNotSet,
  InvariantViolation,
  UnrecognizedEnum,
  ValueConversionError,
  ValueDeserializationError,
}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.data.{CantonTimestamp, SynchronizerSuccessor}
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.networking.{Endpoint, UrlValidator}
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParameters,
  SequencingParameters,
  TopologyLimitsView,
  v30,
  v31,
}
import com.digitalasset.canton.resource.ToDbPrimitive
import com.digitalasset.canton.sequencing.GrpcSequencerConnection
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.transaction.DelegationRestriction.{
  CanSignAllButNamespaceDelegations,
  CanSignAllMappings,
}
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.SynchronizerTrustCertificate.ParticipantTopologyFeatureFlag
import com.digitalasset.canton.topology.transaction.TopologyMapping.RequiredAuth.*
import com.digitalasset.canton.topology.transaction.TopologyMapping.{
  Code,
  MappingHash,
  RequiredAuth,
  newSigningKeys,
}
import com.digitalasset.canton.util.LoggerUtil
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{
  ProtoUnvalidatedSeq,
  ProtoUnvalidatedString,
  ProtoValidation,
  ValidationParam,
}
import com.digitalasset.canton.version.*
import com.digitalasset.canton.{LfPackageId, ProtoDeserializationError, SequencerAlias}
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting
import com.google.protobuf.ByteString
import monocle.Lens
import monocle.macros.GenLens
import org.slf4j.event.Level

import scala.annotation.nowarn
import scala.math.Ordering.Implicits.*
import scala.reflect.ClassTag

sealed trait TopologyMapping extends Product with Serializable with PrettyPrintingFromCompanion {
  self =>

  require(maybeUid.forall(_.namespace === namespace), "namespace is inconsistent")

  def companion: TopologyMappingCompanion

  /** Returns the code used to store & index this mapping */
  final def code: Code = companion.code

  /** The "primary" namespace authorizing the topology mapping. Used for filtering query results.
    */
  def namespace: Namespace

  /** The "primary" identity authorizing the topology mapping, optional as some mappings (namespace
    * delegations and decentralized namespace definitions) only have a namespace Used for filtering
    * query results.
    */
  def maybeUid: Option[UniqueIdentifier]

  /** The set of Uids referenced by this mapping */
  def referencedUids: Set[UniqueIdentifier]

  /** Returns authorization information
    *
    * Each topology transaction must be authorized directly or indirectly by all necessary
    * controllers of the given namespace.
    *
    * @param previous
    *   the previously validly authorized state (some state changes only need subsets of the
    *   authorizers)
    */
  def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth

  def restrictedToSynchronizer: Option[SynchronizerId]

  def toProtoV30: Either[String, v30.TopologyMapping]
  def toProtoV31: Either[String, v31.TopologyMapping]

  def uniqueKey: MappingHash

  final def select[TargetMapping <: TopologyMapping](implicit
      M: ClassTag[TargetMapping]
  ): Option[TargetMapping] = M.unapply(this)

  /** Check whether the mapping can be serialized to the specified proto version without loss of
    * information.
    */
  @nowarn("msg=parameter protoVersion in method canBeSerializedTo is never used")
  def canBeSerializedTo(protoVersion: ProtoVersion): Either[String, Unit] = ().asRight

}

object TopologyMapping {
  implicit val eqTopologyMapping: Eq[TopologyMapping] = Eq.fromUniversalEquals

  def newSigningKeys[T <: KeyMapping](
      current: T,
      previous: Option[TopologyTransaction[TopologyChangeOp.Replace, T]],
  ): Set[SigningPublicKey] = {
    val previouslyRegisteredKeys = previous.toList
      .flatMap(transaction => transaction.mapping.mappedSigningKeys)
      .toSet

    current.mappedSigningKeys -- previouslyRegisteredKeys
  }

  /** Bound the combined number of active and observer members of a synchronizer state mapping. */
  private[transaction] def validateActiveAndObserverCount(
      pvv: ProtocolVersionValidation,
      maxMembers: ValidationParam[PositiveInt],
      activeP: ProtoUnvalidatedSeq[?],
      observersP: ProtoUnvalidatedSeq[?],
  ): ParsingResult[Unit] = {
    val count = activeP.size + observersP.size
    ProtoValidation.validateCondition(pvv, maxMembers)(
      max => count <= max.unwrap,
      max =>
        ProtoDeserializationError.InvariantViolation(
          "active",
          s"$count active and observer members exceed the maximum of ${max.unwrap}",
        ),
    )
  }

  def participantIdFromProtoPrimitive(
      proto: String,
      fieldName: String,
  ): ParsingResult[ParticipantId] = {
    /*
    We changed some of the topology protobufs from `string participant_id` (member id, with PAR prefix)
    to string participant_uid` (uid of the participant, without PAR prefix).
    This allows backward compatible parsing.

    The fallback can be removed if/when all the topology transactions in the global synchronizer are
    recreated from scratch.
     */

    val participantIdOld = ParticipantId.fromProtoPrimitive(proto = proto, fieldName = fieldName)
    participantIdOld.orElse(
      ParticipantId.fromProtoPrimitiveUid(uid = proto, fieldName = fieldName)
    )
  }

  private[transaction] def buildUniqueKey(code: TopologyMapping.Code)(
      addUniqueKeyToBuilder: HashBuilder => HashBuilder
  ): MappingHash =
    MappingHash(
      addUniqueKeyToBuilder(
        Hash.build(HashPurpose.TopologyMappingUniqueKey, HashAlgorithm.Sha256)
      ).addInt(code.dbInt)
        .finish()
    )

  implicit val eqMappingHash: Eq[MappingHash] = Eq.fromUniversalEquals

  final case class MappingHash(hash: Hash) extends AnyVal

  sealed abstract class Code private (
      val code: String,
      val toProtoV30: v30.Enums.TopologyMappingCode,
  ) extends Product
      with Serializable {
    @inline final def dbInt: Int = toProtoV30.value
  }

  object Code {
    import v30.Enums.TopologyMappingCode as v30Code

    private implicit val eqV30Code: Eq[v30Code] = Eq.fromUniversalEquals

    implicit val eqCode: Eq[Code] = Eq.fromUniversalEquals

    case object NamespaceDelegation
        extends Code("nsd", v30Code.TOPOLOGY_MAPPING_CODE_NAMESPACE_DELEGATION)
    case object DecentralizedNamespaceDefinition
        extends Code("dnd", v30Code.TOPOLOGY_MAPPING_CODE_DECENTRALIZED_NAMESPACE_DEFINITION)

    case object OwnerToKeyMapping
        extends Code("otk", v30Code.TOPOLOGY_MAPPING_CODE_OWNER_TO_KEY_MAPPING)

    case object SynchronizerTrustCertificate
        extends Code("dtc", v30Code.TOPOLOGY_MAPPING_CODE_SYNCHRONIZER_TRUST_CERTIFICATE)
    case object ParticipantSynchronizerPermission
        extends Code("pdp", v30Code.TOPOLOGY_MAPPING_CODE_PARTICIPANT_PERMISSION)
    case object PartyHostingLimits
        extends Code("phl", v30Code.TOPOLOGY_MAPPING_CODE_PARTY_HOSTING_LIMITS)
    case object VettedPackages extends Code("vtp", v30Code.TOPOLOGY_MAPPING_CODE_VETTED_PACKAGES)

    case object PartyToParticipant
        extends Code("ptp", v30Code.TOPOLOGY_MAPPING_CODE_PARTY_TO_PARTICIPANT)

    case object SynchronizerParametersState
        extends Code("dop", v30Code.TOPOLOGY_MAPPING_CODE_SYNCHRONIZER_PARAMETERS_STATE)
    case object MediatorSynchronizerState
        extends Code("mds", v30Code.TOPOLOGY_MAPPING_CODE_MEDIATOR_SYNCHRONIZER_STATE)
    case object SequencerSynchronizerState
        extends Code("sds", v30Code.TOPOLOGY_MAPPING_CODE_SEQUENCER_SYNCHRONIZER_STATE)
    case object SequencingParametersState
        extends Code("sep", v30Code.TOPOLOGY_MAPPING_CODE_SEQUENCING_DYNAMIC_PARAMETERS_STATE)
    case object PartyToKeyMapping
        extends Code("ptk", v30Code.TOPOLOGY_MAPPING_CODE_PARTY_TO_KEY_MAPPING)

    case object LsuAnnouncement extends Code("lsu", v30Code.TOPOLOGY_MAPPING_CODE_LSU_ANNOUNCEMENT)
    case object LsuSequencerConnectionSuccessor
        extends Code("scs", v30Code.TOPOLOGY_MAPPING_CODE_SEQUENCER_CONNECTION_SUCCESSOR)

    val all: Seq[Code] = Seq(
      NamespaceDelegation,
      DecentralizedNamespaceDefinition,
      OwnerToKeyMapping,
      SynchronizerTrustCertificate,
      ParticipantSynchronizerPermission,
      PartyHostingLimits,
      VettedPackages,
      PartyToParticipant,
      SynchronizerParametersState,
      SequencingParametersState,
      MediatorSynchronizerState,
      SequencerSynchronizerState,
      SequencingParametersState,
      PartyToKeyMapping,
      LsuAnnouncement,
      LsuSequencerConnectionSuccessor,
    )

    val lsuMappings: Set[Code] =
      Set[Code](Code.LsuAnnouncement, Code.LsuSequencerConnectionSuccessor)

    // Note: we keep the effective LSU announcement even after the upgrade has happened
    val lsuMappingsExcludedFromUpgrade: NonEmpty[Set[Code]] =
      NonEmpty(Set, Code.LsuSequencerConnectionSuccessor: Code)

    val mappingsIncludedInUpgrade: Set[Code] = all.toSet -- lsuMappingsExcludedFromUpgrade

    def fromString(code: String): ParsingResult[Code] =
      all
        .find(_.code === code)
        .toRight(UnrecognizedEnum("TopologyMapping.Code", code, all.map(_.code)))

    def fromProtoV30(code: v30.Enums.TopologyMappingCode): ParsingResult[Code] =
      all
        .find(_.toProtoV30 === code)
        .toRight(UnrecognizedEnum("Enumis.TopologyMappingCode", code.value))

    implicit val topologyMappingCodeToDbPrimitive: ToDbPrimitive[Code, Int] = ToDbPrimitive(_.dbInt)

  }

  // Small wrapper to not have to work with a 2-tuple (Set[Namespace], Set[Fingerprint])
  final case class ReferencedAuthorizations(
      namespaces: Set[Namespace] = Set.empty,
      extraKeys: Set[Fingerprint] = Set.empty,
  ) extends PrettyPrintingFromCompanion {
    def isEmpty: Boolean =
      namespaces.isEmpty && extraKeys.isEmpty

    override def prettyCompanion: PrettyPrintingCompanion[ReferencedAuthorizations] =
      ReferencedAuthorizations
  }

  object ReferencedAuthorizations extends PrettyPrintingCompanion[ReferencedAuthorizations] {

    override protected val pretty: Pretty[ReferencedAuthorizations] = prettyOfClass(
      paramIfNonEmpty("namespaces", _.namespaces),
      paramIfNonEmpty("extraKeys", _.extraKeys),
    )

    val empty: ReferencedAuthorizations = ReferencedAuthorizations()

    implicit val monoid: Monoid[ReferencedAuthorizations] =
      new Monoid[ReferencedAuthorizations] {
        override def empty: ReferencedAuthorizations = ReferencedAuthorizations.empty

        override def combine(
            x: ReferencedAuthorizations,
            y: ReferencedAuthorizations,
        ): ReferencedAuthorizations =
          ReferencedAuthorizations(
            namespaces = x.namespaces ++ y.namespaces,
            extraKeys = x.extraKeys ++ y.extraKeys,
          )
      }
  }

  sealed trait RequiredAuth extends PrettyPrintingFromCompanion {
    def satisfiedByActualAuthorizers(
        provided: ReferencedAuthorizations
    ): Either[ReferencedAuthorizations, Unit]

    final def or(next: RequiredAuth): RequiredAuth =
      RequiredAuth.Or(this, next)

    final def and(next: RequiredAuth): RequiredAuth = (this, next) match {
      // simple optimization that squashes And(RequiredNamespaces, RequiredNamespaces) trivially into just RequiredNamespaces
      case (a: RequiredNamespaces, b: RequiredNamespaces) =>
        RequiredNamespaces(
          namespaces = a.namespaces ++ b.namespaces,
          extraKeys = a.extraKeys ++ b.extraKeys,
        )
      case _ =>
        RequiredAuth.And(this, next)
    }

    /** Authorizations referenced by this instance. Note that the result is not equivalent to this
      * instance, as an "or" gets translated to an "and". Instead, the result indicates which
      * authorization keys need to be evaluated in order to check if this RequiredAuth is met.
      */
    def referenced: ReferencedAuthorizations

  }

  object RequiredAuth {

    final case class RequiredNamespaces(
        namespaces: Set[Namespace],
        extraKeys: Set[Fingerprint] = Set.empty,
    ) extends RequiredAuth {
      override def satisfiedByActualAuthorizers(
          provided: ReferencedAuthorizations
      ): Either[ReferencedAuthorizations, Unit] = {
        val missingNamespaces = namespaces.filter(ns => !provided.namespaces(ns))
        val missingKeys = extraKeys.filter(key => !provided.extraKeys(key))
        Either.cond(
          missingNamespaces.isEmpty && missingKeys.isEmpty,
          (),
          ReferencedAuthorizations(namespaces = missingNamespaces, extraKeys = missingKeys),
        )
      }

      override lazy val referenced: ReferencedAuthorizations =
        ReferencedAuthorizations(namespaces = namespaces, extraKeys = extraKeys)

      override def prettyCompanion: PrettyPrintingCompanion[RequiredNamespaces] =
        RequiredNamespaces
    }

    object RequiredNamespaces extends PrettyPrintingCompanion[RequiredNamespaces] {

      override protected val pretty: Pretty[RequiredNamespaces] = prettyOfClass(
        unnamedParam(_.namespaces.toSeq.sortBy(_.toProtoPrimitive)),
        paramIfNonEmpty("extra keys", _.extraKeys.toSeq.sortBy(_.toProtoPrimitive)),
      )

      def apply(hasNamespace: HasNamespace*): RequiredNamespaces = RequiredNamespaces(
        hasNamespace.map(_.namespace).toSet
      )
    }

    private[topology] final case class Or(
        first: RequiredAuth,
        second: RequiredAuth,
    ) extends RequiredAuth {
      override def satisfiedByActualAuthorizers(
          provided: ReferencedAuthorizations
      ): Either[ReferencedAuthorizations, Unit] =
        first
          .satisfiedByActualAuthorizers(provided)
          .orElse(second.satisfiedByActualAuthorizers(provided))

      override lazy val referenced: ReferencedAuthorizations =
        ReferencedAuthorizations.monoid.combine(first.referenced, second.referenced)

      override def prettyCompanion: PrettyPrintingCompanion[Or] = Or
    }

    private[topology] object Or extends PrettyPrintingCompanion[Or] {
      override protected val pretty: Pretty[Or] =
        prettyOfString(inst => show"(${inst.first} || ${inst.second})")
    }

    private[topology] final case class And(
        first: RequiredAuth,
        second: RequiredAuth,
    ) extends RequiredAuth {
      override def satisfiedByActualAuthorizers(
          provided: ReferencedAuthorizations
      ): Either[ReferencedAuthorizations, Unit] =
        first
          .satisfiedByActualAuthorizers(provided)
          .toEitherNel
          .combine(second.satisfiedByActualAuthorizers(provided).toEitherNel)
          .leftMap(_.reduce)

      override def referenced: ReferencedAuthorizations =
        ReferencedAuthorizations.monoid.combine(first.referenced, second.referenced)

      override def prettyCompanion: PrettyPrintingCompanion[And] = And
    }

    private[topology] object And extends PrettyPrintingCompanion[And] {
      override protected val pretty: Pretty[And] =
        prettyOfString(inst => show"(${inst.first} && ${inst.second})")
    }

  }

  @nowarn("cat=deprecation")
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      proto: v30.TopologyMapping,
  ): ParsingResult[TopologyMapping] =
    proto.mapping match {
      case v30.TopologyMapping.Mapping.Empty =>
        FieldNotSet("mapping").asLeft
      case v30.TopologyMapping.Mapping.NamespaceDelegation(value) =>
        NamespaceDelegation.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.DecentralizedNamespaceDefinition(value) =>
        DecentralizedNamespaceDefinition.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.OwnerToKeyMapping(value) =>
        OwnerToKeyMapping.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.PartyToKeyMapping(value) =>
        PartyToKeyMapping.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.SynchronizerTrustCertificate(value) =>
        SynchronizerTrustCertificate.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.PartyHostingLimits(value) =>
        PartyHostingLimits.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.ParticipantPermission(value) =>
        ParticipantSynchronizerPermission.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.VettedPackages(value) =>
        VettedPackages.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.PartyToParticipant(value) =>
        PartyToParticipant.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.SynchronizerParametersState(value) =>
        SynchronizerParametersState.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.SequencingDynamicParametersState(value) =>
        SequencingParametersState.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.MediatorSynchronizerState(value) =>
        MediatorSynchronizerState.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.SequencerSynchronizerState(value) =>
        SequencerSynchronizerState.fromProtoV30(pvv, topologyLimits, value)
      case v30.TopologyMapping.Mapping.SynchronizerUpgradeAnnouncement(value) =>
        LsuAnnouncement.fromProtoV30(pvv, value)
      case v30.TopologyMapping.Mapping.SequencerConnectionSuccessor(value) =>
        LsuSequencerConnectionSuccessor.fromProtoV30(pvv, topologyLimits, value)
    }

  @nowarn("cat=deprecation")
  def fromProtoV31(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      proto: v31.TopologyMapping,
  ): ParsingResult[TopologyMapping] =
    proto.mapping match {
      case v31.TopologyMapping.Mapping.Empty =>
        FieldNotSet("mapping").asLeft
      case v31.TopologyMapping.Mapping.NamespaceDelegation(value) =>
        NamespaceDelegation.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.DecentralizedNamespaceDefinition(value) =>
        DecentralizedNamespaceDefinition.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.OwnerToKeyMapping(value) =>
        OwnerToKeyMapping.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.PartyToKeyMapping(value) =>
        PartyToKeyMapping.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.SynchronizerTrustCertificate(value) =>
        SynchronizerTrustCertificate.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.PartyHostingLimits(value) =>
        PartyHostingLimits.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.ParticipantPermission(value) =>
        ParticipantSynchronizerPermission.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.VettedPackages(value) =>
        VettedPackages.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.PartyToParticipant(value) =>
        PartyToParticipant.fromProtoV31(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.SynchronizerParametersState(value) =>
        SynchronizerParametersState.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.SequencingDynamicParametersState(value) =>
        SequencingParametersState.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.MediatorSynchronizerState(value) =>
        MediatorSynchronizerState.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.SequencerSynchronizerState(value) =>
        SequencerSynchronizerState.fromProtoV30(pvv, topologyLimits, value)
      case v31.TopologyMapping.Mapping.SynchronizerUpgradeAnnouncement(value) =>
        LsuAnnouncement.fromProtoV30(pvv, value)
      case v31.TopologyMapping.Mapping.SequencerConnectionSuccessor(value) =>
        LsuSequencerConnectionSuccessor.fromProtoV30(pvv, topologyLimits, value)
    }

  /** Determines the appropriate level for the given topology mappings.
    */
  def resolveLogLevel(default: Level, code: Code): Level = {
    @inline def maxLevel(a: Level, b: Level): Level = if (a.toInt > b.toInt) a else b

    code match {
      // Promote level for LSU-related activity to at least INFO.
      case Code.LsuAnnouncement | Code.LsuSequencerConnectionSuccessor =>
        maxLevel(default, Level.INFO)
      case _ => default
    }
  }

  def loggerDebug(code: Code)(msg: => String)(implicit lc: ErrorLoggingContext): Unit =
    LoggerUtil.logAtLevel(resolveLogLevel(Level.DEBUG, code), msg)
}

/** Trait for all companion objects of topology mappings. This allows for a nicer console UX,
  * because users can just refer to, for example, OwnerToKeyMapping instead of
  * TopologyMapping.Code.OwnerToKeyMapping or OwnerToKeyMapping.code.
  */
sealed trait TopologyMappingCompanion extends Serializable {
  def code: Code

  require(Code.all.contains(code), s"The code for $this is not listed in TopologyMapping.Code.all")
}

/** Represents a restriction of namespace to specific mapping types.
  */
sealed trait DelegationRestriction extends Product with Serializable {
  def canSign(mappingToSign: Code): Boolean
  def toProtoV30: v30.NamespaceDelegation.Restriction
}
object DelegationRestriction {

  /** The largest number of mappings a [[CanSignSpecificMappings]] restriction can list. Related to
    * the known codes in `Code.all`, with a generous margin for codes added later.
    */
  val MaxMappings: PositiveInt = PositiveInt.tryCreate(50)

  /** If no mapping restrictions are specified, returns None. */
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      restriction: v30.NamespaceDelegation.Restriction,
  ): ParsingResult[Option[DelegationRestriction]] =
    restriction match {
      case v30.NamespaceDelegation.Restriction.Empty => ParsingResult.pure(None)
      case v30.NamespaceDelegation.Restriction
            .CanSignAllMappings(v30.NamespaceDelegation.CanSignAllMappings()) =>
        ParsingResult.pure(Some(CanSignAllMappings))
      case v30.NamespaceDelegation.Restriction.CanSignAllButNamespaceDelegations(
            v30.NamespaceDelegation.CanSignAllButNamespaceDelegations()
          ) =>
        ParsingResult.pure(Some(CanSignAllButNamespaceDelegations))
      case v30.NamespaceDelegation.Restriction.CanSignSpecificMapings(
            v30.NamespaceDelegation.CanSignSpecificMappings(mappings)
          ) =>
        ProtoValidation
          .validateLength(
            mappings,
            "mappings",
            pvv,
            ValidationParam(ProtocolVersion.v37 -> MaxMappings),
          )
          .flatMap(ProtoConverter.parseRequiredNonEmpty(Code.fromProtoV30, "mappings", _))
          .map(restrictions => Some(CanSignSpecificMappings(restrictions.toSet)))
    }

  /** Indicates that there are no mapping restrictions and is represented by no restrictions being
    * specified in the proto message. The target key of the delegation will also be permitted to
    * sign topology mappings that are added in future releases.
    */
  case object CanSignAllMappings extends DelegationRestriction {
    override def canSign(mappingToSign: Code) = true

    override def toProtoV30: v30.NamespaceDelegation.Restriction =
      v30.NamespaceDelegation.Restriction.CanSignAllMappings(
        v30.NamespaceDelegation.CanSignAllMappings()
      )
  }

  /** Indicates that the key can be used to sign all mappings except for namespace delegations. The
    * target key of the delegation will also be permitted to sign topology mappings that are added
    * in future releases.
    */
  case object CanSignAllButNamespaceDelegations extends DelegationRestriction {
    override def canSign(mappingToSign: Code): Boolean = mappingToSign =!= Code.NamespaceDelegation

    override def toProtoV30: v30.NamespaceDelegation.Restriction =
      v30.NamespaceDelegation.Restriction.CanSignAllButNamespaceDelegations(
        v30.NamespaceDelegation.CanSignAllButNamespaceDelegations()
      )
  }

  /** Indicates that the target key of the delegation can only be used to sign specific mappings.
    * The delegation will have to be updated in case the target key of the delegation should be
    * allowed to sign topology mappings that are added in future releases.
    * @param mappings
    *   the mappings the delegation is restricted to.
    */
  final case class CanSignSpecificMappings(mappings: NonEmpty[Set[Code]])
      extends DelegationRestriction {
    override def canSign(mappingToSign: Code): Boolean = mappings.contains(mappingToSign)

    override def toProtoV30: v30.NamespaceDelegation.Restriction =
      v30.NamespaceDelegation.Restriction.CanSignSpecificMapings(
        v30.NamespaceDelegation.CanSignSpecificMappings(
          mappings.map(_.toProtoV30).toSeq.sortBy(_.value)
        )
      )
  }

  object CanSignSpecificMappings {
    def apply(code: Code, codes: Code*): CanSignSpecificMappings = CanSignSpecificMappings(
      NonEmpty(Set, code, codes*)
    )

    def apply(
        code: TopologyMappingCompanion,
        codes: TopologyMappingCompanion*
    ): CanSignSpecificMappings = CanSignSpecificMappings(
      NonEmpty(Set, code, codes*).map(_.code)
    )
  }
}

/** A namespace delegation transaction (intermediate CA)
  *
  * Entrusts a public-key to perform changes on the namespace {(*,I) => p_k}
  *
  * The key can be restricted to only sign specific mapping types.
  */
final case class NamespaceDelegation private (
    namespace: Namespace,
    target: SigningPublicKey,
    restriction: DelegationRestriction,
) extends TopologyMapping {

  override def companion: NamespaceDelegation.type = NamespaceDelegation

  override def prettyCompanion: PrettyPrintingCompanion[NamespaceDelegation] = NamespaceDelegation

  def toProtoNamespaceDelegationV30: Either[String, v30.NamespaceDelegation] =
    target.toProtoV30.map { targetP =>
      v30.NamespaceDelegation(
        namespace = namespace.fingerprint.unwrap,
        targetKey = Some(targetP),
        // never set the isRootDelegation flag to true
        isRootDelegation = false,
        restriction = restriction.toProtoV30,
      )
    }

  override def referencedUids: Set[UniqueIdentifier] = Set.empty

  def canSign(mappingCodeToSign: Code): Boolean =
    restriction.canSign(mappingCodeToSign)

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    toProtoNamespaceDelegationV30.map(mappingP =>
      v30.TopologyMapping(
        v30.TopologyMapping.Mapping.NamespaceDelegation(mappingP)
      )
    )

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    toProtoNamespaceDelegationV30.map(mappingP =>
      v31.TopologyMapping(
        v31.TopologyMapping.Mapping.NamespaceDelegation(mappingP)
      )
    )

  override def maybeUid: Option[UniqueIdentifier] = None

  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(Set(namespace))

  override lazy val uniqueKey: MappingHash =
    NamespaceDelegation.uniqueKey(namespace, target.fingerprint)

  @VisibleForTesting
  private[transaction] def copy(
      namespace: Namespace = namespace,
      target: SigningPublicKey = target,
      restriction: DelegationRestriction = restriction,
  ) = new NamespaceDelegation(namespace, target, restriction)
}

object NamespaceDelegation
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[NamespaceDelegation] {

  override protected val pretty: Pretty[NamespaceDelegation] = prettyOfClass(
    param("namespace", _.namespace),
    param("target", _.target),
    param(
      "restriction",
      x =>
        (x.restriction match {
          case DelegationRestriction.CanSignAllMappings => "none"
          case DelegationRestriction.CanSignAllButNamespaceDelegations => "not-nsd"
          case DelegationRestriction.CanSignSpecificMappings(mappings) => mappings.mkString(",")
        }).unquoted,
    ),
  )

  def uniqueKey(namespace: Namespace, target: Fingerprint): MappingHash =
    TopologyMapping.buildUniqueKey(code)(
      _.addString(namespace.fingerprint.unwrap).addString(target.unwrap)
    )

  /** The largest number of active namespace delegations a namespace can have, the root certificate
    * included.
    */
  val MaxDelegationsPerNamespace: PositiveInt = PositiveInt.tryCreate(1000)

  val maxDelegationsPerNamespace: ValidationParam[PositiveInt] =
    ValidationParam(ProtocolVersion.namespaceDelegationLimit -> MaxDelegationsPerNamespace)

  /** Creates a namespace delegation for the given namespace to the given target key with possible
    * restrictions on the topology mappings the target key can authorize.
    *
    * @param namespace
    *   the namespace for which the target key may sign topology transaction
    * @param target
    *   the key must have `Namespace` listed as a usage to be eligible as the target of a namespace
    *   delegation.
    * @param restrictedToMappings
    *   mappings that the target key of this delegation is allowed to sign
    */
  def create(
      namespace: Namespace,
      target: SigningPublicKey,
      restriction: DelegationRestriction,
  ): Either[String, NamespaceDelegation] =
    for {
      _ <- Either.cond(
        SigningKeyUsage.matchesRelevantUsages(target.usage, SigningKeyUsage.NamespaceOnly),
        (),
        s"The key ${target.id} must include a ${SigningKeyUsage.Namespace} usage.",
      )
      namespaceDelegation <- Either.cond(
        restriction.canSign(Code.NamespaceDelegation) ||
          namespace.fingerprint =!= target.fingerprint,
        NamespaceDelegation(namespace, target, restriction),
        s"Root certificate for $namespace needs to be be able to sign other NamespaceDelegations",
      )

    } yield namespaceDelegation

  @VisibleForTesting
  private[canton] def tryCreate(
      namespace: Namespace,
      target: SigningPublicKey,
      restriction: DelegationRestriction,
  ): NamespaceDelegation =
    create(namespace, target, restriction).valueOr(err => throw new IllegalArgumentException((err)))

  override def code: TopologyMapping.Code = Code.NamespaceDelegation

  /** Returns true if the given transaction is a self-signed root certificate */
  def isRootCertificate(sit: GenericSignedTopologyTransaction): Boolean =
    sit.mapping
      .select[transaction.NamespaceDelegation]
      .exists(ns =>
        // a root certificate must only be signed by the namespace key, but we accept multiple signatures from that key
        sit.signatures.forall(_.authorizingLongTermKey === ns.namespace.fingerprint) &&
          // explicitly checking for nonEmpty to guard against refactorings away from NonEmpty[Set[...]].
          sit.signatures.nonEmpty &&
          ns.canSign(Code.NamespaceDelegation) &&
          ns.target.fingerprint === ns.namespace.fingerprint // root check
      )

  @nowarn("cat=deprecation")
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.NamespaceDelegation,
  ): ParsingResult[NamespaceDelegation] =
    for {
      namespace <- ProtoValidation
        .validateThen(value.namespace, "namespace", pvv)(Fingerprint.fromProtoPrimitive)
        .map(Namespace(_))
      target <- ProtoConverter.parseRequired(
        SigningPublicKey.fromProtoV30(pvv, _),
        "target_key",
        value.targetKey,
      )
      explicitRestriction <- DelegationRestriction.fromProtoV30(pvv, value.restriction)
      finalRestriction <- explicitRestriction match {
        case None =>
          // this branch is for maintaining backwards compatibility
          ParsingResult.pure[DelegationRestriction](
            if (value.isRootDelegation) CanSignAllMappings
            else CanSignAllButNamespaceDelegations
          )
        case Some(restriction) =>
          Either.cond(
            !value.isRootDelegation,
            restriction,
            // if a restriction was set, then is_root_delegation must not be set to true
            ProtoDeserializationError.InvariantViolation(
              "is_root_delegation",
              "is_root_delegation was set to true, but the list of mapping restrictions did not contain NamespaceDelegation",
            ),
          )
      }
      namespaceDelegation <- NamespaceDelegation
        .create(namespace, target, finalRestriction)
        .leftMap(err => ProtoDeserializationError.InvariantViolation(None, err))

    } yield namespaceDelegation

  @VisibleForTesting
  val restrictionUnsafe: Lens[NamespaceDelegation, DelegationRestriction] =
    GenLens[NamespaceDelegation](_.restriction)

}

/** Defines a decentralized namespace
  *
  * authorization: whoever controls the synchronizer and all the owners of the active or observing
  * sequencers that were not already present in the tx with serial = n - 1 exception: a sequencer
  * can leave the consortium unilaterally as long as there are enough members to reach the threshold
  */
final case class DecentralizedNamespaceDefinition private (
    override val namespace: Namespace,
    threshold: PositiveInt,
    owners: NonEmpty[Set[Namespace]],
) extends TopologyMapping {

  override def companion: DecentralizedNamespaceDefinition.type = DecentralizedNamespaceDefinition

  override def prettyCompanion: PrettyPrintingCompanion[DecentralizedNamespaceDefinition] =
    DecentralizedNamespaceDefinition

  def toProto: v30.DecentralizedNamespaceDefinition =
    v30.DecentralizedNamespaceDefinition(
      decentralizedNamespace = namespace.fingerprint.unwrap,
      threshold = threshold.unwrap,
      // Sorted, so that the serialization of a definition does not depend on the set's order
      owners = owners.toSeq
        .sorted(Namespace.namespaceOrder.toOrdering)
        .map(_.toProtoPrimitive.toProtoUnvalidated),
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.DecentralizedNamespaceDefinition(toProto)
      )
      .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.DecentralizedNamespaceDefinition(toProto)
      )
      .asRight

  override def maybeUid: Option[UniqueIdentifier] = None
  override def referencedUids: Set[UniqueIdentifier] = Set.empty

  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    previous
      .collect {
        case TopologyTransaction(
              _op,
              _serial,
              DecentralizedNamespaceDefinition(`namespace`, _previousThreshold, previousOwners),
            ) =>
          val added = owners.diff(previousOwners)
          // all added owners and the quorum of existing owners MUST sign
          RequiredNamespaces(added + namespace)
      }
      .getOrElse(RequiredNamespaces(owners.forgetNE))

  override def uniqueKey: MappingHash = DecentralizedNamespaceDefinition.uniqueKey(namespace)
}

object DecentralizedNamespaceDefinition
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[DecentralizedNamespaceDefinition] {

  override protected val pretty: Pretty[DecentralizedNamespaceDefinition] = prettyOfClass(
    param("namespace", _.namespace),
    param("threshold", _.threshold),
    param("owners", _.owners.toSeq.sorted(Namespace.namespaceOrder.toOrdering)),
  )

  def uniqueKey(namespace: Namespace): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(namespace.fingerprint.unwrap))

  override def code: TopologyMapping.Code = Code.DecentralizedNamespaceDefinition

  def tryCreate(
      decentralizedNamespace: Namespace,
      threshold: PositiveInt,
      owners: NonEmpty[Set[Namespace]],
  ): DecentralizedNamespaceDefinition =
    create(decentralizedNamespace, threshold, owners).valueOr(err =>
      throw new IllegalArgumentException((err))
    )

  def create(
      decentralizedNamespace: Namespace,
      threshold: PositiveInt,
      owners: NonEmpty[Set[Namespace]],
  ): Either[String, DecentralizedNamespaceDefinition] =
    for {
      _ <- Either.cond(
        owners.sizeIs >= threshold.value,
        (),
        s"Invalid threshold ($threshold) for $decentralizedNamespace with ${owners.size} owners",
      )
    } yield DecentralizedNamespaceDefinition(decentralizedNamespace, threshold, owners)

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.DecentralizedNamespaceDefinition,
  ): ParsingResult[DecentralizedNamespaceDefinition] = {
    val v30.DecentralizedNamespaceDefinition(decentralizedNamespaceP, thresholdP, ownersP) = value
    for {
      decentralizedNamespace <- ProtoValidation
        .validateThen(decentralizedNamespaceP, "decentralized_namespace", pvv)(
          Fingerprint.fromProtoPrimitive
        )
        .map(Namespace(_))
      threshold <- ProtoConverter.parsePositiveInt("threshold", thresholdP)
      owners <- ProtoValidation.validateThen(
        ownersP,
        "owners",
        pvv,
        ValidationParam(
          ProtocolVersion.v37 -> topologyLimits.maxOwnersPerDecentralizedNamespace
        ),
      )(
        Fingerprint.fromProtoPrimitive
      )
      ownersNE <- NonEmpty
        .from(owners.toSet)
        .toRight(
          ProtoDeserializationError.InvariantViolation(
            field = "owners",
            error = "cannot be empty",
          )
        )
      item <- create(decentralizedNamespace, threshold, ownersNE.map(Namespace(_)))
        .leftMap(ProtoDeserializationError.OtherError.apply)
    } yield item
  }

  def computeNamespace(
      owners: Set[Namespace]
  ): Namespace = {
    val builder = Hash.build(HashPurpose.DecentralizedNamespaceNamespace, HashAlgorithm.Sha256)
    owners.toSeq
      .sorted(Namespace.namespaceOrder.toOrdering)
      .foreach(ns => builder.addString(ns.fingerprint.unwrap))
    Namespace(Fingerprint.tryFromString(builder.finish().toLengthLimitedHexString))
  }
}

/** A topology mapping that maps to a set of public keys for which ownership has to be proven. A
  * KeyMapping can also specify a SigningPublicKey that can be used for authorizing the mappings
  * namespace.
  */
sealed trait KeyMapping extends TopologyMapping with Product with Serializable {
  def mappedKeys: Set[PublicKey]
  final def mappedSigningKeys: Set[SigningPublicKey] = mappedKeys.collect {
    case k: SigningPublicKey => k
  }

  def namespaceKeyForSelfAuthorization: Option[SigningPublicKey] = None

  def isSelfSigned = namespaceKeyForSelfAuthorization.nonEmpty

  require(namespaceKeyForSelfAuthorization.forall(_.fingerprint === namespace.fingerprint))
}

object KeyMapping {
  val MaxKeys: PositiveInt = PositiveInt.tryCreate(20)

  /** The bound on the keys of a key mapping, shared by its deserialization and the topology checks.
    *
    * @param maxSigningKeysPerEntity
    *   the synchronizer's `topologyLimits.maxSigningKeysPerEntity`
    */
  def maxKeys(maxSigningKeysPerEntity: PositiveInt): ValidationParam[PositiveInt] =
    ValidationParam(
      ProtocolVersion.v35 -> MaxKeys,
      ProtocolVersion.v37 -> maxSigningKeysPerEntity,
    )
}

/** A key owner (participant, mediator, sequencer) to key mapping
  *
  * In Canton, we need to know keys for all participating entities. The entities are all the
  * protocol members (participant, mediator) plus the sequencer (which provides the communication
  * infrastructure for the protocol members).
  */
final case class OwnerToKeyMapping private (
    member: Member,
    keys: NonEmpty[Seq[PublicKey]],
) extends TopologyMapping
    with KeyMapping {

  override def companion: OwnerToKeyMapping.type = OwnerToKeyMapping

  override def prettyCompanion: PrettyPrintingCompanion[OwnerToKeyMapping] = OwnerToKeyMapping

  def toProtoOwnerToKeyMappingV30: Either[String, v30.OwnerToKeyMapping] =
    keys.forgetNE.traverse(_.toProtoPublicKeyV30).map { keysP =>
      v30.OwnerToKeyMapping(
        member = member.toProtoPrimitive,
        publicKeys = keysP,
      )
    }

  def toProtoV30: Either[String, v30.TopologyMapping] =
    toProtoOwnerToKeyMappingV30.map(mappingP =>
      v30.TopologyMapping(
        v30.TopologyMapping.Mapping.OwnerToKeyMapping(
          mappingP
        )
      )
    )

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    toProtoOwnerToKeyMappingV30.map(mappingP =>
      v31.TopologyMapping(
        v31.TopologyMapping.Mapping.OwnerToKeyMapping(
          mappingP
        )
      )
    )

  override def namespace: Namespace = member.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(member.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(member.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = {
    val newKeys =
      newSigningKeys(this, previous.flatMap(_.select[TopologyChangeOp.Replace, OwnerToKeyMapping]))
        .map(_.fingerprint)
    RequiredNamespaces(Set(member.namespace), extraKeys = newKeys)
  }

  override def uniqueKey: MappingHash = OwnerToKeyMapping.uniqueKey(member)

  override def mappedKeys: Set[PublicKey] = keys.forgetNE.toSet[PublicKey]

  @VisibleForTesting
  private[transaction] def copy(
      member: Member = member,
      keys: NonEmpty[Seq[PublicKey]] = keys,
  ) =
    new OwnerToKeyMapping(member, keys)
}

object OwnerToKeyMapping
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[OwnerToKeyMapping] {

  override protected val pretty: Pretty[OwnerToKeyMapping] = prettyOfClass(
    param("member", _.member),
    param("signingKeys", _.keys.filter(_.isSigning).map(_.fingerprint).sortBy(_.toProtoPrimitive)),
    paramIfNonEmpty(
      "encryptionKeys",
      _.keys.filterNot(_.isSigning).map(_.fingerprint).sortBy(_.toProtoPrimitive),
    ),
  )

  val MaxKeys: PositiveInt = KeyMapping.MaxKeys

  @VisibleForTesting
  val keysUnsafe: Lens[OwnerToKeyMapping, NonEmpty[Seq[PublicKey]]] =
    GenLens[OwnerToKeyMapping](_.keys)

  def uniqueKey(member: Member): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(member.uid.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.OwnerToKeyMapping

  def create(member: Member, keys: NonEmpty[Seq[PublicKey]]): Either[String, OwnerToKeyMapping] = {
    val duplicateKeys = keys.groupBy(_.fingerprint).values.filter(_.sizeIs > 1).toList
    for {
      _ <- Either.cond(
        duplicateKeys.isEmpty,
        (),
        s"All keys must be unique. Duplicate keys: $duplicateKeys",
      )
    } yield OwnerToKeyMapping(member, keys)
  }

  @VisibleForTesting
  def tryCreate(member: Member, keys: NonEmpty[Seq[PublicKey]]): OwnerToKeyMapping =
    create(member, keys).valueOr(err => throw new IllegalArgumentException(err))

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.OwnerToKeyMapping,
  ): ParsingResult[OwnerToKeyMapping] = {
    val v30.OwnerToKeyMapping(memberP, keysP) = value
    for {
      member <- ProtoValidation.validateThen(memberP, "member", pvv)(
        Member.fromProtoPrimitive
      )
      keysSeqP <- ProtoValidation
        .validateLength(
          keysP,
          "public_keys",
          pvv,
          KeyMapping.maxKeys(topologyLimits.maxSigningKeysPerEntity),
        )
      keys <- ProtoConverter
        .parseRequiredNonEmpty(PublicKey.fromProtoPublicKeyV30(pvv, _), "public_keys", keysSeqP)
      otk <- create(member, keys).leftMap(ProtoDeserializationError.InvariantViolation(None, _))
    } yield otk
  }
}

/** A party to key mapping
  *
  * In Canton, we can delegate the submission authorisation to a participant node, or we can sign
  * the transaction outside of the node with a party key. This mapping is used to map the party to a
  * set of public keys authorized to sign submissions.
  */
@nowarn("cat=deprecation")
final case class PartyToKeyMapping private (
    party: PartyId,
    signingKeysWithThreshold: SigningKeysWithThreshold,
) extends TopologyMapping
    with KeyMapping {

  override def prettyCompanion: PrettyPrintingCompanion[PartyToKeyMapping] = PartyToKeyMapping
  override def companion: PartyToKeyMapping.type = PartyToKeyMapping

  def toProtoPartyToKeyMappingV30: Either[String, v30.PartyToKeyMapping] =
    signingKeysWithThreshold.keys.toSeq.sortBy(_.fingerprint).forgetNE.traverse(_.toProtoV30).map {
      signingKeysP =>
        v30.PartyToKeyMapping(
          party = party.toProtoPrimitive,
          threshold = signingKeysWithThreshold.threshold.unwrap,
          signingKeys = signingKeysP,
        )
    }

  def toProtoV30: Either[String, v30.TopologyMapping] =
    toProtoPartyToKeyMappingV30.map(mappingP =>
      v30.TopologyMapping(
        v30.TopologyMapping.Mapping.PartyToKeyMapping(
          mappingP
        )
      )
    )

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    toProtoPartyToKeyMappingV30.map(mappingP =>
      v31.TopologyMapping(
        v31.TopologyMapping.Mapping.PartyToKeyMapping(
          mappingP
        )
      )
    )

  @VisibleForTesting
  def tryCopy(
      party: PartyId = party,
      threshold: PositiveInt = signingKeysWithThreshold.threshold,
      signingKeys: NonEmpty[Set[SigningPublicKey]] = signingKeysWithThreshold.keys,
  ): PartyToKeyMapping =
    PartyToKeyMapping.tryCreate(
      party,
      threshold,
      signingKeys.toSeq,
    )

  def signingKeys: NonEmpty[Set[SigningPublicKey]] = signingKeysWithThreshold.keys

  def threshold: PositiveInt = signingKeysWithThreshold.threshold

  override def namespace: Namespace = party.namespace

  override def maybeUid: Option[UniqueIdentifier] = Some(party.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(party.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = {
    val newKeys = TopologyMapping.newSigningKeys(
      this,
      previous.flatMap(_.select[TopologyChangeOp.Replace, PartyToKeyMapping]),
    )

    RequiredNamespaces(Set(party.namespace), newKeys.map(_.fingerprint))
  }

  override def uniqueKey: MappingHash = PartyToKeyMapping.uniqueKey(party)

  override def mappedKeys: Set[PublicKey] = signingKeysWithThreshold.keys.forgetNE.toSet[PublicKey]

  @VisibleForTesting
  private[transaction] def copy(
      party: PartyId = party,
      signingKeysWithThreshold: SigningKeysWithThreshold = signingKeysWithThreshold,
  ) =
    new PartyToKeyMapping(party, signingKeysWithThreshold)

  @VisibleForTesting
  def copySigningKeysUnsafe(signingKeysWithThreshold: SigningKeysWithThreshold): PartyToKeyMapping =
    PartyToKeyMapping(
      party = party,
      signingKeysWithThreshold = signingKeysWithThreshold,
    )
}

@nowarn("cat=deprecation")
object PartyToKeyMapping
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[PartyToKeyMapping] {

  override protected val pretty: Pretty[PartyToKeyMapping] = prettyOfClass(
    param("party", _.party),
    param(
      "signingKeys",
      _.signingKeysWithThreshold.keys.forgetNE.map(_.fingerprint).toSeq.sortBy(_.toProtoPrimitive),
    ),
    paramIfDefined("threshold", x => Option.when(x.threshold > PositiveInt.one)(x.threshold)),
  )

  val MaxKeys: PositiveInt = KeyMapping.MaxKeys

  def create(
      partyId: PartyId,
      threshold: PositiveInt,
      signingKeys: NonEmpty[Seq[SigningPublicKey]],
  ): Either[String, PartyToKeyMapping] =
    // The toSet removes duplicate signing keys before creating the SigningKeysWithThreshold
    // This is on purpose here because legacy existing P2Ks may have duplicate keys and we must be able to deserialize them
    Right(PartyToKeyMapping(partyId, SigningKeysWithThreshold(signingKeys.toSet, threshold)))

  def tryCreate(
      partyId: PartyId,
      threshold: PositiveInt,
      signingKeys: NonEmpty[Seq[SigningPublicKey]],
  ): PartyToKeyMapping =
    create(partyId, threshold, signingKeys).valueOr(err => throw new IllegalArgumentException(err))

  def uniqueKey(party: PartyId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(b => b.addString(party.uid.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.PartyToKeyMapping

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.PartyToKeyMapping,
  ): ParsingResult[PartyToKeyMapping] = {
    val v30.PartyToKeyMapping(partyP, thresholdP, signingKeysP) = value
    for {
      party <- ProtoValidation.validateThen(partyP, "party", pvv)(
        PartyId.fromProtoPrimitive
      )
      signingKeysSeqP <- ProtoValidation
        .validateLength(
          signingKeysP,
          "signing_keys",
          pvv,
          KeyMapping.maxKeys(topologyLimits.maxSigningKeysPerEntity),
        )
      signingKeysNE <-
        ProtoConverter.parseRequiredNonEmpty(
          SigningPublicKey.fromProtoV30(pvv, _),
          "signing_keys",
          signingKeysSeqP,
        )
      threshold <- PositiveInt
        .create(thresholdP)
        .leftMap(InvariantViolation.toProtoDeserializationError("threshold", _))
      ptk <- PartyToKeyMapping
        .create(party, threshold, signingKeysNE)
        .leftMap(ProtoDeserializationError.InvariantViolation(None, _))
    } yield ptk
  }

}

/** Participant synchronizer trust certificate
  * @param featureFlags
  *   Protocol features supported by [[participantId]] on [[synchronizerId]]. Feature flags are used
  *   to add targeted support for a protocol feature or bugfix without requiring a new protocol
  *   version. Care must be taken to not create ledger forks when using such flags.
  */
final case class SynchronizerTrustCertificate(
    participantId: ParticipantId,
    synchronizerId: SynchronizerId,
    featureFlags: Set[ParticipantTopologyFeatureFlag] = Set.empty,
) extends TopologyMapping {

  override def companion: SynchronizerTrustCertificate.type = SynchronizerTrustCertificate

  override def prettyCompanion: PrettyPrintingCompanion[SynchronizerTrustCertificate] =
    SynchronizerTrustCertificate

  def toProto: v30.SynchronizerTrustCertificate =
    v30.SynchronizerTrustCertificate(
      participantUid = participantId.uid.toProtoPrimitive,
      synchronizerId = synchronizerId.toProtoPrimitive,
      // Sorted, so that the serialization of a certificate does not depend on the set's order
      featureFlags = featureFlags.toSeq.sortBy(_.value).map(_.toProtoV30),
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.SynchronizerTrustCertificate(
          toProto
        )
      )
      .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.SynchronizerTrustCertificate(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = participantId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(participantId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(participantId.uid, synchronizerId.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    RequiredNamespaces(participantId)

  override def uniqueKey: MappingHash =
    SynchronizerTrustCertificate.uniqueKey(participantId, synchronizerId)
}

object SynchronizerTrustCertificate
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[SynchronizerTrustCertificate] {

  override protected val pretty: Pretty[SynchronizerTrustCertificate] = prettyOfClass(
    param("participantId", _.participantId),
    param("synchronizerId", _.synchronizerId),
    paramIfNonEmpty(
      "featureFlags",
      _.featureFlags.toSeq.sortBy(_.value).map(_.toString.unquoted),
    ),
  )
  final case class ParticipantTopologyFeatureFlag private (value: Int)(
      name: Option[String] = None
  ) {
    def toProtoV30: v30.Enums.ParticipantFeatureFlag =
      v30.Enums.ParticipantFeatureFlag.fromValue(value)
    override def toString: String = name.getOrElse(s"UnrecognizedFeatureFlag($value)")
  }

  object ParticipantTopologyFeatureFlag {

    /** Feature flag enabled when the participant supports the fix for a bug that incorrectly
      * rejects externally signed transactions with a locally created contract used in a subview.
      * See https://github.com/DACH-NY/canton/issues/27883 Used only in PV33.
      */
    val ExternalSigningLocalContractsInSubview: ParticipantTopologyFeatureFlag =
      ParticipantTopologyFeatureFlag(
        v30.Enums.ParticipantFeatureFlag.PARTICIPANT_FEATURE_FLAG_PV33_EXTERNAL_SIGNING_LOCAL_CONTRACT_IN_SUBVIEW.value
      )(Some("ExternalSigningLocalContractsInSubview"))

    // TODO(#37616): Remove when removing support for PV=36
    /** When this feature flag is enabled, the participant will allow to reassign contracts between
      * synchronizers. This feature is in alpha and should not be used in production. Used only in
      * PV < 37.
      */
    val EnableMultiSynchronizer: ParticipantTopologyFeatureFlag =
      ParticipantTopologyFeatureFlag(
        v30.Enums.ParticipantFeatureFlag.PARTICIPANT_FEATURE_FLAG_ENABLE_MULTI_SYNCHRONIZER.value
      )(Some("EnableMultiSynchronizer"))

    val all: Seq[ParticipantTopologyFeatureFlag] = Seq(
      ExternalSigningLocalContractsInSubview,
      EnableMultiSynchronizer,
    )

    def fromProtoV30(
        valueP: v30.Enums.ParticipantFeatureFlag
    ): Option[ParticipantTopologyFeatureFlag] =
      all
        .find(_.value === valueP.value)
        .orElse(
          Option
            .when(!valueP.isParticipantFeatureFlagUnspecified)(
              ParticipantTopologyFeatureFlag(valueP.value)()
            )
        )
  }

  /** The largest number of feature flags a certificate can carry, unknown flags included. Related
    * to the known flags in `ParticipantTopologyFeatureFlag.all`, with a generous margin for flags
    * added later.
    */
  val MaxFeatureFlags: PositiveInt = PositiveInt.tryCreate(50)

  def uniqueKey(participantId: ParticipantId, synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(
      _.addString(participantId.toProtoPrimitive).addString(synchronizerId.toProtoPrimitive)
    )

  override def code: Code = Code.SynchronizerTrustCertificate

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      valueP: v30.SynchronizerTrustCertificate,
  ): ParsingResult[SynchronizerTrustCertificate] =
    for {
      participantId <- ProtoValidation.validateThen(
        valueP.participantUid,
        "participant_uid",
        pvv,
      )(TopologyMapping.participantIdFromProtoPrimitive)
      synchronizerId <- ProtoValidation.validateThen(
        valueP.synchronizerId,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      featureFlagsP <- ProtoValidation
        .validateLength(
          valueP.featureFlags,
          "feature_flags",
          pvv,
          ValidationParam(ProtocolVersion.v37 -> MaxFeatureFlags),
        )
      featureFlags = featureFlagsP.flatMap(ParticipantTopologyFeatureFlag.fromProtoV30).toSet
    } yield SynchronizerTrustCertificate(
      participantId,
      synchronizerId,
      featureFlags,
    )
}

/** Permissions of a participant, i.e., things a participant can do on behalf of a party
  *
  * Permissions are hierarchical. A participant who can submit can confirm. A participant who can
  * confirm can observe.
  */
sealed trait ParticipantPermission extends Product with Serializable {
  def toProtoV30: v30.Enums.ParticipantPermission

  // Package-private, as Submission or Confirmation permission alone does not mean that a
  // participant confirms for a party. Use instead:
  // - HostingParticipant.canConfirm to judge a participant's entry in a PartyToParticipant mapping
  //   on its own: confirming permission and hosting state Active. For example, when checking a
  //   proposed mapping.
  // - ParticipantAttributes.canConfirm, from a topology snapshot, to know whether a participant
  //   confirms for a party at a given time. The snapshot also applies the participant's
  //   synchronizer-level permission, and leaves out participants that do not host the party, e.g.
  //   all of them while the party is frozen.
  private[transaction] def canConfirm: Boolean
}
object ParticipantPermission {

  implicit val eqParticipantPermission: Eq[ParticipantPermission] = Eq.fromUniversalEquals

  case object Submission extends ParticipantPermission {
    lazy val toProtoV30: v30.Enums.ParticipantPermission =
      v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_SUBMISSION
    private[transaction] def canConfirm: Boolean = true
  }
  case object Confirmation extends ParticipantPermission {
    lazy val toProtoV30: v30.Enums.ParticipantPermission =
      v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_CONFIRMATION
    private[transaction] def canConfirm: Boolean = true
  }
  case object Observation extends ParticipantPermission {
    lazy val toProtoV30: v30.Enums.ParticipantPermission =
      v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_OBSERVATION
    private[transaction] def canConfirm: Boolean = false
  }

  def fromProtoV30(
      value: v30.Enums.ParticipantPermission
  ): ParsingResult[ParticipantPermission] =
    value match {
      case v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_UNSPECIFIED =>
        Left(FieldNotSet(value.name))
      case v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_SUBMISSION =>
        Right(Submission)
      case v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_CONFIRMATION =>
        Right(Confirmation)
      case v30.Enums.ParticipantPermission.PARTICIPANT_PERMISSION_OBSERVATION =>
        Right(Observation)
      case v30.Enums.ParticipantPermission.Unrecognized(x) =>
        Left(UnrecognizedEnum(value.name, x))
    }

  implicit val orderingParticipantPermission: Ordering[ParticipantPermission] = {
    val ParticipantPermissionOrderMap = Seq[ParticipantPermission](
      Observation,
      Confirmation,
      Submission,
    ).zipWithIndex.toMap
    Ordering.by[ParticipantPermission, Int](ParticipantPermissionOrderMap(_))
  }

  def lowerOf(fst: ParticipantPermission, snd: ParticipantPermission): ParticipantPermission =
    fst.min(snd)

  def higherOf(fst: ParticipantPermission, snd: ParticipantPermission): ParticipantPermission =
    fst.max(snd)
}

/** @param confirmationRequestsMaxRate
  *   maximum number of mediator confirmation requests sent per participant per second
  */
final case class ParticipantSynchronizerLimits(
    confirmationRequestsMaxRate: NonNegativeInt
) extends PrettyPrintingFromCompanion {

  override def prettyCompanion: PrettyPrintingCompanion[ParticipantSynchronizerLimits] =
    ParticipantSynchronizerLimits

  def toProto: v30.ParticipantSynchronizerLimits =
    v30.ParticipantSynchronizerLimits(confirmationRequestsMaxRate.unwrap)
}
object ParticipantSynchronizerLimits
    extends PrettyPrintingCompanion[ParticipantSynchronizerLimits] {

  override protected val pretty: Pretty[ParticipantSynchronizerLimits] = prettyOfClass(
    param("confirmation requests max rate", _.confirmationRequestsMaxRate)
  )
  def fromProtoV30(
      value: v30.ParticipantSynchronizerLimits
  ): ParsingResult[ParticipantSynchronizerLimits] =
    for {
      confirmationRequestsMaxRate <- NonNegativeInt
        .create(value.confirmationRequestsMaxRate)
        .leftMap(ProtoDeserializationError.InvariantViolation("confirmation_requests_max_rate", _))
    } yield ParticipantSynchronizerLimits(confirmationRequestsMaxRate)
}
final case class ParticipantSynchronizerPermission(
    synchronizerId: SynchronizerId,
    participantId: ParticipantId,
    permission: ParticipantPermission,
    limits: Option[ParticipantSynchronizerLimits],
    loginAfter: Option[CantonTimestamp],
) extends TopologyMapping {

  override def companion: ParticipantSynchronizerPermission.type = ParticipantSynchronizerPermission
  override def prettyCompanion: PrettyPrintingCompanion[ParticipantSynchronizerPermission] =
    ParticipantSynchronizerPermission

  def toProto: v30.ParticipantSynchronizerPermission =
    v30.ParticipantSynchronizerPermission(
      synchronizerId = synchronizerId.toProtoPrimitive,
      participantUid = participantId.uid.toProtoPrimitive,
      permission = permission.toProtoV30,
      limits = limits.map(_.toProto),
      loginAfter = loginAfter.map(_.toProtoPrimitive),
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.ParticipantPermission(
          toProto
        )
      )
      .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.ParticipantPermission(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = participantId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(participantId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(participantId.uid, synchronizerId.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash =
    ParticipantSynchronizerPermission.uniqueKey(synchronizerId, participantId)

  def setDefaultLimitIfNotSet(
      defaultLimits: ParticipantSynchronizerLimits
  ): ParticipantSynchronizerPermission =
    if (limits.nonEmpty)
      this
    else
      ParticipantSynchronizerPermission(
        synchronizerId,
        participantId,
        permission,
        Some(defaultLimits),
        loginAfter,
      )
}

object ParticipantSynchronizerPermission
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[ParticipantSynchronizerPermission] {

  override protected val pretty: Pretty[ParticipantSynchronizerPermission] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("participantId", _.participantId),
    param("permission", _.permission.toString.unquoted),
    paramIfDefined("limits", _.limits),
    paramIfDefined("loginAfter", _.loginAfter),
  )

  def uniqueKey(synchronizerId: SynchronizerId, participantId: ParticipantId): MappingHash =
    TopologyMapping.buildUniqueKey(
      code
    )(_.addString(synchronizerId.toProtoPrimitive).addString(participantId.toProtoPrimitive))

  override def code: Code = Code.ParticipantSynchronizerPermission

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      valueP: v30.ParticipantSynchronizerPermission,
  ): ParsingResult[ParticipantSynchronizerPermission] =
    for {
      synchronizerId <- ProtoValidation.validateThen(
        valueP.synchronizerId,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      participantId <- ProtoValidation.validateThen(
        valueP.participantUid,
        "participant_uid",
        pvv,
      )(TopologyMapping.participantIdFromProtoPrimitive)
      permission <- ParticipantPermission.fromProtoV30(valueP.permission)
      limits <- valueP.limits.traverse(ParticipantSynchronizerLimits.fromProtoV30)
      loginAfter <- valueP.loginAfter.traverse(CantonTimestamp.fromProtoPrimitive)
    } yield ParticipantSynchronizerPermission(
      synchronizerId,
      participantId,
      permission,
      limits,
      loginAfter,
    )
}

// Party hosting limits
final case class PartyHostingLimits(
    synchronizerId: SynchronizerId,
    partyId: PartyId,
) extends TopologyMapping {

  override def companion: PartyHostingLimits.type = PartyHostingLimits
  override def prettyCompanion: PrettyPrintingCompanion[PartyHostingLimits] = PartyHostingLimits
  def toProto: v30.PartyHostingLimits =
    v30.PartyHostingLimits(
      synchronizerId = synchronizerId.toProtoPrimitive,
      party = partyId.toProtoPrimitive,
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.PartyHostingLimits(
          toProto
        )
      )
      .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.PartyHostingLimits(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = partyId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(partyId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(partyId.uid, synchronizerId.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash = PartyHostingLimits.uniqueKey(synchronizerId, partyId)
}

object PartyHostingLimits
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[PartyHostingLimits] {

  override protected val pretty: Pretty[PartyHostingLimits] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("partyId", _.partyId),
  )

  def uniqueKey(synchronizerId: SynchronizerId, partyId: PartyId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(
      _.addString(synchronizerId.toProtoPrimitive).addString(partyId.toProtoPrimitive)
    )

  override def code: Code = Code.PartyHostingLimits

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      valueP: v30.PartyHostingLimits,
  ): ParsingResult[PartyHostingLimits] =
    for {
      synchronizerId <- ProtoValidation.validateThen(
        valueP.synchronizerId,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      partyId <- ProtoValidation.validateThen(valueP.party, "party", pvv)(
        PartyId.fromProtoPrimitive
      )
    } yield PartyHostingLimits(synchronizerId, partyId)
}

/** Represents a package with an optional validity period. No start or end means that the validity
  * of the package is unbounded. The validity period is expected to be compared to the ledger
  * effective time (LET) of Daml transactions.
  * @param packageId
  *   the hash of the package
  * @param validFromInclusive
  *   optional inclusive start of the validity period in LET
  * @param validUntilExclusive
  *   optional exclusive end of the validity period in LET
  *
  * Note that as validFrom and validUntil are in ledger effective time, the boundaries have
  * different semantics from topology transaction validity boundaries.
  */
final case class VettedPackage(
    packageId: LfPackageId,
    validFromInclusive: Option[CantonTimestamp],
    validUntilExclusive: Option[CantonTimestamp],
) extends PrettyPrintingFromCompanion {

  private def isUnbounded: Boolean = validFromInclusive.isEmpty && validUntilExclusive.isEmpty
  def asUnbounded: VettedPackage = if (isUnbounded) this else VettedPackage(packageId, None, None)

  def validAt(ts: CantonTimestamp): Boolean =
    validFromInclusive.forall(_ <= ts) && validUntilExclusive.forall(_ > ts)

  def toProtoV30: v30.VettedPackages.VettedPackage = v30.VettedPackages.VettedPackage(
    packageId,
    validFromInclusive = validFromInclusive.map(_.toProtoTimestamp),
    validUntilExclusive = validUntilExclusive.map(_.toProtoTimestamp),
  )

  override def prettyCompanion: PrettyPrintingCompanion[VettedPackage] = VettedPackage
}

object VettedPackage extends PrettyPrintingCompanion[VettedPackage] {

  override protected val pretty: Pretty[VettedPackage] = prettyOfClass(
    param("packageId", _.packageId),
    paramIfDefined("validFromInclusive", _.validFromInclusive),
    paramIfDefined("validUntilExclusive", _.validUntilExclusive),
    paramIfTrue("unbounded", vp => vp.validFromInclusive.isEmpty && vp.validUntilExclusive.isEmpty),
  )
  def unbounded(packageIds: Seq[LfPackageId]): Seq[VettedPackage] =
    packageIds.map(VettedPackage(_, None, None))

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.VettedPackages.VettedPackage,
  ): ParsingResult[VettedPackage] = for {
    pkgId <- ProtoValidation.validateThen(value.packageId, "package_id", pvv)(
      ProtoConverter.parsePackageId
    )
    validFromInclusive <- value.validFromInclusive.traverse(
      CantonTimestamp.fromProtoTimestamp(pvv, "valid_from_inclusive", _)
    )
    validUntilExclusive <- value.validUntilExclusive.traverse(
      CantonTimestamp.fromProtoTimestamp(pvv, "valid_until_exclusive", _)
    )
  } yield VettedPackage(pkgId, validFromInclusive, validUntilExclusive)
}

// Package vetting
final case class VettedPackages private (
    participantId: ParticipantId,
    packages: Seq[VettedPackage],
) extends TopologyMapping {

  override def companion: VettedPackages.type = VettedPackages
  override def prettyCompanion: PrettyPrintingCompanion[VettedPackages] = VettedPackages

  def toProto: v30.VettedPackages =
    v30.VettedPackages(
      participantUid = participantId.uid.toProtoPrimitive,
      packageIds = Seq.empty[ProtoUnvalidatedString],
      packages = packages.map(_.toProtoV30),
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.VettedPackages(
          toProto
        )
      )
      .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.VettedPackages(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = participantId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(participantId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(participantId.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    RequiredNamespaces(participantId)

  override def uniqueKey: MappingHash = VettedPackages.uniqueKey(participantId)
}

object VettedPackages
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[VettedPackages] {

  override protected val pretty: Pretty[VettedPackages] = prettyOfClass(
    param("participantId", _.participantId),
    param("packages", _.packages.limit(5).mkShow(",")),
  )

  def uniqueKey(participantId: ParticipantId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(participantId.toProtoPrimitive))

  override def code: Code = Code.VettedPackages

  def create(
      participantId: ParticipantId,
      packages: Seq[VettedPackage],
  ): Either[String, VettedPackages] = {
    val multipleValidityPeriods = packages
      .groupBy(_.packageId)
      .view
      .collect { case (_, pkgs) if pkgs.sizeIs > 1 => pkgs }
      .flatten
      .toList

    val emptyValidity = packages.filter(vp =>
      (vp.validFromInclusive, vp.validUntilExclusive).tupled.exists { case (from, until) =>
        from >= until
      }
    )

    for {
      _ <- Either.cond(
        multipleValidityPeriods.isEmpty,
        (),
        s"a package may only have one validity period: ${multipleValidityPeriods.mkString(", ")}",
      )
      _ <- Either.cond(
        emptyValidity.isEmpty,
        (),
        s"packages with empty validity period: ${emptyValidity.mkString(", ")}",
      )
    } yield {
      VettedPackages(participantId, packages)
    }
  }

  def tryCreate(
      participantId: ParticipantId,
      packages: Seq[VettedPackage],
  ): VettedPackages =
    create(participantId, packages).valueOr(err => throw new IllegalArgumentException(err))

  @nowarn("cat=deprecation")
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.VettedPackages,
  ): ParsingResult[VettedPackages] = {
    val maxPackages = ValidationParam(
      ProtocolVersion.v38 -> topologyLimits.maxVettedPackagesPerParticipant
    )
    for {
      participantId <- ProtoValidation.validateThen(
        value.participantUid,
        "participant_uid",
        pvv,
      )(TopologyMapping.participantIdFromProtoPrimitive)
      packageIdsUnbounded <- ProtoValidation
        .validateThen(value.packageIds, "package_ids", pvv, maxPackages)(
          ProtoConverter.parsePackageId
        )
        .map(VettedPackage.unbounded)
      packages <- ProtoValidation
        .validateLengthThen(
          value.packages,
          "packages",
          pvv,
          maxPackages,
        )((element, _) => VettedPackage.fromProtoV30(pvv, element))

      duplicatePackages = packageIdsUnbounded
        .map(_.packageId)
        .intersect(packages.map(_.packageId))
        .toSet
      _ <- Either.cond(
        duplicatePackages.isEmpty,
        (),
        ProtoDeserializationError.InvariantViolation(
          None,
          s"packages $duplicatePackages are listed in both fields 'package_ids' and 'packages' but may only be set in one.",
        ),
      )
    } yield VettedPackages(participantId, packageIdsUnbounded ++ packages)
  }
}

// Party to participant mappings
final case class HostingParticipant(
    participantId: ParticipantId,
    permission: ParticipantPermission,
    state: HostingState,
) {

  /** Whether the entry is Onboarding. Up to 3.6, this was a flag and `!onboarding` meant what is
    * now Active. Nominated and Freezing entries are not Onboarding either, so `!onboarding` no
    * longer implies Active.
    */
  def onboarding: Boolean = state === HostingState.Onboarding

  /** Whether this entry lets its participant confirm. It ignores the other entries: while any entry
    * of the party is Freezing, no participant confirms for the party. To know whether a participant
    * confirms at a given time, use the hosting view of a topology snapshot.
    */
  def canConfirm: Boolean = permission.canConfirm && state === HostingState.Active

  // Only Onboarding and Active are representable in v30; PartyToParticipant.canBeSerializedTo rejects the others.
  def toProtoV30: v30.PartyToParticipant.HostingParticipant =
    v30.PartyToParticipant.HostingParticipant(
      participantUid = participantId.uid.toProtoPrimitive,
      permission = permission.toProtoV30,
      onboarding = Option.when(onboarding)(v30.PartyToParticipant.HostingParticipant.Onboarding()),
    )

  def toProtoV31: v31.PartyToParticipant.HostingParticipant =
    v31.PartyToParticipant.HostingParticipant(
      participantUid = participantId.uid.toProtoPrimitive,
      permission = permission.toProtoV30,
      state = state.toProtoV31,
    )
}

object HostingParticipant {

  implicit val eqHostingParticipant: Eq[HostingParticipant] = Eq.fromUniversalEquals

  // Helper for "normal" HostingParticipant construction (as the onboarding flag is used narrowly
  // by party replication)
  def apply(participantId: ParticipantId, permission: ParticipantPermission): HostingParticipant =
    HostingParticipant(participantId, permission, HostingState.Active)

  def apply(
      participantId: ParticipantId,
      permission: ParticipantPermission,
      onboarding: Boolean,
  ): HostingParticipant =
    HostingParticipant(
      participantId,
      permission,
      if (onboarding) HostingState.Onboarding else HostingState.Active,
    )

  sealed trait HostingState extends Product with Serializable {
    def toProtoV31: v31.PartyToParticipant.HostingParticipant.HostingState

    /** Whether an entry in this state makes its participant a host of the party, i.e. a participant
      * that receives the party's events. Only Onboarding and Active entries do.
      *
      * The single rule from which both hosting views and the Ledger API topology events derive the
      * party's hosts, so that they agree. A Freezing entry also freezes the party; only the default
      * hosting view applies the freeze.
      */
    def canHost: Boolean
  }

  object HostingState {

    implicit val eqHostingState: Eq[HostingState] = Eq.fromUniversalEquals

    /** The party has named the participant as a future host. */
    case object Nominated extends HostingState {
      lazy val toProtoV31: v31.PartyToParticipant.HostingParticipant.HostingState =
        v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_NOMINATED
      override def canHost: Boolean = false
    }

    /** While any entry of the party is Freezing, the party is frozen: the default hosting view
      * gives it no hosts, so no request with the party as a stakeholder can be committed, and the
      * party's contracts do not change.
      */
    case object Freezing extends HostingState {
      lazy val toProtoV31: v31.PartyToParticipant.HostingParticipant.HostingState =
        v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_FREEZING
      override def canHost: Boolean = false
    }

    /** The participant hosts the party but does not confirm for it, and ACS commitments leave it
      * out. Same meaning as the v30 onboarding flag, as used by offline party replication: clearing
      * the flag moves the entry to Active once the decision timeout has elapsed since the entry
      * became Onboarding, so that every request in flight at that time is decided.
      */
    case object Onboarding extends HostingState {
      lazy val toProtoV31: v31.PartyToParticipant.HostingParticipant.HostingState =
        v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_ONBOARDING
      override def canHost: Boolean = true
    }

    /** The participant hosts the party and, with Confirmation or Submission permission, confirms
      * for it.
      */
    case object Active extends HostingState {
      lazy val toProtoV31: v31.PartyToParticipant.HostingParticipant.HostingState =
        v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_ACTIVE
      override def canHost: Boolean = true
    }

    /** The order of the forward moves. Moving an entry to a lower state is a backward move. */
    implicit val orderingHostingState: Ordering[HostingState] = {
      val order = Seq[HostingState](Nominated, Freezing, Onboarding, Active).zipWithIndex.toMap
      Ordering.by[HostingState, Int](order)
    }

    def fromProtoV31(
        value: v31.PartyToParticipant.HostingParticipant.HostingState
    ): ParsingResult[HostingState] =
      value match {
        case v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_UNSPECIFIED =>
          Left(FieldNotSet(value.name))
        case v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_NOMINATED =>
          Right(Nominated)
        case v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_FREEZING =>
          Right(Freezing)
        case v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_ONBOARDING =>
          Right(Onboarding)
        case v31.PartyToParticipant.HostingParticipant.HostingState.HOSTING_STATE_ACTIVE =>
          Right(Active)
        case v31.PartyToParticipant.HostingParticipant.HostingState.Unrecognized(x) =>
          Left(UnrecognizedEnum(value.name, x))
      }
  }

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.PartyToParticipant.HostingParticipant,
  ): ParsingResult[HostingParticipant] = for {
    participantId <- ProtoValidation.validateThen(
      value.participantUid,
      "participant_uid",
      pvv,
    )(TopologyMapping.participantIdFromProtoPrimitive)
    permission <- ParticipantPermission.fromProtoV30(value.permission)
  } yield HostingParticipant(participantId, permission, onboarding = value.onboarding.nonEmpty)

  def fromProtoV31(
      pvv: ProtocolVersionValidation,
      value: v31.PartyToParticipant.HostingParticipant,
  ): ParsingResult[HostingParticipant] = for {
    participantId <- ProtoValidation.validateThen(
      value.participantUid,
      "participant_uid",
      pvv,
    )(TopologyMapping.participantIdFromProtoPrimitive)
    permission <- ParticipantPermission.fromProtoV30(value.permission)
    state <- HostingState.fromProtoV31(value.state)
  } yield HostingParticipant(participantId, permission, state)
}

/** @param partySigningKeysWithThreshold
  *   Signing keys for the party to authorize transactions. Previously captured via PartyToKey
  *   mappings and party NamespaceDelegation. Added in 3.4, kept as option for compatibility
  */
final case class PartyToParticipant private (
    partyId: PartyId,
    threshold: PositiveInt,
    participants: Seq[HostingParticipant],
    partySigningKeysWithThreshold: Option[SigningKeysWithThreshold],
) extends TopologyMapping
    with KeyMapping {

  override def companion: PartyToParticipant.type = PartyToParticipant
  override def prettyCompanion: PrettyPrintingCompanion[PartyToParticipant] = PartyToParticipant

  /** The hosting participants whose hosting state `protoVersion` cannot express. */
  def participantsNotSerializableTo(protoVersion: ProtoVersion): Seq[HostingParticipant] =
    if (protoVersion.v >= 31) Seq.empty
    else
      participants.filter(p =>
        p.state === HostingState.Nominated || p.state === HostingState.Freezing
      )

  override def canBeSerializedTo(protoVersion: ProtoVersion): Either[String, Unit] = {
    val notRepresentable = participantsNotSerializableTo(protoVersion)
    Either.cond(
      notRepresentable.isEmpty,
      (),
      s"Unable to serialize PartyToParticipant mapping to v${protoVersion.v} because of unsupported hosting states: " +
        notRepresentable.map(p => s"${p.participantId} -> ${p.state}").mkString(", "),
    )
  }

  def toProtoPartyToParticipantV30: Either[String, v30.PartyToParticipant] =
    for {
      _ <- canBeSerializedTo(ProtoVersion(30))
      partySigningKeysWithThresholdP <- partySigningKeysWithThreshold.traverse(_.toProtoV30)
    } yield v30.PartyToParticipant(
      party = partyId.toProtoPrimitive,
      threshold = threshold.value,
      participants = participants.map(_.toProtoV30),
      partySigningKeys = partySigningKeysWithThresholdP,
    )

  override def toProtoV30: Either[String, v30.TopologyMapping] =
    toProtoPartyToParticipantV30.map(mappingP =>
      v30.TopologyMapping(v30.TopologyMapping.Mapping.PartyToParticipant(mappingP))
    )

  def toProtoPartyToParticipantV31: Either[String, v31.PartyToParticipant] =
    for {
      _ <- canBeSerializedTo(ProtoVersion(31))
      partySigningKeysWithThresholdP <- partySigningKeysWithThreshold.traverse(_.toProtoV30)
    } yield v31.PartyToParticipant(
      party = partyId.toProtoPrimitive,
      threshold = threshold.value,
      participants = participants.map(_.toProtoV31),
      partySigningKeys = partySigningKeysWithThresholdP,
    )

  override def toProtoV31: Either[String, v31.TopologyMapping] =
    toProtoPartyToParticipantV31.map(mappingP =>
      v31.TopologyMapping(v31.TopologyMapping.Mapping.PartyToParticipant(mappingP))
    )

  def foldProtoVersioned[T](
      protoVersion: ProtoVersion
  )(
      v30f: v30.PartyToParticipant => T,
      v31f: v31.PartyToParticipant => T,
  ): Either[String, T] =
    protoVersion.v match {
      case 30 => toProtoPartyToParticipantV30.map(v30f)
      case 31 => toProtoPartyToParticipantV31.map(v31f)
      case _ =>
        "unsupported version".asLeft
    }

  @VisibleForTesting
  def tryCopy(
      party: PartyId = partyId,
      threshold: PositiveInt = threshold,
      participants: Seq[HostingParticipant] = participants,
      partySigningKeysWithThreshold: Option[SigningKeysWithThreshold] =
        partySigningKeysWithThreshold,
  ): PartyToParticipant =
    PartyToParticipant.tryCreate(
      party,
      threshold,
      participants,
      partySigningKeysWithThreshold,
    )

  override def namespace: Namespace = partyId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(partyId.uid)
  override def referencedUids: Set[UniqueIdentifier] =
    (partyId.uid +: participants.map(_.participantId.uid)).toSet
  override def restrictedToSynchronizer: Option[SynchronizerId] = None

  def participantIds: Seq[ParticipantId] = participants.map(_.participantId)

  def partySigningKeys: Set[SigningPublicKey] =
    // Signing keys have been added in 3.4 as Option, previously we didn't have them. So we fall back to an empty Seq.
    partySigningKeysWithThreshold.map(_.keys.forgetNE).getOrElse(Set.empty)

  override def mappedKeys: Set[PublicKey] = partySigningKeys.toSet[PublicKey]

  override def namespaceKeyForSelfAuthorization: Option[SigningPublicKey] =
    partySigningKeys.find(_.fingerprint === partyId.fingerprint)

  /*
   * See topology.proto for the specification of the authorization rules.
   */
  private def requiredAuthInternal(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]],
      legacyPermissionUpgradeRequirements: Boolean,
  ): RequiredAuth = {

    val current = this
    val prev =
      previous.flatMap(_.select[TopologyChangeOp.Replace, PartyToParticipant].map(_.mapping))
    val prevConfirmationThreshold = prev.map(_.threshold)
    val prevParticipants = prev.toList.flatMap(_.participants).toSeq
    val prevPartySigningKeys = prev.flatMap(_.partySigningKeysWithThreshold)

    // a change to the confirmation threshold needs to be authorized by the party
    val confirmationThresholdAuth =
      Option.when(!prevConfirmationThreshold.contains(threshold))(
        RequiredNamespaces(partyId)
      )

    // a change to the party's signing keys needs to be authorized by the party and all new signing keys
    val currentSigningKeys = current.partySigningKeysWithThreshold.toList
      .flatMap(_.keys.map(_.fingerprint))
      .toSet
    val previousSigningKeys =
      prevPartySigningKeys.toList.flatMap(_.keys).map(_.fingerprint).toSet
    val addedSigningKeys = currentSigningKeys -- previousSigningKeys
    val partySigningKeysAuth =
      Option.when(current.partySigningKeysWithThreshold =!= prevPartySigningKeys)(
        RequiredNamespaces(Set(partyId.namespace), extraKeys = addedSigningKeys)
      )

    val currentParticipantIds = current.participants.map(_.participantId).toSet
    val prevParticipantIds = prevParticipants.map(_.participantId).toSet

    // Adding a participant requires the authorization of the party and of the added participant.
    // Exception: the party alone adds a participant in the Nominated state, because a Nominated
    // participant does not host the party yet and consents with its first forward move, which
    // requires its own authorization. No protocol-version gate is needed: protocol versions before
    // 37 cannot serialize Nominated, so there the exception
    // never applies and the rule is unchanged.
    val addedParticipants =
      current.participants.filterNot(p => prevParticipantIds.contains(p.participantId))
    val addedParticipantsAuth =
      Option.when(addedParticipants.nonEmpty)(
        RequiredNamespaces(
          Set(partyId.namespace) ++ addedParticipants
            .filterNot(_.state === HostingState.Nominated)
            .map(_.participantId.namespace)
        )
      )

    // removing a participant requires the authorization of either the party or the participant
    val removedParticipantsAuth = {
      val removedParticipants = prevParticipantIds -- currentParticipantIds
      removedParticipants.map(removed =>
        // a participant can unilaterally unhost a party
        RequiredNamespaces(partyId).or(RequiredNamespaces(removed))
      )
    }

    val currentPermissions = current.participants.map(h => h.participantId -> h.permission).toMap
    val previousPermissions = prevParticipants.map(h => h.participantId -> h.permission).toMap

    // permission upgrades require the authorization of the party and the participant.
    // if legacyPermissionUpgradeRequirements is true, only the party's authorization is required.
    // permission downgrades require the authorization of the party or the participant.
    val permissionChangesAuth =
      currentParticipantIds.flatMap { pid =>
        previousPermissions.get(pid).zip(currentPermissions.get(pid)).collect {
          case (prevPerm, currPerm) if prevPerm < currPerm =>
            if (legacyPermissionUpgradeRequirements) RequiredNamespaces(partyId)
            else RequiredNamespaces(partyId, pid)
          case (prevPerm, currPerm) if prevPerm > currPerm =>
            RequiredNamespaces(partyId).or(RequiredNamespaces(pid))
        }
      }

    // moving a participant's hosting state forward requires the participant's authorization,
    // moving it backward the party's (e.g. setting the onboarding flag again on protocol versions
    // without the Nominated and Freezing states). From pv=37 on,
    // the topology mapping checks reject backward moves.
    // the required authorization for the addition or removal of a participant is handled above.
    val hostingStateChangesAuth = {
      val previousStates = prevParticipants.map(p => p.participantId -> p.state).toMap
      current.participants.flatMap { p =>
        previousStates.get(p.participantId).collect {
          case prevState if prevState < p.state => RequiredNamespaces(p.participantId)
          case prevState if prevState > p.state => RequiredNamespaces(partyId)
        }
      }
    }

    // the order of how the individual permissions are "and-ed" together matters slightly,
    // because we can optimize nested
    val allAuthorizations =
      confirmationThresholdAuth.toList.toVector ++ partySigningKeysAuth ++
        addedParticipantsAuth ++ hostingStateChangesAuth ++ removedParticipantsAuth ++
        permissionChangesAuth
    // all detected individual authorizations are required for the transaction to become authorized
    val combinedAuthO = allAuthorizations.reduceOption(_.and(_))
    // if no change was detected (which would be in the case of a REMOVE), fall back to requiring the following signatures:
    // * the party
    // * all added participants (for safety)
    // * all added signing keys (for safety)
    combinedAuthO.getOrElse(
      RequiredNamespaces(
        Set(partyId.namespace) ++ addedParticipants.map(_.participantId.namespace),
        extraKeys = addedSigningKeys,
      )
    )
  }

  def requiredAuthBackwardsCompatible(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    requiredAuthInternal(previous, legacyPermissionUpgradeRequirements = true)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth =
    requiredAuthInternal(previous, legacyPermissionUpgradeRequirements = false)

  override def uniqueKey: MappingHash = PartyToParticipant.uniqueKey(partyId)

}

object PartyToParticipant
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[PartyToParticipant] {

  override protected val pretty: Pretty[PartyToParticipant] = prettyOfClass(
    param("partyId", _.partyId),
    paramIfDefined(
      "threshold",
      x => Option.when(x.threshold > PositiveInt.one)(x.threshold.unwrap),
    ),
    param(
      "participants",
      _.participants
        .map { c =>
          val stateSuffix = c.state match {
            case HostingState.Active => ""
            case HostingState.Onboarding => "(onboarding)"
            case HostingState.Nominated => "(nominated)"
            case HostingState.Freezing => "(freezing)"
          }
          (c.participantId, (c.permission.toString + stateSuffix).unquoted)
        }
        .toMap,
    ),
    paramIfDefined(
      "partySigningKeys",
      _.partySigningKeysWithThreshold.map(
        _.keys.forgetNE.map(_.fingerprint).toSeq.sortBy(_.toProtoPrimitive)
      ),
    ),
    paramIfDefined(
      "partySigningKeysThreshold",
      _.partySigningKeysWithThreshold.map(_.threshold).filter(_ > PositiveInt.one),
    ),
  )

  def create(
      partyId: PartyId,
      threshold: PositiveInt,
      participants: Seq[HostingParticipant],
      partySigningKeysWithThreshold: Option[SigningKeysWithThreshold],
  ): Either[String, PartyToParticipant] = {

    // If a participant is listed several times with different permissions, take the one with the higher
    // Needed for backwards compatibility with existing topologies
    // TODO(#33949) this is not a good idea: let's not try to fix user mistakes. Reject bad stuff!
    val deduplicateParticipantsWithDifferentPermissionsMap =
      participants
        .groupMapReduce(_.participantId)(identity) { case (first, second) =>
          Ordering.by[HostingParticipant, ParticipantPermission](_.permission).max(first, second)
        }

    val deduplicateParticipantsWithDifferentPermissions = participants
      .map(_.participantId)
      .distinct
      .flatMap(deduplicateParticipantsWithDifferentPermissionsMap.get)

    Right(
      PartyToParticipant(
        partyId,
        threshold,
        deduplicateParticipantsWithDifferentPermissions,
        partySigningKeysWithThreshold,
      )
    )
  }

  @VisibleForTesting
  def uncheckedCreate(
      partyId: PartyId,
      threshold: PositiveInt,
      participants: Seq[HostingParticipant],
      partySigningKeysWithThreshold: Option[SigningKeysWithThreshold],
  ): PartyToParticipant = PartyToParticipant(
    partyId,
    threshold,
    participants,
    partySigningKeysWithThreshold,
  )

  def tryCreate(
      partyId: PartyId,
      threshold: PositiveInt,
      participants: Seq[HostingParticipant],
      partySigningKeysWithThreshold: Option[SigningKeysWithThreshold] = None,
  ): PartyToParticipant =
    create(partyId, threshold, participants, partySigningKeysWithThreshold)
      .valueOr(err => throw new IllegalArgumentException(err))

  def uniqueKey(partyId: PartyId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(partyId.toProtoPrimitive))

  override def code: Code = Code.PartyToParticipant

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.PartyToParticipant,
  ): ParsingResult[PartyToParticipant] =
    for {
      partyId <- ProtoValidation.validateThen(value.party, "party", pvv)(
        PartyId.fromProtoPrimitive
      )
      threshold <- ProtoConverter.parsePositiveInt("threshold", value.threshold)
      participants <- ProtoValidation
        .validateLengthThen(
          value.participants,
          "participants",
          pvv,
          ValidationParam(
            ProtocolVersion.v37 -> topologyLimits.maxHostingParticipantsPerParty
          ),
        )((element, _) => HostingParticipant.fromProtoV30(pvv, element))
      partySigningKeys <- value.partySigningKeys.traverse(protoValue =>
        SigningKeysWithThreshold
          .fromProtoV30(pvv, topologyLimits.maxSigningKeysPerEntity, protoValue)
      )
      partyToParticipant <- PartyToParticipant
        .create(partyId, threshold, participants, partySigningKeys)
        .leftMap(ProtoDeserializationError.InvariantViolation(None, _))
    } yield partyToParticipant

  def fromProtoV31(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v31.PartyToParticipant,
  ): ParsingResult[PartyToParticipant] =
    for {
      partyId <- ProtoValidation.validateThen(value.party, "party", pvv)(
        PartyId.fromProtoPrimitive
      )
      threshold <- ProtoConverter.parsePositiveInt("threshold", value.threshold)
      participants <- ProtoValidation
        .validateLengthThen(
          value.participants,
          "participants",
          pvv,
          ValidationParam(
            ProtocolVersion.v37 -> topologyLimits.maxHostingParticipantsPerParty
          ),
        )((element, _) => HostingParticipant.fromProtoV31(pvv, element))
      partySigningKeys <- value.partySigningKeys.traverse(protoValue =>
        SigningKeysWithThreshold
          .fromProtoV30(pvv, topologyLimits.maxSigningKeysPerEntity, protoValue)
      )
      partyToParticipant <- PartyToParticipant
        .create(partyId, threshold, participants, partySigningKeys)
        .leftMap(ProtoDeserializationError.InvariantViolation(None, _))
    } yield partyToParticipant
}

/** Dynamic synchronizer parameter settings for the synchronizer
  *
  * Each synchronizer has a set of parameters that can be changed at runtime. These changes are
  * authorized by the owner of the synchronizer and distributed to all nodes accordingly.
  */
final case class SynchronizerParametersState(
    synchronizerId: SynchronizerId,
    parameters: DynamicSynchronizerParameters,
) extends TopologyMapping {

  override def companion: SynchronizerParametersState.type = SynchronizerParametersState
  override def prettyCompanion: PrettyPrintingCompanion[SynchronizerParametersState] =
    SynchronizerParametersState

  def toProtoSynchronizerParametersStateV30: v30.SynchronizerParametersState =
    v30.SynchronizerParametersState(
      synchronizerId = synchronizerId.toProtoPrimitive,
      synchronizerParameters = Some(parameters.toProtoV30),
    )

  def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping
          .SynchronizerParametersState(toProtoSynchronizerParametersStateV30)
      )
      .asRight

  def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping
          .SynchronizerParametersState(toProtoSynchronizerParametersStateV30)
      )
      .asRight

  override def namespace: Namespace = synchronizerId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(synchronizerId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(synchronizerId.uid)
  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash =
    SynchronizerParametersState.uniqueKey(synchronizerId)
}

object SynchronizerParametersState
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[SynchronizerParametersState] {

  implicit val eqSynchronizerParametersState: Eq[SynchronizerParametersState] =
    Eq.fromUniversalEquals

  override protected val pretty: Pretty[SynchronizerParametersState] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("parameters", _.parameters),
  )

  def uniqueKey(synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(synchronizerId.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.SynchronizerParametersState

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.SynchronizerParametersState,
  ): ParsingResult[SynchronizerParametersState] = {
    val v30.SynchronizerParametersState(synchronizerIdP, synchronizerParametersP) = value
    for {
      synchronizerId <- ProtoValidation.validateThen(
        synchronizerIdP,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      parameters <- ProtoConverter.parseRequired(
        DynamicSynchronizerParameters.fromProtoV30(pvv, _),
        "synchronizer_parameters",
        synchronizerParametersP,
      )
    } yield SynchronizerParametersState(synchronizerId, parameters)
  }
}

/** Sequencing parameter settings for the synchronizer
  *
  * Each synchronizer has a set of sequencing parameters that can be changed at runtime. These
  * changes are authorized by the owner of the synchronizer and distributed to all nodes
  * accordingly.
  */
final case class SequencingParametersState(
    synchronizerId: SynchronizerId,
    parameters: SequencingParameters,
) extends TopologyMapping {

  override def companion: SequencingParametersState.type = SequencingParametersState
  override def prettyCompanion: PrettyPrintingCompanion[SequencingParametersState] =
    SequencingParametersState

  def toProto: v30.DynamicSequencingParametersState =
    v30.DynamicSequencingParametersState(
      synchronizerId = synchronizerId.toProtoPrimitive,
      sequencingParameters = Some(parameters.toProtoV30),
    )

  def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(v30.TopologyMapping.Mapping.SequencingDynamicParametersState(toProto))
      .asRight

  def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(v31.TopologyMapping.Mapping.SequencingDynamicParametersState(toProto))
      .asRight

  override def namespace: Namespace = synchronizerId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(synchronizerId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(synchronizerId.uid)

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash = SequencingParametersState.uniqueKey(synchronizerId)
}

object SequencingParametersState
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[SequencingParametersState] {

  override protected val pretty: Pretty[SequencingParametersState] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("parameters", _.parameters),
  )

  def uniqueKey(synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(synchronizerId.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.SequencingParametersState

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.DynamicSequencingParametersState,
  ): ParsingResult[SequencingParametersState] = {
    val v30.DynamicSequencingParametersState(synchronizerIdP, sequencingParametersP) = value
    for {
      synchronizerId <- ProtoValidation.validateThen(
        synchronizerIdP,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      representativeProtocolVersion <- SequencingParameters.protocolVersionRepresentativeFor(
        ProtoVersion(30)
      )
      parameters <- sequencingParametersP
        .map(SequencingParameters.fromProtoV30)
        .getOrElse(Right(SequencingParameters.default(representativeProtocolVersion)))
    } yield SequencingParametersState(synchronizerId, parameters)
  }
}

/** Mediator definition for a synchronizer
  *
  * Each synchronizer needs at least one mediator (group), but can have multiple. Mediators can be
  * temporarily turned off by making them observers. This way, they get informed but they don't have
  * to reply.
  */
final case class MediatorSynchronizerState private (
    synchronizerId: SynchronizerId,
    group: MediatorGroupIndex,
    threshold: PositiveInt,
    active: NonEmpty[Seq[MediatorId]],
    observers: Seq[MediatorId],
) extends TopologyMapping {

  override def companion: MediatorSynchronizerState.type = MediatorSynchronizerState
  override def prettyCompanion: PrettyPrintingCompanion[MediatorSynchronizerState] =
    MediatorSynchronizerState
  lazy val allMediatorsInGroup: NonEmpty[Seq[MediatorId]] = active ++ observers

  def toProto: v30.MediatorSynchronizerState =
    v30.MediatorSynchronizerState(
      synchronizerId = synchronizerId.toProtoPrimitive,
      group = group.unwrap,
      threshold = threshold.unwrap,
      active = active.map(_.uid.toProtoPrimitive.toProtoUnvalidated),
      observers = observers.map(o => o.uid.toProtoPrimitive.toProtoUnvalidated),
    )

  def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.MediatorSynchronizerState(
          toProto
        )
      )
      .asRight

  def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.MediatorSynchronizerState(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = synchronizerId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(synchronizerId.uid)
  override def referencedUids: Set[UniqueIdentifier] =
    (synchronizerId.uid +: (active.map(_.uid) ++ observers.map(_.uid))).toSet

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash = MediatorSynchronizerState.uniqueKey(synchronizerId, group)
}

object MediatorSynchronizerState
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[MediatorSynchronizerState] {

  override protected val pretty: Pretty[MediatorSynchronizerState] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("group", _.group),
    param("threshold", _.threshold),
    param("active", _.active),
    paramIfNonEmpty("observers", _.observers),
  )

  def uniqueKey(synchronizerId: SynchronizerId, group: MediatorGroupIndex): MappingHash =
    TopologyMapping.buildUniqueKey(code)(
      _.addString(synchronizerId.toProtoPrimitive).addInt(group.unwrap)
    )

  override def code: TopologyMapping.Code = Code.MediatorSynchronizerState

  def create(
      synchronizerId: SynchronizerId,
      group: MediatorGroupIndex,
      threshold: PositiveInt,
      active: Seq[MediatorId],
      observers: Seq[MediatorId],
  ): Either[String, MediatorSynchronizerState] = for {
    // TODO(#33949): this is bad as we check the threshold on the non-deduped active length
    //   Unclear if fixing this without making the parser pv dependent is dangerous or not.
    //   As of PV36, we check this in the mapping state which means that once pv35 is gone,
    //   we can fix these things here and align them
    _ <- Either.cond(
      threshold.unwrap <= active.length,
      (),
      s"threshold ($threshold) of mediator synchronizer state higher than number of mediators ${active.length}",
    )
    mediatorsBothActiveAndObserver = active.intersect(observers)
    _ <- Either.cond(
      mediatorsBothActiveAndObserver.isEmpty,
      (),
      s"the following mediators were defined both as active and observer: ${mediatorsBothActiveAndObserver
          .mkString(", ")}",
    )
    activeNE <- NonEmpty
      // TODO(#33949) reject, instead of fixing user mistakes
      .from(active.distinct)
      .toRight("mediator synchronizer state requires at least one active mediator")
    // TODO(#33949) reject, instead of fixing user mistakes
  } yield MediatorSynchronizerState(synchronizerId, group, threshold, activeNE, observers.distinct)

  /** Create a potentially invalid mediator sync state
    *
    * This is only visible for testing to check that the mapping checks work.
    */
  @VisibleForTesting
  def uncheckedCreate(
      synchronizerId: SynchronizerId,
      group: MediatorGroupIndex,
      threshold: PositiveInt,
      active: NonEmpty[Seq[MediatorId]],
      observers: Seq[MediatorId],
  ): MediatorSynchronizerState = MediatorSynchronizerState(
    synchronizerId = synchronizerId,
    group = group,
    threshold = threshold,
    active = active,
    observers = observers,
  )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.MediatorSynchronizerState,
  ): ParsingResult[MediatorSynchronizerState] = {
    val v30.MediatorSynchronizerState(synchronizerIdP, groupP, thresholdP, activeP, observersP) =
      value
    val maxMediators =
      ValidationParam(ProtocolVersion.v38 -> topologyLimits.maxMediatorsPerGroup)
    for {
      _ <- TopologyMapping.validateActiveAndObserverCount(
        pvv,
        maxMediators,
        activeP,
        observersP,
      )
      synchronizerId <- ProtoValidation.validateThen(
        synchronizerIdP,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      group <- NonNegativeInt
        .create(groupP)
        .leftMap(ProtoDeserializationError.InvariantViolation("group", _))
      threshold <- ProtoConverter.parsePositiveInt("threshold", thresholdP)
      active <- ProtoValidation
        .validateThen(activeP, "active", pvv, maxMediators)(
          MediatorId.fromProtoPrimitiveUid
        )
      observers <- ProtoValidation
        .validateThen(observersP, "observers", pvv, maxMediators)(
          MediatorId.fromProtoPrimitiveUid
        )
      result <- create(synchronizerId, group, threshold, active, observers).leftMap(
        ProtoDeserializationError.OtherError.apply
      )
    } yield result
  }

}

/** which sequencers are active on the given synchronizer
  *
  * authorization: whoever controls the synchronizer and all the owners of the active or observing
  * sequencers that were not already present in the tx with serial = n - 1 exception: a sequencer
  * can leave the consortium unilaterally as long as there are enough members to reach the threshold
  * UNIQUE(synchronizer_id)
  */
final case class SequencerSynchronizerState private (
    synchronizerId: SynchronizerId,
    threshold: PositiveInt,
    active: NonEmpty[Seq[SequencerId]],
    observers: Seq[SequencerId],
) extends TopologyMapping {

  override def companion: SequencerSynchronizerState.type = SequencerSynchronizerState

  override def prettyCompanion: PrettyPrintingCompanion[SequencerSynchronizerState] =
    SequencerSynchronizerState
  lazy val allSequencers: NonEmpty[Seq[SequencerId]] = active ++ observers

  def toProto: v30.SequencerSynchronizerState =
    v30.SequencerSynchronizerState(
      synchronizerId = synchronizerId.toProtoPrimitive,
      threshold = threshold.unwrap,
      active = active.map(_.uid.toProtoPrimitive.toProtoUnvalidated),
      observers = observers.map(o => o.uid.toProtoPrimitive.toProtoUnvalidated),
    )

  def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.SequencerSynchronizerState(
          toProto
        )
      )
      .asRight

  def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.SequencerSynchronizerState(
          toProto
        )
      )
      .asRight

  override def namespace: Namespace = synchronizerId.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(synchronizerId.uid)
  override def referencedUids: Set[UniqueIdentifier] =
    (synchronizerId.uid +: (active.map(_.uid) ++ observers.map(_.uid))).toSet
  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(synchronizerId)

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(synchronizerId)

  override def uniqueKey: MappingHash = SequencerSynchronizerState.uniqueKey(synchronizerId)
}

object SequencerSynchronizerState
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[SequencerSynchronizerState] {

  override protected val pretty: Pretty[SequencerSynchronizerState] = prettyOfClass(
    param("synchronizerId", _.synchronizerId),
    param("threshold", _.threshold),
    param("active", _.active),
    paramIfNonEmpty("observers", _.observers),
  )

  def uniqueKey(synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(synchronizerId.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.SequencerSynchronizerState

  def create(
      synchronizerId: SynchronizerId,
      threshold: PositiveInt,
      active: Seq[SequencerId],
      observers: Seq[SequencerId],
  ): Either[String, SequencerSynchronizerState] = for {
    // TODO(#33949): this is bad as we check the threshold on the non-deduped active length
    //   Unclear if fixing this without making the parser pv dependent is dangerous or not.
    //   As of PV36, we check this in the mapping state which means that once pv35 is gone,
    //   we can fix these things here and align them
    _ <- Either.cond(
      threshold.unwrap <= active.length,
      (),
      s"threshold ($threshold) of sequencer synchronizer state higher than number of active sequencers ${active.length}",
    )
    sequencersBothActiveAndObserver = active.intersect(observers)
    _ <- Either.cond(
      sequencersBothActiveAndObserver.isEmpty,
      (),
      s"the following sequencers were defined both as active and observer: ${sequencersBothActiveAndObserver
          .mkString(", ")}",
    )
    activeNE <- NonEmpty
      // TODO(#33949) reject, instead of fixing user mistakes
      .from(active.distinct)
      .toRight("sequencer synchronizer state requires at least one active sequencer")
    // TODO(#33949) reject, instead of fixing user mistakes
  } yield SequencerSynchronizerState(synchronizerId, threshold, activeNE, observers.distinct)

  /** Create a potentially invalid sequencer sync state
    *
    * This is only visible for testing to check that the mapping checks work.
    */
  @VisibleForTesting
  def uncheckedCreate(
      synchronizerId: SynchronizerId,
      threshold: PositiveInt,
      active: NonEmpty[Seq[SequencerId]],
      observers: Seq[SequencerId],
  ): SequencerSynchronizerState = SequencerSynchronizerState(
    synchronizerId = synchronizerId,
    threshold = threshold,
    active = active,
    observers = observers,
  )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.SequencerSynchronizerState,
  ): ParsingResult[SequencerSynchronizerState] = {
    val v30.SequencerSynchronizerState(synchronizerIdP, thresholdP, activeP, observersP) = value
    val maxSequencers =
      ValidationParam(
        ProtocolVersion.v38 -> topologyLimits.maxSequencersPerSynchronizer
      )
    for {
      _ <- TopologyMapping.validateActiveAndObserverCount(
        pvv,
        maxSequencers,
        activeP,
        observersP,
      )
      synchronizerId <- ProtoValidation.validateThen(
        synchronizerIdP,
        "synchronizer_id",
        pvv,
      )(SynchronizerId.fromProtoPrimitive)
      threshold <- ProtoConverter.parsePositiveInt("threshold", thresholdP)
      active <- ProtoValidation.validateThen(
        activeP,
        "active",
        pvv,
        maxSequencers,
      )(
        SequencerId.fromProtoPrimitiveUid
      )
      observers <- ProtoValidation.validateThen(
        observersP,
        "observers",
        pvv,
        maxSequencers,
      )(
        SequencerId.fromProtoPrimitiveUid
      )
      result <- create(synchronizerId, threshold, active, observers).leftMap(
        ProtoDeserializationError.OtherError.apply
      )
    } yield result
  }

}

// Indicates the beginning of synchronizer upgrade. Only topology transactions related to synchronizer upgrades are permitted
// after this transaction has become effective. Removing this mapping effectively unfreezes the topology state again.
final case class LsuAnnouncement(
    successorSynchronizerId: OpaquePhysicalSynchronizerId,
    upgradeTime: CantonTimestamp,
) extends TopologyMapping {

  def successor: SynchronizerSuccessor = SynchronizerSuccessor(successorSynchronizerId, upgradeTime)

  override def companion: LsuAnnouncement.type = LsuAnnouncement

  override def prettyCompanion: PrettyPrintingCompanion[LsuAnnouncement] = LsuAnnouncement

  def toProto: v30.LsuAnnouncement =
    v30.LsuAnnouncement(
      successorPhysicalSynchronizerId = successorSynchronizerId.toProtoPrimitive,
      upgradeTime = Some(upgradeTime.toProtoTimestamp),
    )

  def toProtoV30: Either[String, v30.TopologyMapping] =
    v30
      .TopologyMapping(
        v30.TopologyMapping.Mapping.SynchronizerUpgradeAnnouncement(toProto)
      )
      .asRight

  def toProtoV31: Either[String, v31.TopologyMapping] =
    v31
      .TopologyMapping(
        v31.TopologyMapping.Mapping.SynchronizerUpgradeAnnouncement(toProto)
      )
      .asRight

  override def namespace: Namespace = successorSynchronizerId.logical.namespace
  override def maybeUid: Option[UniqueIdentifier] = Some(successorSynchronizerId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(successorSynchronizerId.uid)
  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(
    successorSynchronizerId.logical
  )

  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(successorSynchronizerId.logical)

  override def uniqueKey: MappingHash =
    LsuAnnouncement.uniqueKey(successorSynchronizerId.logical)
}

object LsuAnnouncement
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[LsuAnnouncement] {
  implicit val eqLsuAnnouncement: Eq[LsuAnnouncement] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[LsuAnnouncement] = prettyOfClass(
    param("successorSynchronizerId", _.successorSynchronizerId),
    param("upgradeTime", _.upgradeTime),
  )

  def uniqueKey(synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(_.addString(synchronizerId.toProtoPrimitive))

  override def code: TopologyMapping.Code = Code.LsuAnnouncement

  /** Starting with this protocol version, logical synchronizer upgrades to a lower protocol version
    * (downgrades) are forbidden.
    */
  lazy val minimumProtocolVersionForbiddingDowngrade: ProtocolVersion = ProtocolVersion.v37

  /** Returns true iff upgrading from `current` to `successor` is a protocol version downgrade that
    * is forbidden, i.e., `successor` is a successor of `current` (higher serial), the current
    * protocol version is at least [[minimumProtocolVersionForbiddingDowngrade]] and the protocol
    * version of the successor is lower than the current one.
    *
    * Announcements whose successor serial is not greater than the current one refer to past
    * upgrades of a predecessor synchronizer. They are part of the topology state copied to a
    * successor during LSU and were already validated against their own synchronizer, so they must
    * not be compared with the current protocol version.
    */
  def isForbiddenProtocolVersionDowngrade(
      current: PhysicalSynchronizerId,
      successor: OpaquePhysicalSynchronizerId,
  ): Boolean =
    successor.serial > current.serial &&
      current.protocolVersion >= minimumProtocolVersionForbiddingDowngrade &&
      successor.protocolVersionNumber < current.protocolVersion.v

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      value: v30.LsuAnnouncement,
  ): ParsingResult[LsuAnnouncement] =
    for {
      successorSynchronizerId <- ProtoValidation.validateThen(
        value.successorPhysicalSynchronizerId,
        "successor_physical_synchronizer_id",
        pvv,
      )(OpaquePhysicalSynchronizerId.fromProtoPrimitive)
      upgradeTime <- ProtoConverter
        .required("upgradeTime", value.upgradeTime)
        .flatMap(CantonTimestamp.fromProtoTimestamp(pvv, "upgradeTime", _))
    } yield LsuAnnouncement(successorSynchronizerId, upgradeTime)
}

final case class GrpcConnection(
    endpoints: NonEmpty[Set[Endpoint]],
    transportSecurity: Boolean,
    customTrustCertificates: Option[ValidatedPemCertificate],
) {
  def toProtoV30: v30.LsuSequencerConnectionSuccessor.SequencerConnection =
    v30.LsuSequencerConnectionSuccessor.SequencerConnection(
      endpoints = endpoints.map(_.toURI(transportSecurity).toString.toProtoUnvalidated).toSeq,
      customTrustCertificates = customTrustCertificates.map(_.toProtoPrimitive),
    )
}

object GrpcConnection {
  def fromProtoPrimitives(
      endpointsP: Seq[String],
      customTrustCertificatesP: Option[ByteString],
  ): ParsingResult[GrpcConnection] = for {
    uris <- ProtoConverter.parseRequiredNonEmpty(
      (s: String) =>
        UrlValidator
          .validate(s)
          .leftMap(err => ValueDeserializationError(err.message, "endpoints")),
      "endpoints",
      endpointsP,
    )
    endpointsAndTls <- Endpoint
      .fromUris(uris)
      .leftMap(err => ValueConversionError("endpoints", err))
    (endpoints, useTls) = endpointsAndTls

    customTrustCertificates <- customTrustCertificatesP.traverse(
      ValidatedPemCertificate.fromProtoPrimitive
    )

  } yield GrpcConnection(endpoints.toSet, useTls, customTrustCertificates)

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.LsuSequencerConnectionSuccessor.SequencerConnection,
  ): ParsingResult[GrpcConnection] =
    ProtoValidation
      .validate(
        value.endpoints,
        "endpoints",
        pvv,
        ValidationParam(
          ProtocolVersion.v38 -> topologyLimits.maxEndpointsPerSequencerConnection
        ),
      )
      .flatMap(fromProtoPrimitives(_, value.customTrustCertificates))
}

final case class LsuSequencerConnectionSuccessor(
    sequencerId: SequencerId,
    successorPsid: OpaquePhysicalSynchronizerId,
    connection: GrpcConnection,
) extends TopologyMapping {
  override def companion: TopologyMappingCompanion = LsuSequencerConnectionSuccessor
  override def prettyCompanion: PrettyPrintingCompanion[LsuSequencerConnectionSuccessor] =
    LsuSequencerConnectionSuccessor
  override def namespace: Namespace = sequencerId.namespace

  override def maybeUid: Option[UniqueIdentifier] = Some(sequencerId.uid)
  override def referencedUids: Set[UniqueIdentifier] = Set(sequencerId.uid, successorPsid.uid)
  override def requiredAuth(
      previous: Option[TopologyTransaction[TopologyChangeOp, TopologyMapping]]
  ): RequiredAuth = RequiredNamespaces(Set(namespace))

  override def restrictedToSynchronizer: Option[SynchronizerId] = Some(successorPsid.logical)

  def toGrpcSequencerConnection(alias: SequencerAlias): GrpcSequencerConnection =
    GrpcSequencerConnection(
      endpoints = connection.endpoints,
      transportSecurity = connection.transportSecurity,
      customTrustCertificates = connection.customTrustCertificates,
      sequencerAlias = alias,
      sequencerId = Some(sequencerId),
    )

  def toProto: v30.LsuSequencerConnectionSuccessor = v30.LsuSequencerConnectionSuccessor(
    sequencerId = sequencerId.toProtoPrimitive,
    successorPhysicalSynchronizerId = successorPsid.toProtoPrimitive,
    connection = Some(connection.toProtoV30),
  )

  override def toProtoV30: Either[String, v30.TopologyMapping] = v30
    .TopologyMapping(
      v30.TopologyMapping.Mapping.SequencerConnectionSuccessor(
        toProto
      )
    )
    .asRight

  override def toProtoV31: Either[String, v31.TopologyMapping] = v31
    .TopologyMapping(
      v31.TopologyMapping.Mapping.SequencerConnectionSuccessor(
        toProto
      )
    )
    .asRight

  override def uniqueKey: MappingHash =
    LsuSequencerConnectionSuccessor.uniqueKey(sequencerId, successorPsid.logical)
}

object LsuSequencerConnectionSuccessor
    extends TopologyMappingCompanion
    with PrettyPrintingCompanion[LsuSequencerConnectionSuccessor] {

  override protected val pretty: Pretty[LsuSequencerConnectionSuccessor] = prettyOfClass(
    param("sequencerId", _.sequencerId),
    param("successorPsid", _.successorPsid),
    param("connection", _.connection.endpoints.forgetNE.map(_.toString.unquoted)),
    paramIfDefined("tls", x => Option.when(x.connection.transportSecurity)("enabled".unquoted)),
  )

  override def code: Code = Code.LsuSequencerConnectionSuccessor
  def uniqueKey(sequencerId: SequencerId, synchronizerId: SynchronizerId): MappingHash =
    TopologyMapping.buildUniqueKey(code)(
      _.addString(sequencerId.uid.toProtoPrimitive).addString(synchronizerId.toProtoPrimitive)
    )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      topologyLimits: TopologyLimitsView,
      value: v30.LsuSequencerConnectionSuccessor,
  ): ParsingResult[LsuSequencerConnectionSuccessor] =
    for {
      sequencerId <- ProtoValidation.validateThen(
        value.sequencerId,
        "sequencer_id",
        pvv,
      )(SequencerId.fromProtoPrimitive)
      successorPsid <- ProtoValidation.validateThen(
        value.successorPhysicalSynchronizerId,
        "successor_physical_synchronizer_id",
        pvv,
      )(OpaquePhysicalSynchronizerId.fromProtoPrimitive)
      connection <- ProtoConverter.parseRequired(
        GrpcConnection.fromProtoV30(pvv, topologyLimits, _),
        "connection",
        value.connection,
      )
    } yield LsuSequencerConnectionSuccessor(
      sequencerId,
      successorPsid,
      connection,
    )
}
