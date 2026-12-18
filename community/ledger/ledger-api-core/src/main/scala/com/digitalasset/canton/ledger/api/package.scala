// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger

import cats.Eq
import cats.syntax.either.*
import cats.syntax.traverse.*
import com.daml.ledger.api.v2.admin.package_management_service
import com.daml.ledger.api.v2.transaction_filter.TransactionShape.{
  TRANSACTION_SHAPE_ACS_DELTA,
  TRANSACTION_SHAPE_LEDGER_EFFECTS,
}
import com.daml.ledger.api.v2.{package_reference, package_service}
import com.daml.logging.entries.{LoggingValue, ToLoggingValue}
import com.daml.platform.v1.page_tokens.ListVettedPackagesPageTokenPayload
import com.digitalasset.canton.ProtoDeserializationError.{
  FieldNotSet,
  InvariantViolation,
  UnrecognizedEnum,
  ValueConversionError,
}
import com.digitalasset.canton.config.CantonRequireTypes.String1000
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.{CantonTimestamp, DeduplicationPeriod}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.LfFatContractInst
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.tea.AccountId
import com.digitalasset.canton.topology.transaction.VettedPackage
import com.digitalasset.canton.topology.{
  ForceFlag,
  ForceFlags,
  SynchronizerId,
  UniqueIdentifier,
  ParticipantId as TopoParticipantId,
}
import com.digitalasset.canton.util.{EitherUtil, OptionUtil}
import com.digitalasset.canton.{LfPackageId, LfPackageName, LfPackageVersion}
import com.digitalasset.daml.lf.command.{ApiContractKey, ApiCommands as LfCommands}
import com.digitalasset.daml.lf.data.Time.Timestamp
import com.digitalasset.daml.lf.data.logging.*
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.value.Value as Lf
import com.digitalasset.nonempty.*

import java.nio.charset.StandardCharsets
import java.util.Base64
import scala.collection.immutable
import scala.util.Try

package object api {
  type Value = Lf
}

package api {

  import com.digitalasset.canton.user.{IdentityProviderId, ObjectMeta}

  final case class WorkflowId(unwrap: Ref.WorkflowId) extends AnyVal {
    override def toString: String = unwrap
  }

  final case class CommandId(unwrap: Ref.CommandId) extends AnyVal {
    override def toString: String = unwrap
  }

  final case class UpdateId(unwrap: Ref.TransactionId) extends AnyVal {
    override def toString: String = unwrap
  }

  final case class ParticipantId(unwrap: Ref.ParticipantId) extends AnyVal {
    override def toString: String = unwrap
  }

  final case class SubmissionId(unwrap: Ref.SubmissionId) extends AnyVal {
    override def toString: String = unwrap
  }

  final case class PartyDetails(
      party: Ref.Party,
      isLocal: Boolean,
      metadata: ObjectMeta,
      identityProviderId: IdentityProviderId,
  )

  sealed abstract class Feature extends Product with Serializable

  object Feature {
    case object UserManagement extends Feature
  }

  /** The format of the updates to be served.
    *
    * Transactions and reassignments are always filtered with the same kind of [[EventFormat]]: this
    * is enforced by the only two implementations, [[TemplatePartyUpdateFormat]] and
    * [[ContractIdUpdateFormat]]. `UpdateFormat[EventFormat]` is therefore always one of these two,
    * never a mix.
    */
  sealed trait UpdateFormat[+F <: FilterType] extends Product with Serializable {
    def includeTransactions: Option[TransactionFormat[F]]
    def includeReassignments: Option[EventFormat[F]]
    def includeTopologyEvents: Option[TopologyFormat]
    def includeAcsCommitments: Option[SynchronizerId]
    def includeAcsChanges: Option[SynchronizerId]
  }

  final case class TemplatePartyUpdateFormat(
      includeTransactions: Option[TransactionFormat[TemplatePartyFilter]],
      includeReassignments: Option[EventFormat[TemplatePartyFilter]],
      includeTopologyEvents: Option[TopologyFormat],
      includeAcsCommitments: Option[SynchronizerId],
      includeAcsChanges: Option[SynchronizerId],
  ) extends UpdateFormat[TemplatePartyFilter]

  final case class ContractIdUpdateFormat(
      includeTransactions: Option[TransactionFormat[ContractIdFilter]],
      includeReassignments: Option[EventFormat[ContractIdFilter]],
      includeTopologyEvents: Option[TopologyFormat],
      includeAcsCommitments: Option[SynchronizerId],
      includeAcsChanges: Option[SynchronizerId],
  ) extends UpdateFormat[ContractIdFilter]

  final case class TopologyFormat(
      participantAuthorizationFormat: Option[ParticipantAuthorizationFormat],
      synchronizerParametersFormat: Boolean,
      // If set, only topology transactions for this synchronizer are included. If None, all
      // synchronizers are included.
      synchronizerId: Option[SynchronizerId],
  )

  // The list of parties for which the topology transactions should be sent. If None then all the parties that the
  // participant can read as are denoted (wildcard party).
  final case class ParticipantAuthorizationFormat(parties: Option[Set[Ref.Party]])

  final case class TransactionFormat[+F <: FilterType](
      eventFormat: EventFormat[F],
      transactionShape: TransactionShape,
  )

  sealed trait TransactionShape
  object TransactionShape {
    case object LedgerEffects extends TransactionShape
    case object AcsDelta extends TransactionShape

    def toProto(
        transactionShape: TransactionShape
    ): com.daml.ledger.api.v2.transaction_filter.TransactionShape =
      transactionShape match {
        case TransactionShape.LedgerEffects => TRANSACTION_SHAPE_LEDGER_EFFECTS
        case TransactionShape.AcsDelta => TRANSACTION_SHAPE_ACS_DELTA
      }
  }

  final case class EventFormat[+F <: FilterType](
      filter: F,
      verbose: Boolean,
  )

  sealed trait FilterType

  final case class TemplatePartyFilter(
      filtersByParty: immutable.Map[Ref.Party, CumulativeFilter],
      filtersForAnyParty: Option[CumulativeFilter],
  ) extends FilterType

  final case class ContractIdFilter(
      readAsParty: Option[Seq[Ref.Party]],
      contractIds: Set[Lf.ContractId],
      includeCreatedEventBlob: Boolean,
      includeInterfaceViews: Seq[Ref.NameTypeConRef],
  ) extends FilterType

  final case class InterfaceFilter(
      interfaceTypeRef: Ref.NameTypeConRef,
      includeView: Boolean,
      includeCreatedEventBlob: Boolean,
  )

  final case class TemplateFilter(
      templateTypeRef: Ref.NameTypeConRef,
      includeCreatedEventBlob: Boolean,
  )

  final case class TemplateWildcardFilter(
      includeCreatedEventBlob: Boolean
  )

  final case class CumulativeFilter(
      templateFilters: immutable.Set[TemplateFilter],
      interfaceFilters: immutable.Set[InterfaceFilter],
      templateWildcardFilter: Option[TemplateWildcardFilter],
  )

  object CumulativeFilter {
    def templateWildcardFilter(includeCreatedEventBlob: Boolean = false): CumulativeFilter =
      CumulativeFilter(
        templateFilters = Set.empty,
        interfaceFilters = Set.empty,
        templateWildcardFilter =
          Some(TemplateWildcardFilter(includeCreatedEventBlob = includeCreatedEventBlob)),
      )

  }

  final case class Commands(
      workflowId: Option[WorkflowId],
      userId: Ref.UserId,
      commandId: CommandId,
      submissionId: Option[SubmissionId],
      actAs: Set[Ref.Party],
      readAs: Set[Ref.Party],
      submittedAt: Timestamp,
      deduplicationPeriod: DeduplicationPeriod,
      commands: LfCommands,
      disclosedContracts: ImmArray[DisclosedContract],
      synchronizerId: Option[SynchronizerId],
      packagePreferenceSet: Set[Ref.PackageId] = Set.empty,
      // Used to indicate the package map against which package resolution was performed.
      packageMap: Map[Ref.PackageId, (Ref.PackageName, Ref.PackageVersion)] = Map.empty,
      prefetchKeys: Seq[ApiContractKey],
      tapsMaxPasses: Option[PositiveInt],
      accountId: Option[AccountId],
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[Commands] = Commands
  }

  object Commands extends PrettyPrintingCompanion[Commands] {
    override protected val pretty: Pretty[Commands] = {
      import com.digitalasset.canton.logging.pretty.PrettyInstances.*
      prettyOfClass(
        param("commandId", _.commandId.unwrap),
        paramIfDefined("submissionId", _.submissionId.map(_.unwrap)),
        param("userId", _.userId),
        param("actAs", _.actAs),
        paramIfNonEmpty("readAs", _.readAs),
        param("submittedAt", _.submittedAt),
        param("ledgerEffectiveTime", _.commands.ledgerEffectiveTime),
        param("deduplicationPeriod", _.deduplicationPeriod),
        paramIfDefined(
          "workflowId",
          c => c.workflowId.map(_.unwrap).filter(_ != c.commandId.unwrap),
        ),
        paramIfDefined("synchronizerId", _.synchronizerId),
        paramIfNonEmpty("prefetchKeys", _.prefetchKeys.map(_.toString.unquoted)),
        paramIfDefined("tapsMaxPasses", _.tapsMaxPasses.map(_.value)),
        paramIfDefined("accountId", _.accountId.map(_.unwrap.singleQuoted)),
        indicateOmittedFields,
      )
    }

    import Logging.*

    implicit val `Timestamp to LoggingValue`: ToLoggingValue[Timestamp] =
      ToLoggingValue.ToStringToLoggingValue

    implicit val `Commands to LoggingValue`: ToLoggingValue[Commands] = commands => {
      LoggingValue.Nested.fromEntries(
        "workflowId" -> commands.workflowId,
        "userId" -> commands.userId,
        "submissionId" -> commands.submissionId,
        "commandId" -> commands.commandId,
        "actAs" -> commands.actAs,
        "readAs" -> commands.readAs,
        "submittedAt" -> commands.submittedAt,
        "deduplicationPeriod" -> commands.deduplicationPeriod,
        "accountId" -> commands.accountId.map(_.unwrap),
      )
    }
  }

  final case class DisclosedContract(
      fatContractInstance: LfFatContractInst,
      synchronizerIdO: Option[SynchronizerId],
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[DisclosedContract] = DisclosedContract
  }

  object DisclosedContract extends PrettyPrintingCompanion[DisclosedContract] {
    override protected val pretty: Pretty[DisclosedContract] = {
      import com.digitalasset.canton.logging.pretty.PrettyInstances.*
      prettyOfClass(
        param("contractId", _.fatContractInstance.contractId),
        param("templateId", _.fatContractInstance.templateId),
        paramIfDefined("synchronizerId", _.synchronizerIdO),
        indicateOmittedFields,
      )
    }
  }

  // Wrapper used for ordering package ids by version
  final case class PackageReference(
      pkgId: LfPackageId,
      version: LfPackageVersion,
      packageName: LfPackageName,
  ) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[PackageReference] = PackageReference
  }

  object PackageReference extends PrettyPrintingCompanion[PackageReference] {
    override protected val pretty: Pretty[PackageReference] =
      prettyOfString(ref => show"pkg:${ref.packageName}:${ref.version}/${ref.pkgId}")

    implicit val packageReferenceOrdering: Ordering[PackageReference] =
      (x: PackageReference, y: PackageReference) =>
        if (x.packageName != y.packageName) {
          throw new RuntimeException(
            s"Cannot compare package-ids with different package names: $x and $y"
          )
        } else
          Ordering[(LfPackageVersion, LfPackageId)]
            .compare(x.version -> x.pkgId, y.version -> y.pkgId)

    implicit class PackageReferenceOps(val pkgId: LfPackageId) extends AnyVal {
      def toPackageReference(
          packageIdVersionMap: Map[Ref.PackageId, (Ref.PackageName, Ref.PackageVersion)]
      ): Option[PackageReference] =
        packageIdVersionMap.get(pkgId).map { case (packageName, packageVersion) =>
          PackageReference(pkgId, packageVersion, packageName)
        }

      def unsafeToPackageReference(
          packageIdVersionMap: Map[Ref.PackageId, (Ref.PackageName, Ref.PackageVersion)]
      ): PackageReference =
        toPackageReference(packageIdVersionMap).getOrElse {
          throw new NoSuchElementException(
            s"Package id $pkgId not found in packageIdVersionMap"
          )
        }
    }
  }

  object Logging {
    implicit val `WorkflowId to LoggingValue`: ToLoggingValue[WorkflowId] =
      value => value.unwrap
    implicit val `CommandId to LoggingValue`: ToLoggingValue[CommandId] =
      value => value.unwrap
    implicit val `UpdateId to LoggingValue`: ToLoggingValue[UpdateId] =
      value => value.unwrap
    implicit val `ParticipantId to LoggingValue`: ToLoggingValue[ParticipantId] =
      value => value.unwrap
    implicit val `SubmissionId to LoggingValue`: ToLoggingValue[SubmissionId] =
      value => value.unwrap
  }

  final case class ListVettedPackagesOpts(
      packageFilter: Option[PackageMetadataFilter],
      topologyStateFilter: Option[TopologyStateFilter],
      pageToken: PageToken,
      pageSize: PositiveInt,
  ) {
    def toPackagePredicate(metadata: PackageMetadata): Ref.PackageId => Boolean = {
      (pkgId: Ref.PackageId) =>
        packageFilter.forall(_.toPredicate(metadata)(pkgId))
    }

    def synchronizers: Option[NonEmpty[Set[SynchronizerId]]] =
      topologyStateFilter
        .flatMap(filter => NonEmpty.from(filter.synchronizerIds.toSet))

    def participants: Set[TopoParticipantId] =
      topologyStateFilter.map(_.participantIds.toSet).getOrElse(Set.empty)
  }

  sealed trait PageToken {
    def encode: String

    // Given a list of synchronizers, filter them down to synchronizers that
    // exceed this page token, then sort by the lowest synchronizer ID. Return the
    // participant ID that serves as a exclusive lower bound for this
    // synchronizer.
    def sortAndFilterSynchronizers(
        synchronizerIds: Set[SynchronizerId],
        participantIds: Set[TopoParticipantId],
    ): Seq[(SynchronizerId, Option[TopoParticipantId], Option[NonEmpty[Set[TopoParticipantId]]])] =
      synchronizerIds.toSeq
        .flatMap((syncId: SynchronizerId) =>
          for {
            exclusiveBound <- getParticipantBound(syncId)
            participantsFilter <-
              if (participantIds.isEmpty)
                Some(None)
              else
                NonEmpty
                  .from(
                    participantIds
                      .filter(PageToken.exceedsParticipantBound(exclusiveBound, _))
                  )
                  .map(Some(_))
          } yield (syncId, exclusiveBound, participantsFilter)
        )
        .sortBy(_._1)(SynchronizerId.orderingIdentifierThenNamespace)

    // Get the participant bound for a synchronizer ID.
    // None => synchronizer is too low, no participants would exceed the page token
    // Some(None) => any participant would exceed the page token
    // Some(Some(id)) => only participants strictly greater than `id` would exceed the page token
    def getParticipantBound(synchronizerId: SynchronizerId): Option[Option[TopoParticipantId]]
  }

  final case class BoundedPageToken(
      synchronizerBound: SynchronizerId,
      participantBound: TopoParticipantId,
  ) extends PageToken {
    override def encode: String = {
      val bytes = Base64.getUrlEncoder.encode(
        ListVettedPackagesPageTokenPayload(
          synchronizerId = synchronizerBound.uid.toProtoPrimitive,
          participantId = participantBound.uid.toProtoPrimitive,
        ).toByteArray
      )
      new String(bytes, StandardCharsets.UTF_8)
    }

    override def getParticipantBound(
        synchronizerId: SynchronizerId
    ): Option[Option[TopoParticipantId]] = {
      val syncOrder = SynchronizerId.orderingIdentifierThenNamespace
      if (syncOrder.gt(synchronizerId, synchronizerBound)) Some(None)
      else if (syncOrder.equiv(synchronizerId, synchronizerBound)) Some(Some(participantBound))
      else None
    }
  }

  final case object InitialPageToken extends PageToken {
    override def encode: String = ""
    override def getParticipantBound(
        synchronizerId: SynchronizerId
    ): Option[Option[TopoParticipantId]] =
      Some(None)
  }

  object PageToken {
    implicit val orderingVettedPackages: Ordering[VettedPackages] =
      SynchronizerId.orderingIdentifierThenNamespace
        .on[VettedPackages](_.synchronizerId)
        .orElse(TopoParticipantId.orderingIdentifierThenNamespace.on(_.participantId))

    def exceedsParticipantBound(bound: Option[TopoParticipantId], id: TopoParticipantId) =
      bound match {
        case None => true
        case Some(bound) => TopoParticipantId.orderingIdentifierThenNamespace.gt(id, bound)
      }

    def invalidPageToken(suffix: String): ValueConversionError =
      ValueConversionError(
        error = s"Invalid page token for ListVettedPackagesRequest: $suffix",
        field = "page_token",
      )

    def decode(rawUnvalidated: String): ParsingResult[PageToken] =
      if (rawUnvalidated.isEmpty) {
        Right(InitialPageToken)
      } else {
        for {
          raw <- String1000
            .create(rawUnvalidated)
            .leftMap(_ => invalidPageToken(s"Longer than ${String1000.maxLength} characters"))
          bytes = raw.unwrap.getBytes(StandardCharsets.UTF_8)
          decodedBytes <- Try[Array[Byte]](Base64.getUrlDecoder.decode(bytes)).toEither.left
            .map(_ => invalidPageToken("Failed base64 decoding"))

          tokenPayload <- Try[ListVettedPackagesPageTokenPayload] {
            ListVettedPackagesPageTokenPayload.parseFrom(decodedBytes)
          }.toEither.left
            .map(_ => invalidPageToken("Failed proto decoding"))

          synchronizerId <-
            UniqueIdentifier
              .fromProtoPrimitive(tokenPayload.synchronizerId, "page_token")
              .leftMap(uniqueIdentifierErr =>
                invalidPageToken(
                  s"Couldn't extract token's synchronizer ID: ${uniqueIdentifierErr.message}"
                )
              )
          participantId <-
            UniqueIdentifier
              .fromProtoPrimitive(tokenPayload.participantId, "page_token")
              .leftMap(uniqueIdentifierErr =>
                invalidPageToken(
                  s"Couldn't extract token's participant ID: ${uniqueIdentifierErr.message}"
                )
              )
        } yield BoundedPageToken(
          synchronizerBound = SynchronizerId(synchronizerId),
          participantBound = TopoParticipantId(participantId),
        )
      }
  }

  object ListVettedPackagesOpts {
    def fromProto(
        req: package_service.ListVettedPackagesRequest,
        serverPageSize: PositiveInt,
    ): ParsingResult[ListVettedPackagesOpts] =
      for {
        packageMetadataFilter <- req.packageMetadataFilter.traverse(PackageMetadataFilter.fromProto)
        topologyStateFilter <- req.topologyStateFilter.traverse(TopologyStateFilter.fromProto)
        pageToken <- PageToken.decode(req.pageToken)
        requestPageSize <- ProtoConverter.parseNonNegativeInt("page_size", req.pageSize)
        _ <- EitherUtil.condUnit(
          requestPageSize.value <= serverPageSize.value,
          InvariantViolation(
            "page_size",
            s"Page size must not exceed the server's maximum of $serverPageSize",
          ),
        )
        pageSize =
          if (requestPageSize.value == 0)
            serverPageSize
          else
            PositiveInt.tryCreate(requestPageSize.value)
      } yield ListVettedPackagesOpts(
        packageMetadataFilter,
        topologyStateFilter,
        pageToken,
        pageSize,
      )
  }

  final case class PackageMetadataFilter(
      packageIds: Seq[Ref.PackageId],
      packageNamePrefixes: Seq[Option[Ref.PackageName]],
  ) {
    def toProtoLAPI: package_service.PackageMetadataFilter =
      package_service.PackageMetadataFilter(
        packageIds.map(_.toString),
        packageNamePrefixes.map(_.fold("")(identity)),
      )

    def toPredicate(metadata: PackageMetadata): Ref.PackageId => Boolean = {
      lazy val noFilters = packageIds.isEmpty && packageNamePrefixes.isEmpty
      lazy val allPackageIds = packageIds.toSet
      lazy val allNames = (for {
        name <- metadata.packageNameMap.keys
        if packageNamePrefixes.exists(_.forall(name.toString.startsWith))
      } yield name).toSet

      { (targetPkgId: Ref.PackageId) =>
        lazy val matchesPkgId = allPackageIds.contains(targetPkgId)
        lazy val matchesName = metadata.packageIdVersionMap.get(targetPkgId) match {
          case Some((name, _)) => allNames.contains(name)
          case None => false // package ID is not known on this participant
        }
        noFilters || matchesPkgId || matchesName
      }
    }
  }

  object PackageMetadataFilter {
    def fromProto(
        filter: package_service.PackageMetadataFilter
    ): ParsingResult[PackageMetadataFilter] =
      for {
        packageIds <- filter.packageIds.traverse(
          Ref.PackageId.fromString(_).leftMap(ValueConversionError("package_ids", _))
        )
        packageNamePrefixes <- filter.packageNamePrefixes.traverse(prefix =>
          Option
            .when(prefix.nonEmpty)(prefix)
            .traverse(
              Ref.PackageName
                .fromString(_)
                .leftMap(ValueConversionError("package_name_prefixes", _))
            )
        )
      } yield PackageMetadataFilter(packageIds, packageNamePrefixes)

  }

  final case class TopologyStateFilter(
      participantIds: Seq[TopoParticipantId],
      synchronizerIds: Seq[SynchronizerId],
  ) {
    def toProtoLAPI: package_service.TopologyStateFilter =
      package_service.TopologyStateFilter(
        participantIds.map(_.uid.toString),
        synchronizerIds.map(_.uid.toString),
      )
  }

  object TopologyStateFilter {
    def fromProto(
        filter: package_service.TopologyStateFilter
    ): ParsingResult[TopologyStateFilter] =
      for {
        synchronizerIds <- filter.synchronizerIds.traverse(
          UniqueIdentifier
            .fromProtoPrimitive(_, "synchronizer_ids")
            .map(SynchronizerId(_))
        )
        participantIds <- filter.participantIds.traverse(
          UniqueIdentifier
            .fromProtoPrimitive(_, "participant_ids")
            .map(TopoParticipantId(_))
        )
      } yield TopologyStateFilter(
        participantIds = participantIds,
        synchronizerIds = synchronizerIds,
      )
  }

  /** Flags to force updating the vetting topology state on potentially unsafe operations.
    *
    * @param forceVetIncompatibleUpgrade
    *   Allow vetting a package that is upgrade-incompatible with other vetted packages
    * @param forceUnvettedDependencies
    *   Allow vetting a package without vetting one or more of its dependencies
    */
  final case class UpdateVettedPackagesForceFlags(
      forceVetIncompatibleUpgrade: Boolean = false,
      forceUnvettedDependencies: Boolean = false,
  ) {
    def toForceFlags =
      ForceFlags(
        Set(ForceFlag.AllowVetIncompatibleUpgrades)
          .filter(_ => forceVetIncompatibleUpgrade) ++
          Set(ForceFlag.AllowUnvettedDependencies)
            .filter(_ => forceUnvettedDependencies)
      )
  }

  object UpdateVettedPackagesForceFlags {
    def fromProto(
        forceFlags: Seq[package_management_service.UpdateVettedPackagesForceFlag]
    ): ParsingResult[UpdateVettedPackagesForceFlags] =
      Right(
        UpdateVettedPackagesForceFlags(
          forceVetIncompatibleUpgrade =
            forceFlags.exists(_.isUpdateVettedPackagesForceFlagAllowVetIncompatibleUpgrades),
          forceUnvettedDependencies =
            forceFlags.exists(_.isUpdateVettedPackagesForceFlagAllowUnvettedDependencies),
        )
      )

  }

  final case class UpdateVettedPackagesOpts(
      changes: Seq[VettedPackagesChange],
      dryRun: Boolean,
      synchronizerIdO: Option[SynchronizerId],
      expectedTopologySerial: Option[PriorTopologySerial],
      forceFlags: UpdateVettedPackagesForceFlags,
  ) {
    def toTargetStates: Seq[SinglePackageTargetVetting[VettedPackagesRef]] =
      for {
        change <- changes
        ref <- change.packages
      } yield change match {
        case v: VettedPackagesChange.Vet =>
          SinglePackageTargetVetting(ref, Some((v.newValidFromInclusive, v.newValidUntilExclusive)))
        case v: VettedPackagesChange.Unvet => SinglePackageTargetVetting(ref, None)
      }
  }

  object UpdateVettedPackagesOpts {
    def fromProto(
        req: package_management_service.UpdateVettedPackagesRequest
    ): ParsingResult[UpdateVettedPackagesOpts] = for {
      vettingChanges <- req.changes
        .traverse(VettedPackagesChange.fromProto)
      synchronizerIdO <- OptionUtil
        .emptyStringAsNone(req.synchronizerId)
        .traverse(SynchronizerId.fromProtoPrimitive(_, "synchronizer_id"))
      expectedTopologySerial <- req.expectedTopologySerial
        .flatTraverse(PriorTopologySerial.fromProto("expected_topology_serial", _))
      forceFlags <- UpdateVettedPackagesForceFlags.fromProto(req.updateVettedPackagesForceFlags)
    } yield UpdateVettedPackagesOpts(
      vettingChanges,
      req.dryRun,
      synchronizerIdO,
      expectedTopologySerial,
      forceFlags,
    )
  }

  sealed trait VettedPackagesChange {
    def packages: Seq[VettedPackagesRef]
  }

  object VettedPackagesChange {
    final case class Vet(
        packages: Seq[VettedPackagesRef],
        newValidFromInclusive: Option[CantonTimestamp],
        newValidUntilExclusive: Option[CantonTimestamp],
    ) extends VettedPackagesChange

    object Vet {
      def fromProto(
          change: package_management_service.VettedPackagesChange.Vet
      ): ParsingResult[Vet] =
        for {
          packages <- change.packages.traverse(VettedPackagesRef.fromProto)
          newValidFromInclusive <- change.newValidFromInclusive.traverse(
            CantonTimestamp.fromProtoTimestamp
          )
          newValidUntilExclusive <- change.newValidUntilExclusive.traverse(
            CantonTimestamp.fromProtoTimestamp
          )
        } yield Vet(packages, newValidFromInclusive, newValidUntilExclusive)
    }

    final case class Unvet(
        packages: Seq[VettedPackagesRef]
    ) extends VettedPackagesChange

    object Unvet {
      def fromProto(
          change: package_management_service.VettedPackagesChange.Unvet
      ): ParsingResult[Unvet] =
        change.packages
          .traverse(VettedPackagesRef.fromProto)
          .map(Unvet(_))
    }

    def fromProto(
        change: package_management_service.VettedPackagesChange
    ): ParsingResult[VettedPackagesChange] =
      change.operation match {
        case package_management_service.VettedPackagesChange.Operation.Vet(vet) =>
          Vet.fromProto(vet)
        case package_management_service.VettedPackagesChange.Operation.Unvet(unvet) =>
          Unvet.fromProto(unvet)
        case package_management_service.VettedPackagesChange.Operation.Empty =>
          Left(FieldNotSet("operation"))
      }
  }

  trait UploadDarVettingChange {
    def toProto: package_management_service.UploadDarFileRequest.VettingChange
  }
  object VetAllPackages extends UploadDarVettingChange {
    override def toProto =
      package_management_service.UploadDarFileRequest.VettingChange.VETTING_CHANGE_VET_ALL_PACKAGES
  }
  object DontVetAnyPackages extends UploadDarVettingChange {
    override def toProto =
      package_management_service.UploadDarFileRequest.VettingChange.VETTING_CHANGE_DONT_VET_ANY_PACKAGES
  }

  object UploadDarVettingChange {

    implicit val eqUploadDarVettingChange: Eq[UploadDarVettingChange] = Eq.fromUniversalEquals

    val default: UploadDarVettingChange = VetAllPackages

    def fromProto(
        fieldName: String,
        change: Option[package_management_service.UploadDarFileRequest.VettingChange],
    ): ParsingResult[UploadDarVettingChange] =
      change.map(fromProto(fieldName, _)).getOrElse(Right(VetAllPackages))

    def fromProto(
        fieldName: String,
        change: package_management_service.UploadDarFileRequest.VettingChange,
    ): ParsingResult[UploadDarVettingChange] =
      change match {
        case package_management_service.UploadDarFileRequest.VettingChange.VETTING_CHANGE_UNSPECIFIED =>
          Right(default)

        case package_management_service.UploadDarFileRequest.VettingChange.VETTING_CHANGE_VET_ALL_PACKAGES =>
          Right(VetAllPackages)
        case package_management_service.UploadDarFileRequest.VettingChange.VETTING_CHANGE_DONT_VET_ANY_PACKAGES =>
          Right(DontVetAnyPackages)
        case package_management_service.UploadDarFileRequest.VettingChange
              .Unrecognized(unrecognizedValue) =>
          Left(UnrecognizedEnum(fieldName, unrecognizedValue))
      }
  }

  /** Generic reference to one or more vetted packages. */
  sealed trait VettedPackagesRef extends PrettyPrintingFromCompanion {
    def toProtoLAPI: package_management_service.VettedPackagesRef
    def findMatchingPackages(
        metadata: PackageMetadata
    ): Either[String, NonEmpty[Set[Ref.PackageId]]]
  }

  object VettedPackagesRef {
    final case class Id(
        id: Ref.PackageId
    ) extends VettedPackagesRef {
      def toProtoLAPI: package_management_service.VettedPackagesRef =
        package_management_service.VettedPackagesRef(id.toString, "", "")

      def findMatchingPackages(
          metadata: PackageMetadata
      ): Either[String, NonEmpty[Set[Ref.PackageId]]] =
        if (!metadata.packageIdVersionMap.contains(id)) {
          Left(s"No packages with package ID $id")
        } else {
          Right(NonEmpty(Set, id))
        }

      override def prettyCompanion: PrettyPrintingCompanion[Id] = Id
    }

    object Id extends PrettyPrintingCompanion[Id] {
      override protected val pretty: Pretty[Id] =
        prettyOfString(id => s"package-id: ${id.id.singleQuoted}")
    }

    /** A package reference for packages with package-name `name` and version `version` known to the
      * participant to which the request is addressed.
      */
    final case class NameAndVersion(
        name: Ref.PackageName,
        version: Ref.PackageVersion,
    ) extends VettedPackagesRef {
      def toProtoLAPI: package_management_service.VettedPackagesRef =
        package_management_service.VettedPackagesRef(
          "",
          name.toString,
          version.toString,
        )

      def findMatchingPackages(
          metadata: PackageMetadata
      ): Either[String, NonEmpty[Set[Ref.PackageId]]] =
        metadata.packageNameMap.get(name) match {
          case None => Left(s"Name $name did not match any packages.")
          case Some(packageResolution) =>
            val matchingIds: Set[Ref.PackageId] =
              packageResolution.allPackageIdsForName.toSet
                .filter { matchingId =>
                  val (_, matchingVersion) = metadata.packageIdVersionMap.getOrElse(
                    matchingId,
                    sys.error(
                      s"Unexpectedly missing package ID $matchingId from the package ID version map."
                    ),
                  )
                  version == matchingVersion
                }
            NonEmpty.from(matchingIds) match {
              case None => Left(s"No packages with name $name have version $version.")
              case Some(ne) => Right(ne)
            }
        }

      override def prettyCompanion: PrettyPrintingCompanion[NameAndVersion] = NameAndVersion
    }

    object NameAndVersion extends PrettyPrintingCompanion[NameAndVersion] {
      override protected val pretty: Pretty[NameAndVersion] = prettyOfClass(
        param("name", _.name),
        param("version", _.version),
      )
    }

    final case class All(
        id: Ref.PackageId,
        name: Ref.PackageName,
        version: Ref.PackageVersion,
    ) extends VettedPackagesRef {
      def toProtoLAPI: package_management_service.VettedPackagesRef =
        package_management_service.VettedPackagesRef(
          id.toString,
          name.toString,
          version.toString,
        )

      def findMatchingPackages(
          metadata: PackageMetadata
      ): Either[String, NonEmpty[Set[Ref.PackageId]]] =
        metadata.packageIdVersionMap.get(id) match {
          case None => Left(s"No packages with package ID $id")
          case Some((matchingName, matchingVersion)) =>
            if (name == matchingName && version == matchingVersion) {
              Right(NonEmpty(Set, id))
            } else {
              Left(
                s"Package with package ID $id has name $matchingName and version $matchingVersion, but filter specifies name $name and version $version"
              )
            }
        }

      override def prettyCompanion: PrettyPrintingCompanion[All] = All
    }

    object All extends PrettyPrintingCompanion[All] {
      override protected val pretty: Pretty[All] =
        prettyOfClass(
          param("id", _.id),
          param("name", _.name),
          param("version", _.version),
        )
    }

    /** Package reference identifying all packages with package-name `name` known to the participant
      * to which the request is addressed.
      */
    final case class Name(
        name: Ref.PackageName
    ) extends VettedPackagesRef {
      def toProtoLAPI: package_management_service.VettedPackagesRef =
        package_management_service.VettedPackagesRef("", name.toString, "")

      def findMatchingPackages(
          metadata: PackageMetadata
      ): Either[String, NonEmpty[Set[Ref.PackageId]]] =
        metadata.packageNameMap.get(name) match {
          case None => Left(s"No packages with name $name")
          case Some(packageResolution) => Right(packageResolution.allPackageIdsForName)
        }

      override def prettyCompanion: PrettyPrintingCompanion[Name] = Name
    }

    object Name extends PrettyPrintingCompanion[Name] {
      override protected val pretty: Pretty[Name] =
        prettyOfString(name => s"package-name: ${name.name.singleQuoted}")
    }

    private def parseWith[A](
        name: String,
        value: String,
        f: String => Either[String, A],
    ): ParsingResult[Option[A]] =
      Some(value)
        .filter(_.nonEmpty)
        .traverse(f)
        .leftMap(ValueConversionError(name, _))

    private def process(
        mbPackageId: Option[Ref.PackageId],
        mbPackageName: Option[Ref.PackageName],
        mbPackageVersion: Option[Ref.PackageVersion],
    ): ParsingResult[VettedPackagesRef] =
      (mbPackageId, mbPackageName, mbPackageVersion) match {
        case (Some(id), Some(name), Some(version)) => Right(All(id, name, version))
        case (None, Some(name), Some(version)) => Right(NameAndVersion(name, version))
        case (Some(id), None, None) => Right(Id(id))
        case (None, Some(name), None) => Right(Name(name))
        case _ =>
          Left(
            InvariantViolation(
              "package_name",
              "Either package_id must be set, or package_name and package_version must be set, or all three must be set.",
            )
          )
      }

    def fromProto(
        raw: package_management_service.VettedPackagesRef
    ): ParsingResult[VettedPackagesRef] =
      for {
        mbPackageId <- parseWith("package_id", raw.packageId, Ref.PackageId.fromString)
        mbPackageName <- parseWith("package_name", raw.packageName, Ref.PackageName.fromString)
        mbPackageVersion <- parseWith(
          "package_version",
          raw.packageVersion,
          Ref.PackageVersion.fromString,
        )
        result <- process(mbPackageId, mbPackageName, mbPackageVersion)
      } yield result
  }

  final case class SinglePackageTargetVetting[R](
      ref: R,
      bounds: Option[(Option[CantonTimestamp], Option[CantonTimestamp])],
  ) {
    def isVetting: Boolean = !isUnvetting
    def isUnvetting: Boolean = bounds.isEmpty
  }

  sealed trait VettedPackages {
    def participantId: TopoParticipantId
    def synchronizerId: SynchronizerId
    def toBoundedPageToken: BoundedPageToken = BoundedPageToken(synchronizerId, participantId)
  }

  final case class VettedPackagesPage[+A](
      results: Seq[A],
      nextPageToken: Option[BoundedPageToken],
  ) {
    def mapResults[B](f: Seq[A] => Seq[B]): VettedPackagesPage[B] =
      VettedPackagesPage(f(results), nextPageToken)
  }

  final case class ParticipantVettedPackages(
      packages: Seq[VettedPackage],
      participantId: TopoParticipantId,
      synchronizerId: SynchronizerId,
      serial: PositiveInt,
  ) extends VettedPackages

  final case class EnrichedVettedPackages(
      packages: Seq[EnrichedVettedPackage],
      participantId: TopoParticipantId,
      synchronizerId: SynchronizerId,
      serial: PositiveInt,
  ) extends VettedPackages {
    def toProtoLAPI: package_reference.VettedPackages =
      package_reference.VettedPackages(
        packages = packages.map(_.toProtoLAPI),
        participantId = participantId.uid.toProtoPrimitive,
        synchronizerId = synchronizerId.toProtoPrimitive,
        topologySerial = serial.value,
      )
  }

  final case class EnrichedVettedPackage(
      vetted: VettedPackage,
      name: Option[Ref.PackageName],
      version: Option[Ref.PackageVersion],
  ) {
    def toProtoLAPI: package_reference.VettedPackage = package_reference.VettedPackage(
      vetted.packageId,
      validFromInclusive = vetted.validFromInclusive.map(_.toProtoTimestamp),
      validUntilExclusive = vetted.validUntilExclusive.map(_.toProtoTimestamp),
      packageName = name.map(_.toString).getOrElse(""),
      packageVersion = version.map(_.toString).getOrElse(""),
    )
  }

  sealed trait PriorTopologySerial

  object PriorTopologySerial {
    def fromProto(
        field: String,
        proto: package_reference.PriorTopologySerial,
    ): ParsingResult[Option[PriorTopologySerial]] =
      proto.serial match {
        case package_reference.PriorTopologySerial.Serial.Empty => Right(None)
        case package_reference.PriorTopologySerial.Serial.NoPrior(_) =>
          Right(Some(PriorTopologySerialNone))
        case package_reference.PriorTopologySerial.Serial.Prior(serial) =>
          ProtoConverter
            .parsePositiveInt(field, serial)
            .map(serial => Some(PriorTopologySerialExists(serial)))
      }
  }

  final case class PriorTopologySerialExists(serial: PositiveInt) extends PriorTopologySerial

  case object PriorTopologySerialNone extends PriorTopologySerial
}
