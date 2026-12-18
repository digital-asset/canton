// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.topology.transaction.checks

import cats.data.EitherT
import cats.instances.order.*
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{EncryptionPublicKey, KeyPurpose, SigningPublicKey}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParameters,
  OnboardingRestriction,
  StaticSynchronizerParameters,
}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.cache.TopologyStateLookup
import com.digitalasset.canton.topology.processing.EffectiveTime
import com.digitalasset.canton.topology.store.*
import com.digitalasset.canton.topology.store.TopologyTransactionRejection.RequiredMapping.{
  LsuSequencerSuccessorInvalidSuccessorPsid,
  NamespaceDelegationLimitExceeded,
  NoLsuAnnounced,
}
import com.digitalasset.canton.topology.store.TopologyTransactionRejection.{
  RequiredMapping,
  RequiredMapping as RequiredMappingRejection,
}
import com.digitalasset.canton.topology.transaction.*
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.TopologyChangeOp.Remove
import com.digitalasset.canton.topology.transaction.TopologyMapping.Code
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, ErrorUtil, LoggerUtil, MonadUtil}
import com.digitalasset.canton.validation.ValidationParam
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting

import scala.concurrent.ExecutionContext
import scala.math.Ordering.Implicits.*

object TopologyMappingChecks {

  class All(fst: TopologyMappingChecks, rest: TopologyMappingChecks*)(implicit
      executionContext: ExecutionContext
  ) extends TopologyMappingChecks {
    private val all = (fst +: rest).toList
    override def checkTransaction(
        effective: EffectiveTime,
        toValidate: GenericSignedTopologyTransaction,
        inStore: Option[GenericSignedTopologyTransaction],
        relaxChecksForBackwardsCompatibility: Boolean,
    )(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      MonadUtil.sequentialTraverse_(all)(
        _.checkTransaction(
          effective,
          toValidate,
          inStore,
          relaxChecksForBackwardsCompatibility,
        )
      )
  }

  private[checks] final case class HostingStateMove(
      participantId: ParticipantId,
      from: HostingParticipant.HostingState,
      to: HostingParticipant.HostingState,
  ) {
    def describe: String = s"$participantId: $from -> $to"
  }

  /** The participants whose hosting state moves backward in the order Nominated < Freezing <
    * Onboarding < Active. Skipping states is a forward move; a restart is a removal followed by a
    * new nomination.
    */
  private[checks] def backwardHostingStateMoves(
      toValidate: PartyToParticipant,
      inStore: Option[PartyToParticipant],
  ): Seq[HostingStateMove] = {
    val previousStates = inStore.toList
      .flatMap(_.participants)
      .map(p => p.participantId -> p.state)
      .toMap
    toValidate.participants.flatMap(p =>
      previousStates
        .get(p.participantId)
        .filter(_ > p.state)
        .map(HostingStateMove(p.participantId, _, p.state))
    )
  }

  private[checks] def rejectHostingStateMoves(
      partyId: PartyId,
      moves: Seq[HostingStateMove],
  ): Either[TopologyTransactionRejection, Unit] =
    Either.cond(
      moves.isEmpty,
      (),
      RequiredMappingRejection.InvalidTopologyMapping(
        s"Invalid hosting state transitions for party $partyId: " +
          moves.map(_.describe).mkString(", ")
      ),
    )

}

trait TopologyMappingChecks {

  /** Run mapping-specific semantic checks on a proposed topology mapping.
    *
    * @param effective
    *   The time at which the transaction's changes are intended to take effect.
    * @param toValidate
    *   The new signed topology transaction being proposed for the state.
    * @param inStore
    *   The currently active transaction for the same mapping (unique key), if any.
    * @param relaxChecksForBackwardsCompatibility
    *   Whether to bypass strict validation for legacy or compatibility reasons.
    * @return
    *   EitherT wrapping a `TopologyTransactionRejection` if validation fails, or Unit if
    *   successful.
    */

  def checkTransaction(
      effective: EffectiveTime,
      toValidate: GenericSignedTopologyTransaction,
      inStore: Option[GenericSignedTopologyTransaction],
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit]
}

object NoopTopologyMappingChecks extends TopologyMappingChecks {
  override def checkTransaction(
      effective: EffectiveTime,
      toValidate: GenericSignedTopologyTransaction,
      inStore: Option[GenericSignedTopologyTransaction],
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    EitherTUtil.unitUS
}

abstract class TopologyMappingChecksWithStateLookup(
    stateLookups: TopologyStateLookup,
    val loggerFactory: NamedLoggerFactory,
)(implicit
    executionContext: ExecutionContext
) extends TopologyMappingChecks
    with NamedLogging {

  @VisibleForTesting
  private[transaction] def loadFromStoreByNamespace(
      effective: EffectiveTime,
      codes: Set[Code],
      filterNamespace: NonEmpty[Seq[Namespace]],
      op: TopologyChangeOp = TopologyChangeOp.Replace,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Seq[
    GenericSignedTopologyTransaction
  ]] =
    EitherT.right(
      stateLookups
        .lookupForNamespaces(
          asOf = effective,
          asOfInclusive = true, //  note is true because the cache includes the "pending" updates
          filterNamespace,
          codes,
          op = op,
          warnIfUncached = true,
        )
        .map(_.toSeq.flatMap { case (_, tx) => tx.map(_.transaction) })
    )

  @VisibleForTesting
  private[transaction] def loadFromStoreByUid(
      effective: EffectiveTime,
      codes: Set[Code],
      filterUid: NonEmpty[Seq[UniqueIdentifier]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Seq[
    SignedTopologyTransaction[TopologyChangeOp.Replace, TopologyMapping]
  ]] = EitherT.right(
    stateLookups
      .lookupForUids(
        asOf = effective,
        asOfInclusive = true,
        filterUid,
        codes,
        warnIfUncached = true,
      )
      .map(_.toSeq.flatMap { case (_, tx) =>
        tx.flatMap(_.transaction.selectOp[TopologyChangeOp.Replace].toList)
      })
  )
}

/** Topology mapping checks which verify invariants on the topology state
  *
  * The following checks must be passed by every transaction which is added to the topology state.
  *
  * @param parameters
  *   verify state against static domain parameters (if they are known). we use this to ensure that
  *   the signing key specs are correct on a synchronizer.
  */
class RequiredTopologyMappingChecks private (
    parameters: Option[StaticSynchronizerParameters],
    protocolVersion: ProtocolVersion,
    stateLookup: TopologyStateLookup,
    loggerFactory: NamedLoggerFactory,
    namespaceDelegationLimit: ValidationParam[PositiveInt],
)(implicit
    executionContext: ExecutionContext
) extends TopologyMappingChecksWithStateLookup(stateLookup, loggerFactory) {

  /** Verifies topology invariants and mapping-specific semantic rules.
    *
    *   - Validates REPLACE/REMOVE semantics and prevents the removal of critical synchronizer
    *     parameters.
    *
    *   - Enforces topology freeze and validates LSU announcement consistency.
    *
    *   - Enforces onboarding restrictions, prevents participant rejoins, and validates
    *     administrative party allocations.
    *
    *   - Ensures members have valid certificates and keys matching synchronizer specs; prevents key
    *     revocation for active nodes.
    *
    *   - Prevents collisions between regular and decentralized namespaces and validates owner-based
    *     derivation for the latter.
    */
  def checkTransaction(
      effective: EffectiveTime,
      toValidate: GenericSignedTopologyTransaction,
      inStore: Option[GenericSignedTopologyTransaction],
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    inStore.foreach { stored =>
      if (stored.mapping.code =!= toValidate.mapping.code) {
        val msg =
          s"Validating topology transaction's code ${toValidate.mapping.code} differs from in-store transaction's code ${stored.mapping.code}"
        if (protocolVersion > ProtocolVersion.v37) ErrorUtil.invalidArgument(msg)
        else logger.error(msg)
      }
    }

    // Allow removal of root certificates even without prior existing positive transaction
    // This makes it possible to block a namespace from being used in an authorizing position in any topology mapping.
    lazy val isRootCertificateRemoval =
      toValidate.select[Remove, NamespaceDelegation].exists(NamespaceDelegation.isRootCertificate)
    val checkFirstIsNotRemove = EitherTUtil
      .condUnitET[FutureUnlessShutdown](
        isRootCertificateRemoval || !(toValidate.operation === TopologyChangeOp.Remove && inStore.isEmpty),
        RequiredMappingRejection.NoCorrespondingActiveTxToRevoke(toValidate.mapping),
      )
    val checkReplaceIsNotMaxSerial = EitherTUtil.condUnitET[FutureUnlessShutdown](
      toValidate.operation === TopologyChangeOp.Remove ||
        (toValidate.operation === TopologyChangeOp.Replace && toValidate.serial < PositiveInt.MaxValue),
      RequiredMappingRejection.InvalidTopologyMapping(
        s"The serial for a REPLACE must be less than ${PositiveInt.MaxValue}."
      ),
    )

    def mappingMismatch(expected: TopologyMapping): Boolean = (toValidate.mapping, expected) match {
      // When removing the synchronizer trust certificate, no need to mandate that the removal mapping has the same
      // feature flags.
      case (
            removeCertificate: SynchronizerTrustCertificate,
            inStoreCertificate: SynchronizerTrustCertificate,
          ) =>
        removeCertificate.uniqueKey =!= inStoreCertificate.uniqueKey
      case _ =>
        toValidate.mapping =!= expected
    }

    val checkRemoveDoesNotChangeMapping = EitherT.fromEither[FutureUnlessShutdown](
      inStore
        .collect {
          case expected
              if toValidate.operation === TopologyChangeOp.Remove && mappingMismatch(
                expected.mapping
              ) =>
            RequiredMappingRejection
              .RemoveMustNotChangeMapping(toValidate.mapping, expected.mapping)
        }
        .toLeft(())
    )

    def checkOpt = if (
      protocolVersion <= ProtocolVersion.v37 &&
      inStore.exists(_.mapping.code =!= toValidate.mapping.code)
    ) None
    else
      toValidate.mapping.code match {
        case Code.SynchronizerTrustCertificate =>
          toValidate
            .select[TopologyChangeOp.Replace, SynchronizerTrustCertificate]
            .map(
              checkSynchronizerTrustCertificateReplace(
                effective,
                _,
                inStore.flatMap(_.selectMapping[SynchronizerTrustCertificate]),
              )
            )

        case Code.PartyToParticipant =>
          toValidate
            .select[TopologyChangeOp.Replace, PartyToParticipant]
            .map(
              checkPartyToParticipant(
                effective,
                _,
                inStore.flatMap(_.select[TopologyChangeOp.Replace, PartyToParticipant]),
              )
            )

        case Code.OwnerToKeyMapping =>
          val checkReplace = toValidate
            .select[TopologyChangeOp.Replace, OwnerToKeyMapping]
            .map(
              checkOwnerToKeyMappingReplace(
                _,
                inStore.flatMap(_.selectMapping[OwnerToKeyMapping]),
              )
            )

          val checkRemove = toValidate
            .select[TopologyChangeOp.Remove, OwnerToKeyMapping]
            .map(
              checkOwnerToKeyMappingRemove(effective, _)
            )

          checkReplace.orElse(checkRemove)

        case Code.MediatorSynchronizerState =>
          toValidate
            .select[TopologyChangeOp.Replace, MediatorSynchronizerState]
            .map(
              checkMediatorSynchronizerStateReplace(
                effective,
                _,
                inStore.flatMap(_.select[TopologyChangeOp.Replace, MediatorSynchronizerState]),
                relaxChecksForBackwardsCompatibility,
              )
            )

        case Code.SequencerSynchronizerState =>
          toValidate
            .select[TopologyChangeOp.Replace, SequencerSynchronizerState]
            .map(
              checkSequencerSynchronizerStateReplace(
                effective,
                _,
                inStore.flatMap(_.select[TopologyChangeOp.Replace, SequencerSynchronizerState]),
                relaxChecksForBackwardsCompatibility,
              )
            )

        case Code.DecentralizedNamespaceDefinition =>
          toValidate
            .select[TopologyChangeOp.Replace, DecentralizedNamespaceDefinition]
            .map(
              checkDecentralizedNamespaceDefinitionReplace(
                effective,
                _,
                inStore.flatMap(_.select[TopologyChangeOp, DecentralizedNamespaceDefinition]),
              )
            )

        case Code.NamespaceDelegation =>
          toValidate
            .select[TopologyChangeOp.Replace, NamespaceDelegation]
            .map(
              checkNamespaceDelegationReplace(
                effective,
                _,
                inStore.flatMap(_.select[TopologyChangeOp.Remove, NamespaceDelegation]),
                targetHasActiveDelegation =
                  inStore.exists(_.operation === TopologyChangeOp.Replace),
                relaxChecksForBackwardsCompatibility,
              )
            )

        case Code.SynchronizerParametersState =>
          toValidate
            .select[TopologyChangeOp.Remove, SynchronizerParametersState]
            .map(_ =>
              EitherT.leftT[FutureUnlessShutdown, Unit](
                RequiredMappingRejection.CannotRemoveMapping(
                  Code.SynchronizerParametersState
                ): TopologyTransactionRejection
              )
            )

        case Code.LsuAnnouncement =>
          toValidate
            .select[TopologyChangeOp.Replace, LsuAnnouncement]
            .map(
              checkLsuAnnouncement(
                effective,
                _,
                inStore.flatMap(_.selectMapping[LsuAnnouncement]),
              )
            )

        case Code.LsuSequencerConnectionSuccessor =>
          toValidate
            .select[TopologyChangeOp.Replace, LsuSequencerConnectionSuccessor]
            .map(checkLsuSequencerSuccessor(effective, _))

        case Code.OwnerToKeyMapping | Code.PartyToKeyMapping |
            Code.ParticipantSynchronizerPermission | Code.PartyHostingLimits |
            Code.SequencingParametersState | Code.VettedPackages =>
          None
      }

    val checkKeyCount = (toValidate.operation, toValidate.mapping) match {
      case (TopologyChangeOp.Replace, keyMapping: KeyMapping) => checkKeyMappingKeyCount(keyMapping)
      case _ => EitherTUtil.unitUS[TopologyTransactionRejection]
    }

    for {
      _ <- checkFirstIsNotRemove
      _ <- checkReplaceIsNotMaxSerial
      _ <- checkRemoveDoesNotChangeMapping
      _ <- checkKeyCount
      _ <- checkNoAnnouncedLsu(effective, toValidate)
      _ <- checkOpt.getOrElse(EitherTUtil.unitUS)
    } yield ()

  }

  private val mappingsAllowedDuringSynchronizerUpgrade =
    TopologyMapping.Code.lsuMappings

  /** Check that the topology state is not frozen if this store is a synchronizer store. All other
    * stores are not subject to freezing the topology state.
    */
  private def checkNoAnnouncedLsu(
      effective: EffectiveTime,
      toValidate: GenericSignedTopologyTransaction,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    stateLookup.synchronizerId.fold(EitherTUtil.unitUS[TopologyTransactionRejection]) { psid =>
      for {
        results <- loadFromStoreByUid(
          effective,
          Set(Code.LsuAnnouncement),
          filterUid = NonEmpty.mk(Seq, psid.uid),
        )
        announcements = NonEmpty.from(
          results.flatMap(
            _.selectMapping[LsuAnnouncement]
              .filter(_.mapping.successorSynchronizerId > psid.opaque)
          ) // past upgrades are irrelevant
        )
        _ <- announcements match {
          case None => EitherTUtil.unitUS[TopologyTransactionRejection]
          case Some(announcement) =>
            EitherTUtil.condUnitET[FutureUnlessShutdown](
              mappingsAllowedDuringSynchronizerUpgrade.contains(toValidate.mapping.code),
              RequiredMappingRejection.AnnouncedLsuTopologyFreeze(
                announcement.head1.mapping.successorSynchronizerId.logical
              ): TopologyTransactionRejection,
            )
        }
      } yield {}
    }

  private def loadSynchronizerParameters(
      effective: EffectiveTime,
      synchronizerId: SynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, DynamicSynchronizerParameters] =
    loadFromStoreByUid(
      effective,
      Set(Code.SynchronizerParametersState),
      filterUid = NonEmpty.mk(Seq, synchronizerId.uid),
    )
      .subflatMap { synchronizerParamCandidates =>
        val params = synchronizerParamCandidates.view
          .flatMap(_.selectMapping[SynchronizerParametersState])
          .map(_.mapping.parameters)
          .toList
        params match {
          case Nil =>
            logger.error(
              "Can not determine synchronizer parameters."
            )
            Left(RequiredMappingRejection.MissingSynchronizerParameters(effective))
          case param :: Nil => Right(param)
          case param :: rest =>
            logger.error(
              s"Multiple synchronizer parameters at $effective ${rest.size + 1}. Using first one: $param."
            )
            Right(param)
        }
      }

  private def checkSynchronizerTrustCertificateReplace(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Replace, SynchronizerTrustCertificate],
      inStore: Option[SignedTopologyTransaction[TopologyChangeOp, SynchronizerTrustCertificate]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    // Checks if the participant is allowed to submit or update its synchronizer trust certificate
    val participantId = toValidate.mapping.participantId

    val hasAlreadyBeenOnboarded = inStore.nonEmpty && protocolVersion > ProtocolVersion.v37

    def loadOnboardingRestriction()
        : EitherT[FutureUnlessShutdown, TopologyTransactionRejection, OnboardingRestriction] =
      loadSynchronizerParameters(effective, toValidate.mapping.synchronizerId)
        .map(_.onboardingRestriction)

    def checkSynchronizerIsNotLockedForOnboarding(
        restriction: OnboardingRestriction
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      EitherTUtil.condUnitET[FutureUnlessShutdown](
        restriction.isOpen || hasAlreadyBeenOnboarded, {
          logger.info(
            s"Synchronizer is locked at $effective. Rejecting onboarding of new participant ${toValidate.mapping}"
          )
          RequiredMappingRejection.OnboardingRestrictionInPlace(
            participantId,
            restriction,
            None,
          )
        },
      )

    def checkParticipantIsNotRestricted(
        restrictions: OnboardingRestriction
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      // using the flags to check for restrictions instead of == UnrestrictedOpen to be more
      // future proof in case we will add additional restrictions in the future and would miss a case,
      // because there is no exhaustiveness check without full pattern matching
      if (restrictions.isUnrestricted && restrictions.isOpen || hasAlreadyBeenOnboarded) {
        // No further checks to be done. any participant can join the synchronizer or update their synchronizer trust certificate
        EitherTUtil.unitUS
      } else if (restrictions.isRestricted && restrictions.isOpen) {
        // Only participants with explicit permission may join the synchronizer
        loadFromStoreByUid(
          effective,
          Set(Code.ParticipantSynchronizerPermission),
          filterUid = NonEmpty(Seq, toValidate.mapping.participantId.uid),
        ).subflatMap { storedPermissions =>
          val isAllowlisted = storedPermissions.view
            .flatMap(_.selectMapping[ParticipantSynchronizerPermission])
            .collectFirst {
              case x if x.mapping.synchronizerId === toValidate.mapping.synchronizerId =>
                x.mapping.loginAfter
            }
          isAllowlisted match {
            case Some(Some(loginAfter)) if loginAfter > effective.value =>
              // this should not happen except under race conditions, as sequencers should not let participants login
              logger.warn(
                s"Rejecting onboarding of ${toValidate.mapping.participantId} as the participant still has a login ban until $loginAfter"
              )
              Left(
                RequiredMappingRejection
                  .OnboardingRestrictionInPlace(participantId, restrictions, Some(loginAfter))
              )
            case Some(_) =>
              logger.info(
                s"Accepting onboarding of ${toValidate.mapping.participantId} as it is allow listed"
              )
              Either.unit
            case None =>
              logger.info(
                s"Rejecting onboarding of ${toValidate.mapping.participantId} as it is not allow listed as of ${effective.value}"
              )
              Left(
                RequiredMappingRejection
                  .OnboardingRestrictionInPlace(participantId, restrictions, None)
              )
          }
        }
      } else {
        EitherT.leftT(
          RequiredMappingRejection.OnboardingRestrictionInPlace(participantId, restrictions, None)
        )
      }

    def checkPartyIdDoesntExist()
        : EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = for {
      ptps <- loadFromStoreByUid(
        effective,
        Set(Code.PartyToParticipant),
        filterUid = NonEmpty(Seq, participantId.uid),
      )
      conflictingPartyIdO = ptps
        .flatMap(_.selectMapping[PartyToParticipant])
        .headOption
        .map(_.mapping)
      _ <- conflictingPartyIdO match {
        case Some(ptp) =>
          isExplicitAdminPartyAllocation(
            ptp,
            RequiredMappingRejection.ParticipantIdConflictWithPartyId(
              participantId,
              ptp.partyId,
            ),
          )
        case None => EitherTUtil.unitUS[TopologyTransactionRejection]
      }
    } yield ()

    def checkParticipantDoesNotRejoin()
        : EitherT[FutureUnlessShutdown, RequiredMapping.ParticipantCannotRejoinSynchronizer, Unit] =
      EitherTUtil.condUnitET[FutureUnlessShutdown](
        inStore.forall(_.operation =!= TopologyChangeOp.Remove),
        RequiredMappingRejection.ParticipantCannotRejoinSynchronizer(
          toValidate.mapping.participantId
        ),
      )

    def participantHasKeys(): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      checkNewSynchronizerMembersHaveKeys(
        effective,
        newMembers = Set(participantId),
        skipCheck = false,
      )

    for {
      _ <- checkParticipantDoesNotRejoin()
      _ <- checkPartyIdDoesntExist()
      restriction <- loadOnboardingRestriction()
      _ <- checkSynchronizerIsNotLockedForOnboarding(restriction)
      _ <- checkParticipantIsNotRestricted(restriction)
      _ <- participantHasKeys()
    } yield ()
  }

  /** Checks the following:
    *   - a party with the uid of a participant on the synchronizer (one with a DTC) is an explicit
    *     admin party allocation: hosted by that participant only, with Submission permission and
    *     threshold 1
    *   - new participants have a valid DTC
    *   - new participants have an OTK (valid keys are checked as part of OTK checks)
    *   - from pv=37 on, no participant's hosting state moves backward, except Active -> Onboarding
    *     if the mapping in the store and the proposal are `v30`
    *
    * Apart from the admin party case, it accepts any threshold. Only the node that creates the
    * transaction checks it, in
    * `TopologyManager.checkConfirmingThresholdIsNotAboveNumberOfHostingNodes`.
    */
  private def checkPartyToParticipant(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Replace, PartyToParticipant],
      inStore: Option[SignedTopologyTransaction[TopologyChangeOp.Replace, PartyToParticipant]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    import toValidate.mapping
    def checkParticipants() = {
      val newParticipants = mapping.participants.map(_.participantId).toSet --
        inStore.toList.flatMap(_.mapping.participants.map(_.participantId))
      for {
        participantTransactions <- loadFromStoreByUid(
          effective,
          Set(Code.SynchronizerTrustCertificate, Code.OwnerToKeyMapping),
          filterUid = NonEmpty(Seq, mapping.partyId.uid) ++ newParticipants.toSeq.map(_.uid),
        )
        // if we found a DTC with the same uid as the partyId,
        // check that the PTP is an explicit admin party allocation, otherwise reject the PTP
        foundAdminPartyWithSameUID = participantTransactions
          .flatMap(_.selectMapping[SynchronizerTrustCertificate])
          .exists(_.mapping.participantId.uid === mapping.partyId.uid)
        _ <- EitherTUtil.ifThenET(foundAdminPartyWithSameUID)(
          isExplicitAdminPartyAllocation(
            mapping,
            RequiredMappingRejection.PartyIdConflictWithAdminParty(
              mapping.partyId
            ),
          )
        )

        // check that all participants are known on the synchronizer
        // note that this check does not provide strong guarantees as it is only
        // checked at time of creation. a removal of a participant may still
        // lead to dangling party to participant mappings.
        missingParticipantCertificates = newParticipants -- participantTransactions
          .flatMap(_.selectMapping[SynchronizerTrustCertificate])
          .map(_.mapping.participantId)

        _ <- EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
          missingParticipantCertificates.isEmpty,
          RequiredMappingRejection.UnknownMembers(missingParticipantCertificates.toSeq),
        )

        // check that all known participants have keys registered
        // note same comment as above.
        participantsWithInsufficientKeys =
          newParticipants -- participantTransactions
            .flatMap(_.selectMapping[OwnerToKeyMapping])
            .map(_.mapping.member)
            .collect { case pid: ParticipantId => pid }

        _ <- EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
          participantsWithInsufficientKeys.isEmpty,
          RequiredMappingRejection.InsufficientKeys(
            participantsWithInsufficientKeys.toSeq
          ),
        )
      } yield {
        ()
      }
    }

    // We disallow self signing with a key for which there's a revoked NamespaceDelegation
    def checkIsNotSelfSignedWithARevokedRootNSDKey() =
      for {
        revokedNamespaceDelegationsWithSameNamespace <- loadFromStoreByNamespace(
          effective,
          Set(Code.NamespaceDelegation),
          filterNamespace = NonEmpty(Seq, mapping.partyId.namespace),
          op = Remove,
        )
        hasRevokedRootNamespaceDelegationsWithSameNamespace =
          revokedNamespaceDelegationsWithSameNamespace
            .flatMap(_.selectMapping[NamespaceDelegation])
            .exists(NamespaceDelegation.isRootCertificate)
        _ <- EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
          !mapping.isSelfSigned || !hasRevokedRootNamespaceDelegationsWithSameNamespace,
          RequiredMappingRejection.NamespaceHasBeenRevoked(mapping.partyId.namespace),
        )
      } yield ()

    def validateDuplicates =
      for {
        _ <- noDuplicates(
          toValidate.mapping.participants.map(_.participantId),
          "participants",
          ProtocolVersion.v36,
        )
      } yield ()

    def isV30(
        transaction: SignedTopologyTransaction[TopologyChangeOp.Replace, PartyToParticipant]
    ): Boolean = transaction.transaction.isEquivalentTo(ProtocolVersion.v36)

    /* Gated on pv=37: older protocol versions accept Active -> Onboarding, and rejecting it there
     * would make new nodes reject valid transactions when validating the initial topology snapshot.
     *
     * From pv=37 on, Active -> Onboarding, the only backward move that `v30` can express, is still
     * accepted if the mapping in the store and the proposal are `v30`. `v30` clients keep working,
     * and a node that replays a pv=36 history, e.g. after an LSU, accepts what pv=36 accepted.
     * These moves are logged so that they can be counted. The submitting node rejects them in
     * OptionalTopologyMappingChecks.
     *
     * Keep this exception after support for pv=36 is dropped: later successors and joining members
     * replay the same history.
     */
    def checkNoBackwardHostingStateMovesFromPv37()
        : EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      if (protocolVersion >= ProtocolVersion.v37) {
        val betweenV30Transactions = isV30(toValidate) && inStore.exists(isV30)
        val (acceptedForBackwardCompatibility, rejected) = TopologyMappingChecks
          .backwardHostingStateMoves(mapping, inStore.map(_.mapping))
          .partition(move =>
            betweenV30Transactions &&
              move.from === HostingParticipant.HostingState.Active &&
              move.to === HostingParticipant.HostingState.Onboarding
          )
        EitherT
          .fromEither[FutureUnlessShutdown](
            TopologyMappingChecks.rejectHostingStateMoves(mapping.partyId, rejected)
          )
          .map(_ =>
            if (acceptedForBackwardCompatibility.nonEmpty)
              logger.info(
                s"Accepting v30 transaction ${toValidate.hash} for backward compatibility, although it moves hosting states backward for party ${mapping.partyId}: ${acceptedForBackwardCompatibility.map(_.describe).mkString(", ")}"
              )
          )
      } else EitherTUtil.unitUS

    for {
      _ <- validateDuplicates
      _ <- checkNoBackwardHostingStateMovesFromPv37()
      _ <- checkParticipants()
      _ <- checkIsNotSelfSignedWithARevokedRootNSDKey()
    } yield ()

  }

  /** Rejects a key mapping with more keys than its deserialization accepts on this synchronizer. */
  private def checkKeyMappingKeyCount(
      mapping: KeyMapping
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    val maxKeysO = parameters.flatMap { params =>
      KeyMapping
        .maxKeys(params.synchronizerLimits.topologyLimits.maxSigningKeysPerEntity)
        .forProtocolVersion(protocolVersion)
    }
    maxKeysO match {
      case Some(maxKeys) =>
        EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
          mapping.mappedKeys.sizeIs <= maxKeys.unwrap,
          RequiredMappingRejection.InvalidTopologyMapping(
            s"At most $maxKeys key(s) can be specified, got ${mapping.mappedKeys.size}."
          ),
        )
      // Only the node bootstrap validates without synchronizer parameters, on namespace
      // delegations that carry no key count
      case None => EitherTUtil.unitUS
    }
  }

  /** Validate that OTK is no longer used by a synchronizer member */
  private def checkOwnerToKeyMappingRemove(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Remove, OwnerToKeyMapping],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    (toValidate.mapping.member, stateLookup.synchronizerId) match {
      case (pid @ ParticipantId(uid), _) =>
        loadFromStoreByUid(
          effective,
          Set(Code.SynchronizerTrustCertificate),
          filterUid = NonEmpty.mk(Seq, uid),
        ).map(_.filterNot(_.isProposal).headOption).subflatMap {
          case None => Right(())
          case Some(tx) =>
            Left(RequiredMappingRejection.InvalidOwnerToKeyMappingRemoval(pid, tx.transaction))
        }
      case (mid: MediatorId, Some(synchronizerId)) =>
        loadFromStoreByUid(
          effective,
          Set(Code.MediatorSynchronizerState),
          filterUid = NonEmpty.mk(Seq, synchronizerId.uid),
        ).map(
          _.filterNot(_.isProposal)
            .flatMap(_.selectMapping[MediatorSynchronizerState])
            .find(_.mapping.allMediatorsInGroup.contains(mid))
        ).subflatMap {
          case None => Right(())
          case Some(tx) =>
            Left(RequiredMappingRejection.InvalidOwnerToKeyMappingRemoval(mid, tx.transaction))
        }
      case (sid: SequencerId, Some(synchronizerId)) =>
        loadFromStoreByUid(
          effective,
          Set(Code.SequencerSynchronizerState),
          filterUid = NonEmpty.mk(Seq, synchronizerId.uid),
        ).map(
          _.filterNot(_.isProposal)
            .flatMap(_.selectMapping[SequencerSynchronizerState])
            .find(_.mapping.allSequencers.contains(sid))
        ).subflatMap {
          case None => Right(())
          case Some(tx) =>
            Left(RequiredMappingRejection.InvalidOwnerToKeyMappingRemoval(sid, tx.transaction))
        }
      case (_, None) => EitherTUtil.unitUS
    }

  private def checkOwnerToKeyMappingReplace(
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Replace, OwnerToKeyMapping],
      inStore: Option[SignedTopologyTransaction[TopologyChangeOp, OwnerToKeyMapping]],
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {

    // cannot re-add after remove
    val noAddingAfterRemove =
      EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
        inStore.forall(p => p.operation === TopologyChangeOp.Replace),
        TopologyTransactionRejection.RequiredMapping.CannotReregisterKeys(toValidate.mapping.member),
      )

    // check for at least 1 signing and 1 encryption key
    val keysByPurpose = toValidate.mapping.keys.forgetNE.groupBy(_.purpose)
    val allSigningKeys = keysByPurpose.getOrElse(KeyPurpose.Signing, Seq.empty)
    val signingKeys = allSigningKeys.collect {
      case c: SigningPublicKey
          if parameters.forall(_.requiredSigningSpecs.keys.contains(c.keySpec)) =>
        c
    }

    val minimumSigningKeyRequirement =
      EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
        // all nodes require signing keys
        signingKeys.nonEmpty,
        RequiredMappingRejection.InvalidOwnerToKeyMapping(
          toValidate.mapping.member,
          keyType = "signing",
          allSigningKeys,
          parameters
            .map(_.requiredSigningSpecs.keys.map(_.name).forgetNE.toSeq)
            .getOrElse(Seq("any spec")),
        ),
      )

    val allEncryptionKeys = keysByPurpose.getOrElse(KeyPurpose.Encryption, Seq.empty)
    val encryptionKeys = allEncryptionKeys.collect {
      case c: EncryptionPublicKey
          if parameters.forall(_.requiredEncryptionSpecs.keys.contains(c.keySpec)) =>
        c
    }
    val isParticipant = toValidate.mapping.member.code === ParticipantId.Code

    val minimumEncryptionKeyRequirement =
      EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
        // all nodes require signing keys
        // non-participants don't need encryption keys
        !isParticipant || encryptionKeys.nonEmpty,
        RequiredMappingRejection.InvalidOwnerToKeyMapping(
          toValidate.mapping.member,
          keyType = "encryption",
          provided = allEncryptionKeys,
          supported = parameters
            .map(_.requiredEncryptionSpecs.keys.map(_.name).forgetNE.toSeq)
            .getOrElse(Seq("any spec")),
        ),
      )
    noAddingAfterRemove
      .flatMap(_ => minimumSigningKeyRequirement)
      .flatMap(_ => minimumEncryptionKeyRequirement)
  }

  private def checkNewSynchronizerMembersHaveKeys(
      effective: EffectiveTime,
      newMembers: Set[Member],
      skipCheck: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    if (skipCheck) EitherTUtil.unitUS
    else
      NonEmpty.from(newMembers).fold(EitherTUtil.unitUS[TopologyTransactionRejection]) { members =>
        loadFromStoreByUid(
          effective,
          Set(Code.OwnerToKeyMapping),
          filterUid = members.toSeq.map(_.uid),
        ).flatMap { stored =>
          val found = stored
            .flatMap(_.selectMapping[OwnerToKeyMapping])
            .filterNot(_.isProposal)
            .map(_.mapping.member)
            .toSet
          val noKeys = newMembers -- found
          EitherTUtil.condUnitET[FutureUnlessShutdown](
            noKeys.isEmpty,
            RequiredMappingRejection
              .InsufficientKeys(noKeys.toSeq): TopologyTransactionRejection,
          )
        }
      }

  private def checkMediatorSynchronizerStateReplace(
      effectiveTime: EffectiveTime,
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Replace, MediatorSynchronizerState],
      inStore: Option[
        SignedTopologyTransaction[TopologyChangeOp.Replace, MediatorSynchronizerState]
      ],
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    val newMediators = (toValidate.mapping.allMediatorsInGroup.toSet -- inStore.toList.flatMap(
      _.mapping.allMediatorsInGroup
    )).map(identity[Member])
    def checkMediatorNotAlreadyAssignedToOtherGroup() =
      for {
        result <- loadFromStoreByUid(
          effectiveTime,
          Set(Code.MediatorSynchronizerState),
          filterUid = NonEmpty.mk(Seq, toValidate.mapping.synchronizerId.uid),
        )
        mediatorsAlreadyAssignedToGroups = result
          .flatMap(_.selectMapping[MediatorSynchronizerState])
          // only look at other groups to avoid a race between validating this proposal and
          // having persisted the same transaction as fully authorized from other synchronizer owners.
          .filter(_.mapping.group =!= toValidate.mapping.group)
          .flatMap(tx =>
            tx.mapping.allMediatorsInGroup.collect {
              case med if newMediators.contains(med) => med -> tx.mapping.group
            }
          )
          .toMap
        _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
          mediatorsAlreadyAssignedToGroups.isEmpty,
          RequiredMappingRejection.MediatorsAlreadyInOtherGroups(
            toValidate.mapping.group,
            mediatorsAlreadyAssignedToGroups,
          ): TopologyTransactionRejection,
        )
      } yield ()

    val notAlreadyAssignedET = checkMediatorNotAlreadyAssignedToOtherGroup()
    val allNewHaveKeysET = checkNewSynchronizerMembersHaveKeys(
      effectiveTime,
      newMembers = newMediators,
      relaxChecksForBackwardsCompatibility,
    )

    for {
      _ <- noDuplicatesActiveOrObservers(
        toValidate.mapping.active,
        toValidate.mapping.observers,
        toValidate.mapping.threshold,
        ProtocolVersion.v36,
      )
      _ <- notAlreadyAssignedET
      _ <- allNewHaveKeysET
    } yield ()
  }

  private def checkSequencerSynchronizerStateReplace(
      effectiveTime: EffectiveTime,
      toValidate: SignedTopologyTransaction[TopologyChangeOp.Replace, SequencerSynchronizerState],
      inStore: Option[
        SignedTopologyTransaction[TopologyChangeOp.Replace, SequencerSynchronizerState]
      ],
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    val newSequencers = (toValidate.mapping.allSequencers.toSet -- inStore.toList.flatMap(
      _.mapping.allSequencers
    )).map(identity[Member])

    for {
      _ <- noDuplicatesActiveOrObservers(
        toValidate.mapping.active,
        toValidate.mapping.observers,
        toValidate.mapping.threshold,
        ProtocolVersion.v36,
      )
      _ <- checkNewSynchronizerMembersHaveKeys(
        effectiveTime,
        newMembers = newSequencers,
        relaxChecksForBackwardsCompatibility: Boolean,
      )
    } yield ()

  }

  private def checkDecentralizedNamespaceDefinitionReplace(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[
        TopologyChangeOp.Replace,
        DecentralizedNamespaceDefinition,
      ],
      inStore: Option[SignedTopologyTransaction[
        TopologyChangeOp,
        DecentralizedNamespaceDefinition,
      ]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {

    def checkDecentralizedNamespaceDerivedFromOwners()
        : EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      if (inStore.isEmpty) {
        // The very first decentralized namespace definition must have namespace computed from the owners
        EitherTUtil.condUnitET(
          toValidate.mapping.namespace === DecentralizedNamespaceDefinition
            .computeNamespace(toValidate.mapping.owners),
          RequiredMappingRejection.InvalidTopologyMapping(
            s"The decentralized namespace ${toValidate.mapping.namespace} is not derived from the owners ${toValidate.mapping.owners.toSeq.sorted}"
          ),
        )
      } else {
        EitherTUtil.unitUS
      }

    def checkNoClashWithNamespaceDelegations()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      loadFromStoreByNamespace(
        effective,
        Set(Code.NamespaceDelegation),
        filterNamespace = NonEmpty(Seq, toValidate.mapping.namespace),
      ).flatMap { namespaceDelegations =>
        EitherTUtil.condUnitET(
          namespaceDelegations.isEmpty,
          RequiredMappingRejection.NamespaceAlreadyInUse(toValidate.mapping.namespace),
        )
      }

    def checkOwnersAreNormalNamespaces()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      loadFromStoreByNamespace(
        effective,
        Set(Code.NamespaceDelegation),
        filterNamespace = toValidate.mapping.owners.toSeq,
      ).flatMap { namespaceDelegations =>
        val foundNSDs = namespaceDelegations
          .filter(NamespaceDelegation.isRootCertificate)
          .map(_.mapping.namespace)
          .toSet
        val missingNSDs = toValidate.mapping.owners -- foundNSDs

        EitherTUtil.condUnitET(
          missingNSDs.isEmpty,
          RequiredMappingRejection.InvalidTopologyMapping(
            s"No root certificate found for ${missingNSDs.toSeq.sorted.mkString(", ")}"
          ),
        )
      }

    for {
      _ <- checkDecentralizedNamespaceDerivedFromOwners()
      _ <- checkNoClashWithNamespaceDelegations()
      _ <- checkOwnersAreNormalNamespaces()
    } yield ()
  }

  private def checkNamespaceDelegationReplace(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[
        TopologyChangeOp.Replace,
        NamespaceDelegation,
      ],
      revokedInStore: Option[SignedTopologyTransaction[
        TopologyChangeOp.Remove,
        NamespaceDelegation,
      ]],
      targetHasActiveDelegation: Boolean,
      relaxChecksForBackwardsCompatibility: Boolean,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    def checkNoClashWithDecentralizedNamespaces()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      loadFromStoreByNamespace(
        effective,
        Set(Code.DecentralizedNamespaceDefinition),
        filterNamespace = NonEmpty(Seq, toValidate.mapping.namespace),
      ).flatMap { dns =>
        val foundDecentralizedNamespaceWithSameNamespace = dns.nonEmpty
        EitherTUtil.condUnitET(
          !foundDecentralizedNamespaceWithSameNamespace,
          RequiredMappingRejection.NamespaceAlreadyInUse(toValidate.mapping.namespace),
        )
      }

    def checkKeyWasNotPreviouslyRevoked()
        : EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      EitherT.cond(
        revokedInStore.isEmpty,
        (),
        RequiredMappingRejection.NamespaceHasBeenRevoked(toValidate.mapping.namespace),
      )

    def checkDelegationLimit(
        limit: PositiveInt
    ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
      // Namespace delegations are cached, so lookup should be cheap
      loadFromStoreByNamespace(
        effective,
        Set(Code.NamespaceDelegation),
        filterNamespace = NonEmpty(Seq, toValidate.mapping.namespace),
      ).subflatMap(activeDelegations =>
        Either.cond(
          activeDelegations.sizeIs < limit.value,
          (),
          NamespaceDelegationLimitExceeded(toValidate.mapping.namespace, limit),
        )
      )

    for {
      _ <- checkNoClashWithDecentralizedNamespaces()
      _ <-
        if (relaxChecksForBackwardsCompatibility)
          EitherT.pure[FutureUnlessShutdown, TopologyTransactionRejection](())
        else checkKeyWasNotPreviouslyRevoked()
      _ <-
        if (targetHasActiveDelegation)
          EitherT.pure[FutureUnlessShutdown, TopologyTransactionRejection](())
        else
          namespaceDelegationLimit
            .forProtocolVersion(protocolVersion)
            .fold(EitherTUtil.unitUS[TopologyTransactionRejection])(checkDelegationLimit)
    } yield ()
  }
  private def checkLsuAnnouncement(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[
        TopologyChangeOp.Replace,
        LsuAnnouncement,
      ],
      inStoreO: Option[
        SignedTopologyTransaction[TopologyChangeOp, LsuAnnouncement]
      ],
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    for {
      _ <- inStoreO match {
        // new announcement (store has no existing LsuAnnouncement)
        case None => EitherTUtil.unitUS[TopologyTransactionRejection]
        // an LsuAnnouncement exists in the store
        case Some(inStore) =>
          val psidGreaterThanInStore =
            toValidate.mapping.successorSynchronizerId > inStore.mapping.successorSynchronizerId
          // existing authorized announcement collecting post-threshold signatures
          // (we check that the mapping or serial hasn't been updated)
          val announcementHasNotChanged =
            inStore.mapping === toValidate.mapping && inStore.serial === toValidate.serial
          EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
            // accept if the mapping content is identical or if the psid of the successor has increased
            psidGreaterThanInStore || announcementHasNotChanged,
            RequiredMappingRejection.InvalidSynchronizerSuccessor(
              toValidate.mapping.successorSynchronizerId,
              inStore.mapping.successorSynchronizerId,
            ),
          )
      }
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
        toValidate.mapping.upgradeTime > effective.value,
        RequiredMappingRejection.InvalidUpgradeTime(
          toValidate.mapping.successorSynchronizerId.logical,
          effective = effective,
          upgradeTime = toValidate.mapping.upgradeTime,
        ),
      )
      _ <- stateLookup.synchronizerId.fold(EitherTUtil.unitUS[TopologyTransactionRejection]) {
        currentPsid =>
          EitherTUtil.condUnitET[FutureUnlessShutdown][TopologyTransactionRejection](
            !LsuAnnouncement.isForbiddenProtocolVersionDowngrade(
              current = currentPsid,
              successor = toValidate.mapping.successorSynchronizerId,
            ),
            RequiredMappingRejection.LsuProtocolVersionDowngrade(
              successorSynchronizerId = toValidate.mapping.successorSynchronizerId,
              currentSynchronizerId = currentPsid,
            ),
          )
      }
    } yield ()

  private def checkLsuSequencerSuccessor(
      effective: EffectiveTime,
      toValidate: SignedTopologyTransaction[
        TopologyChangeOp.Replace,
        LsuSequencerConnectionSuccessor,
      ],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    for {
      lsuAnnouncements <- EitherT
        .liftF[FutureUnlessShutdown, TopologyTransactionRejection, List[LsuAnnouncement]](
          stateLookup
            .lookupForUid(
              asOf = effective,
              asOfInclusive = false,
              uid = toValidate.mapping.successorPsid.logical.uid,
              transactionTypes = Set(Code.LsuAnnouncement),
              op = Some(TopologyChangeOp.Replace),
            )
            .map(
              StoredTopologyTransactions(_)
                .collectOfMapping[LsuAnnouncement]
                .result
                .map(_.mapping)
                .toList
            )
        )

      _ <- lsuAnnouncements match {
        case Nil =>
          EitherT
            .leftT[FutureUnlessShutdown, Unit](NoLsuAnnounced())
            .leftWiden[TopologyTransactionRejection]
        case lsuAnnouncement :: Nil =>
          EitherTUtil
            .condUnitET[FutureUnlessShutdown](
              lsuAnnouncement.successorSynchronizerId === toValidate.mapping.successorPsid,
              LsuSequencerSuccessorInvalidSuccessorPsid(
                sequencerId = toValidate.mapping.sequencerId,
                successorPsid = toValidate.mapping.successorPsid,
                expectedSuccessorPsid = lsuAnnouncement.successorSynchronizerId,
              ),
            )
            .leftWiden[TopologyTransactionRejection]
        case _moreThanOne =>
          ErrorUtil.invalidState("Found more than one LsuAnnouncement mapping")
      }
    } yield ()

  /** Checks whether the given PTP is considered an explicit admin party allocation. This is true if
    * all following conditions are met:
    *   - threshold == 1
    *   - there is only a single hosting participant
    *     - with Submission permission
    *     - participantId.adminParty == partyId
    *
    * We do need the admin party in the protocol such that the participant always sees all requests
    * and can thereby prevent replay of submissions.
    */
  private def isExplicitAdminPartyAllocation(
      ptp: PartyToParticipant,
      rejection: => TopologyTransactionRejection,
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] = {
    // check that the PTP doesn't try to allocate a party that is the same as an already existing admin party.
    // we allow an explicit allocation of an admin like party though on the same participant
    val singleHostingParticipant =
      ptp.participants.sizeCompare(1) === 0

    val partyIsAdminParty =
      ptp.participants.forall(participant =>
        participant.participantId.adminParty === ptp.partyId &&
          participant.permission === ParticipantPermission.Submission
      )

    val threshold1 = ptp.threshold === PositiveInt.one

    EitherTUtil.condUnitET[FutureUnlessShutdown](
      singleHostingParticipant && partyIsAdminParty && threshold1,
      rejection,
    )
  }

  private def noDuplicatesActiveOrObservers[T](
      active: Seq[T],
      observers: Seq[T],
      threshold: PositiveInt,
      minimumProtocolVersion: ProtocolVersion,
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    for {
      _ <- noDuplicates(active, "active", minimumProtocolVersion)
      _ <- noDuplicates(observers, "observers", minimumProtocolVersion)
      _ <- noDuplicates(active ++ observers, "across active and observers", minimumProtocolVersion)
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        active.sizeIs >= threshold.value,
        TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping(
          s"Threshold $threshold is larger than num active ${active.length}"
        ): TopologyTransactionRejection,
      )
    } yield ()

  /** Method to check whether some entries in Seq are duplicates */
  private def noDuplicates[T](
      seq: Seq[T],
      description: String,
      minimumProtocolVersion: ProtocolVersion,
  ): EitherT[FutureUnlessShutdown, TopologyTransactionRejection, Unit] =
    if (protocolVersion < minimumProtocolVersion) EitherTUtil.unitUS
    else {
      val (_, duplicates) = seq.foldLeft((Set.empty[T], Seq.empty[T])) {
        case ((seen, duplicate), item) =>
          if (seen.contains(item) && !duplicate.contains(item))
            (seen, item +: duplicate)
          else (seen + item, duplicate)
      }
      EitherTUtil.condUnitET[FutureUnlessShutdown](
        duplicates.isEmpty,
        TopologyTransactionRejection.RequiredMapping.InvalidTopologyMapping(
          s"Duplicate $description ids: ${LoggerUtil.limitForLogging(duplicates.map(_.toString).sorted)}"
        ),
      )
    }

}

object RequiredTopologyMappingChecks {
  def apply(
      parameters: Option[StaticSynchronizerParameters],
      protocolVersion: ProtocolVersion,
      stateLookup: TopologyStateLookup,
      loggerFactory: NamedLoggerFactory,
      namespaceDelegationLimit: ValidationParam[PositiveInt] =
        NamespaceDelegation.maxDelegationsPerNamespace,
  )(implicit executionContext: ExecutionContext): RequiredTopologyMappingChecks =
    new RequiredTopologyMappingChecks(
      parameters,
      protocolVersion,
      stateLookup,
      loggerFactory,
      namespaceDelegationLimit,
    )
}
