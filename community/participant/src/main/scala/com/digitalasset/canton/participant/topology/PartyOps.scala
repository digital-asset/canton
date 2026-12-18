// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.topology

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.eq.*
import cats.syntax.foldable.*
import com.digitalasset.base.error.{ErrorCategory, ErrorCode, Explanation, Resolution}
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.error.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.participant.topology.ParticipantTopologyManagerError.{
  ExternalPartyAlreadyExists,
  HostingStatePreventsPartyAllocation,
  IdentityManagerParentError,
}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.TopologyManagerError.{
  InconsistentTopologySnapshot,
  InvalidTopologyMapping,
  ParticipantErrorGroup,
}
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.{
  HostingParticipant,
  ParticipantPermission,
  PartyToParticipant,
  TopologyChangeOp,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.nonempty.NonEmpty

import scala.concurrent.ExecutionContext

object PartyOps {

  def allocateParty(
      partyId: PartyId,
      participantId: ParticipantId,
      synchronizerId: PhysicalSynchronizerId,
      topologyManager: SynchronizerTopologyManager,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, ParticipantTopologyManagerError, Unit] =
    for {
      storedTransactions <- EitherT
        .right(
          topologyManager.store.findPositiveTransactions(
            asOf = CantonTimestamp.MaxValue,
            asOfInclusive = false,
            isProposal = false,
            types = Seq(PartyToParticipant.code),
            filterUid = Some(NonEmpty(Seq, partyId.uid)),
            filterNamespace = None,
          )
        )

      uniqueByKey = storedTransactions
        .collectOfMapping[PartyToParticipant]
        .collectLatestByUniqueKey
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        uniqueByKey.result.traverse_(existingPtpTx =>
          checkOwnEntryCanHost(existingPtpTx.mapping, participantId)
        )
      )
      updateResult <- uniqueByKey.result match {
        case Seq() =>
          // no positive (i.e. REPLACE) transaction could mean:
          // 1. this party has never existed before
          // 2. this party has been created and deactivated (i.e. REMOVE)
          EitherT
            .fromEither[FutureUnlessShutdown](
              PartyToParticipant
                .create(
                  partyId,
                  threshold = PositiveInt.one,
                  participants =
                    Seq(HostingParticipant(participantId, ParticipantPermission.Submission)),
                  partySigningKeysWithThreshold = None,
                )
            )
            .bimap(
              err =>
                ParticipantTopologyManagerError.IdentityManagerParentError(
                  InvalidTopologyMapping.Reject(err)
                ),
              // leaving serial to None, because in case of a REMOVE we let the serial
              // auto detection mechanism figure out the correct next serial
              ptp => (None, ptp),
            )

        case Seq(existingPtpTx) =>
          EitherT
            .fromEither[FutureUnlessShutdown](
              PartyToParticipant.create(
                existingPtpTx.mapping.partyId,
                existingPtpTx.mapping.threshold,
                existingPtpTx.mapping.participants
                  .filterNot(_.participantId === participantId) :+ HostingParticipant(
                  participantId,
                  ParticipantPermission.Submission,
                ),
                partySigningKeysWithThreshold = None,
              )
            )
            .biflatMap(
              err =>
                EitherT.leftT[FutureUnlessShutdown, (Option[PositiveInt], PartyToParticipant)](
                  ParticipantTopologyManagerError.IdentityManagerParentError(
                    InvalidTopologyMapping.Reject(err)
                  )
                ),
              ptp =>
                EitherT.fromEither[FutureUnlessShutdown](
                  existingPtpTx.transaction
                    .nextSerial(errorLoggingContext)
                    .map[(Option[PositiveInt], PartyToParticipant)](next => (Some(next), ptp))
                    .leftMap(ParticipantTopologyManagerError.IdentityManagerParentError(_))
                ),
            )

        case multiple =>
          EitherT.leftT[FutureUnlessShutdown, (Option[PositiveInt], PartyToParticipant)](
            ParticipantTopologyManagerError.IdentityManagerParentError(
              InconsistentTopologySnapshot
                .MultipleEffectiveMappingsPerUniqueKey(
                  Seq("multiple effective transactions at the same time" -> multiple)
                )
            )
          )
      }

      (nextSerial, updatedPTP) = updateResult

      _ <-
        topologyManager
          .proposeAndAuthorize(
            TopologyChangeOp.Replace,
            updatedPTP,
            serial = nextSerial,
            signingKeys = Seq.empty,
            namespacesToSignFor = Seq.empty,
            synchronizerId.protocolVersion,
            expectFullAuthorization = true,
            waitToBecomeEffective = None,
          )
          .leftMap(IdentityManagerParentError(_): ParticipantTopologyManagerError)
    } yield ()

  /** Allocating the party rewrites this participant's entry to Active. A Nominated or Freezing
    * entry must move forward only through an explicit hosting state change, so allocation fails
    * instead.
    */
  private def checkOwnEntryCanHost(
      mapping: PartyToParticipant,
      participantId: ParticipantId,
  )(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Either[ParticipantTopologyManagerError, Unit] =
    mapping.participants.find(_.participantId === participantId).map(_.state) match {
      case Some(state) if !state.canHost =>
        Left(HostingStatePreventsPartyAllocation.Failure(mapping.partyId, state))
      case _ => Right(())
    }

  def allocateExternalParty(
      participantId: ParticipantId,
      externalPartyOnboardingDetails: ExternalPartyOnboardingDetails,
      synchronizerId: PhysicalSynchronizerId,
      topologyManager: SynchronizerTopologyManager,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, ParticipantTopologyManagerError, Unit] =
    for {
      // If the party already has a fully authorized P2P mapping, then it is allocated.
      // Since this function only supports allocation of fresh parties, we fail here.
      // Futher changes to the party topology should be handled via the admin API for now,
      // or through party replication for hosting relationship updates.
      // We can't rely on the topology manager failing with a MappingAlreadyExists here,
      // because the "add" method simply ignores duplicate transactions.
      // This is actually useful for us as it allows this endpoint to accept the same set of onboarding
      // transactions being submitted on all hosting nodes and makes multi-hosted party onboarding easier from a client
      // app.
      // However we still want to fail if the party is already allocated, hence this check.
      existingAuthorizedP2Ps <- EitherT
        .right(
          topologyManager.store.findPositiveTransactions(
            asOf = CantonTimestamp.MaxValue,
            asOfInclusive = false,
            isProposal = false,
            types = Seq(PartyToParticipant.code),
            filterUid = Some(NonEmpty(Seq, externalPartyOnboardingDetails.partyId.uid)),
            filterNamespace = None,
          )
        )
      _ <- EitherT
        .cond[FutureUnlessShutdown](
          existingAuthorizedP2Ps.result.isEmpty,
          (),
          ExternalPartyAlreadyExists.Failure(
            externalPartyOnboardingDetails.partyId,
            synchronizerId.logical,
          ),
        )
        .leftWiden[ParticipantTopologyManagerError]
      // Sign the party to participant tx with this participant
      // Validation that this participant is a hosting node should already be done in ExternalPartyOnboardingDetails
      // If somehow that's not done, authorization will fail in the topology manager
      partyToParticipantSignedO <-
        externalPartyOnboardingDetails.optionallySignedPartyToParticipant match {
          // If it's already signed, extend the signature
          case ExternalPartyOnboardingDetails.SignedPartyToParticipant(signed) =>
            topologyManager
              .extendSignature(
                signed,
                signingKeys = Seq.empty,
                namespacesToSignFor = Seq(participantId.namespace),
                ForceFlags.none,
              )
              .map(Some(_))
              .leftMap(IdentityManagerParentError(_): ParticipantTopologyManagerError)
          case ExternalPartyOnboardingDetails.UnsignedPartyToParticipant(unsigned) =>
            // Otherwise add the transaction as a proposal. Signing it as is keeps the protocol
            // version that the client created it for, so that the party's signatures on it apply.
            topologyManager
              .authorizeTransaction(
                unsigned,
                signingKeys = Seq.empty,
                namespacesToSignFor = Seq(participantId.namespace),
                protocolVersion = synchronizerId.protocolVersion,
                expectFullAuthorization = false,
                forceChanges = ForceFlags.none,
              )
              .map(_ => None)
              .leftMap(IdentityManagerParentError(_): ParticipantTopologyManagerError)
        }
      // Add all transactions at once
      _ <-
        topologyManager
          .add(
            externalPartyOnboardingDetails.partyNamespace.toList
              .flatMap(_.signedTransactions) ++ Seq(
              partyToParticipantSignedO
            ).flatten,
            ForceFlags.none,
            expectFullAuthorization = externalPartyOnboardingDetails.fullyAllocatesParty,
          )
          .map(_.discard)
          .leftMap(IdentityManagerParentError(_): ParticipantTopologyManagerError)
    } yield ()

}

sealed trait ParticipantTopologyManagerError extends ContextualizedCantonError
object ParticipantTopologyManagerError extends ParticipantErrorGroup {

  final case class IdentityManagerParentError(parent: TopologyManagerError)(implicit
      val loggingContext: ErrorLoggingContext
  ) extends ParticipantTopologyManagerError
      with ParentCantonError[TopologyManagerError] {
    override def logOnCreation: Boolean = false
  }

  @Explanation(
    """This error occurs when a request to allocate an external party is made for a party that already exists."""
  )
  @Resolution(
    """Allocate a new party with unique keys. If you're trying to change the hosting nodes of the party,
       follow the party replication procedure instead."""
  )
  object ExternalPartyAlreadyExists
      extends ErrorCode(
        id = "EXTERNAL_PARTY_ALREADY_EXISTS",
        ErrorCategory.InvalidGivenCurrentSystemStateResourceExists,
      ) {
    final case class Failure(partyId: PartyId, synchronizerId: SynchronizerId)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause = s"Party $partyId already exists on synchronizer $synchronizerId"
        )
        with ParticipantTopologyManagerError
  }

  @Explanation(
    """This error occurs when a party is allocated on a participant whose entry in the party's
       hosting mapping is Nominated or Freezing. Allocating the party would rewrite the entry to
       Active, but such an entry must move forward only through an explicit hosting state
       change."""
  )
  @Resolution(
    """Change this participant's hosting state for the party explicitly, or remove this
       participant's entry from the party's hosting mapping."""
  )
  object HostingStatePreventsPartyAllocation
      extends ErrorCode(
        id = "HOSTING_STATE_PREVENTS_PARTY_ALLOCATION",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Failure(partyId: PartyId, state: HostingState)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause =
            s"This participant's hosting state for party $partyId is $state. Allocating the party would rewrite it to Active."
        )
        with ParticipantTopologyManagerError
  }

}
