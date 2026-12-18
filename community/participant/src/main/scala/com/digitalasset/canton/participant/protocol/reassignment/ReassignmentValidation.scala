// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ReassignmentRef.ContractIdRef
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentValidationError.{
  ContractSerializationVersionNotSupported,
  PackageIdUnknownOrUnvetted,
  StoredContractMismatch,
}
import com.digitalasset.canton.participant.protocol.submission.UsableSynchronizers
import com.digitalasset.canton.participant.protocol.validation.LegacyContractV11StoreCheck
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.{
  ContractInstance,
  LfContractId,
  LfSerializationVersion,
  ReassignmentId,
  Stakeholders,
}
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.SynchronizerTrustCertificate.ParticipantTopologyFeatureFlag
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ReassignmentTag.Target
import com.digitalasset.canton.util.{ContractValidator, EitherTUtil, MonadUtil, ReassignmentTag}
import com.digitalasset.canton.version.LfSerializationVersionToProtocolVersions.maxSerializationVersionForProtocolVersion
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{LfPackageId, LfPartyId, protocol}

import scala.concurrent.ExecutionContext
import scala.math.Ordered.orderingToOrdered

object ReassignmentValidation {

  /** On the submitting participant, check that the request is fresh, own and timely according to
    * the submission tracker:
    *   - fresh: no other request with the same root hash was registered before
    *   - own: the request declares this participant as the submitting participant
    *   - timely: the request was sequenced before its max sequencing time
    */
  def checkReplayedReassignment(
      participantId: ParticipantId,
      submitterMetadata: ReassignmentSubmitterMetadata,
      protocolVersion: ProtocolVersion,
      isFreshOwnTimelyRequest: Boolean,
  ): Option[ReassignmentValidationError] =
    Option.when(
      submitterMetadata.submittingParticipant === participantId &&
        protocolVersion >= ProtocolVersion.v38 && !isFreshOwnTimelyRequest
    )(ReassignmentValidationError.ReplayedReassignment)

  /**   - check if the submitter is a stakeholder
    *   - check if the submitter is hosted on the participant
    */
  def checkSubmitter(
      reference: ReassignmentRef,
      topologySnapshot: ReassignmentTag[TopologySnapshot],
      submitter: LfPartyId,
      participantId: ParticipantId,
      stakeholders: Set[LfPartyId],
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    for {
      _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
        stakeholders.contains(submitter),
        ReassignmentValidationError.SubmitterMustBeStakeholder(
          reference,
          submitter,
          stakeholders,
        ),
      )

      _ <- EitherT(
        topologySnapshot.unwrap
          .hostedOn(Set(submitter), participantId)
          .map(_.get(submitter))
          .flatMap {
            case Some(_) =>
              FutureUnlessShutdown.pure(Either.unit)
            case None =>
              FutureUnlessShutdown.pure(
                Left(
                  ReassignmentValidationError.NotHostedOnParticipant(
                    reference,
                    submitter,
                    participantId,
                  ): ReassignmentValidationError
                )
              )
          }
      )
    } yield ()

  def checkMultiSynchronizerEnabled(
      topologySnapshot: TopologySnapshot,
      stakeholders: Stakeholders,
      psid: PhysicalSynchronizerId,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    EitherTUtil.ifThenET(isMultiSynchronizerFlagRequired(psid))(
      for {
        participants <- topologySnapshot
          .activeParticipantsOfAll(stakeholders.all.toList)
          .leftMap(inactiveParties =>
            ReassignmentValidationError.StakeholderHostingErrors(
              s"The following stakeholders are not active: $inactiveParties"
            )
          )
        _ <- checkMultiSynchronizerEnabled(topologySnapshot, participants, psid)
      } yield ()
    )

  def checkMultiSynchronizerEnabled(
      topologySnapshot: TopologySnapshot,
      participants: Set[ParticipantId],
      psid: PhysicalSynchronizerId,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    EitherTUtil.ifThenET(isMultiSynchronizerFlagRequired(psid))(
      for {
        participantWithMultiSynchronizerEnabled <- EitherT.right(
          topologySnapshot.participantsWithSupportedFeature(
            participants,
            feature = ParticipantTopologyFeatureFlag.EnableMultiSynchronizer,
          )
        )
        _ <- EitherT.fromEither[FutureUnlessShutdown](
          Either.cond(
            participantWithMultiSynchronizerEnabled === participants,
            (),
            ReassignmentValidationError.MultiSynchronizerIsNotEnabled(
              participants.diff(participantWithMultiSynchronizerEnabled),
              psid,
            ): ReassignmentValidationError,
          )
        )
      } yield ()
    )

  /** The `ParticipantTopologyFeatureFlag.EnableMultiSynchronizer` flag is only required for
    * reassignments before protocol version 37.
    */
  def isMultiSynchronizerFlagRequired(psid: PhysicalSynchronizerId): Boolean =
    psid.protocolVersion < ProtocolVersion.v37

  /** The assignment exclusivity timeout is only enforced up to protocol version 36.
    */
  // TODO(#37616): Remove the assignment exclusivity timeout
  def isAssignmentExclusivityEnforced(psid: PhysicalSynchronizerId): Boolean =
    psid.protocolVersion <= ProtocolVersion.v36

  def checkStakeholders(
      reassignmentRequest: FullReassignmentViewTree
  ): Either[ReassignmentValidationError, Unit] = {
    val declaredViewStakeholders = reassignmentRequest.stakeholders
    val declaredContractStakeholders = reassignmentRequest.contracts.stakeholders
    Either.cond(
      declaredViewStakeholders === declaredContractStakeholders,
      (),
      ReassignmentValidationError.StakeholdersMismatch(
        reassignmentRequest.reassignmentRef,
        declaredViewStakeholders = declaredViewStakeholders,
        expectedStakeholders = declaredContractStakeholders,
      ),
    )
  }

  /** Rejects the request if one of its contracts differs from the copy in the local contract store.
    * Raises an alarm for every such contract.
    *
    * The check only applies from
    * [[com.digitalasset.canton.version.ProtocolVersion.legacyContractV11ReassignmentStoreCheck]]
    * on.
    *
    * @param protocolVersion
    *   the protocol version of the synchronizer that processes the request
    */
  // TODO(i33170): Remove this workaround together with UpgradeFriendlyUnsafe.
  def checkContractsAgainstStore(
      storeCheck: LegacyContractV11StoreCheck,
      reassignmentRequest: FullReassignmentViewTree,
      protocolVersion: ProtocolVersion,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    if (protocolVersion >= ProtocolVersion.legacyContractV11ReassignmentStoreCheck)
      EitherT(
        storeCheck
          .mismatches(reassignmentRequest.contracts.contracts.map(_.contract.inst).forgetNE)
          .map { mismatches =>
            mismatches.foreach(contractId =>
              SyncServiceAlarm
                .Warn(LegacyContractV11StoreCheck.mismatchMessage(contractId))
                .report()
            )
            mismatches.headOption
              .map(StoredContractMismatch(reassignmentRequest.reassignmentRef, _))
              .toLeft(())
          }
      )
    else EitherT.rightT[FutureUnlessShutdown, ReassignmentValidationError](())

  def authenticateContractsAgainstSource(
      contractValidator: ContractValidator,
      reassignmentRequest: FullReassignmentViewTree,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    authenticateContractsAgainst(
      contractValidator,
      reassignmentRequest,
      _.sourceValidationPackageId.unwrap,
    )

  def authenticateContractsAgainstTarget(
      contractValidator: ContractValidator,
      reassignmentRequest: FullReassignmentViewTree,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    authenticateContractsAgainst(
      contractValidator,
      reassignmentRequest,
      _.targetValidationPackageId.unwrap,
    )

  private def authenticateContractsAgainst(
      contractValidator: ContractValidator,
      reassignmentRequest: FullReassignmentViewTree,
      validatingPackageId: ContractReassignment => LfPackageId,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    authenticateContracts(
      contractValidator,
      reassignmentRequest.contracts.contracts.forgetNE,
      validatingPackageId,
      reassignmentRef = Some(reassignmentRequest.reassignmentRef),
    )

  def authenticateContracts(
      contractValidator: ContractValidator,
      reassignments: Seq[ContractReassignment],
      validatingPackageId: ContractReassignment => LfPackageId,
      reassignmentRef: Option[ReassignmentRef] = None,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] = {

    def authenticate(
        contract: ContractInstance,
        rpId: LfPackageId,
    ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
      contractValidator
        .authenticate(contract.inst, rpId)
        .leftMap { reason =>
          ReassignmentValidationError.ContractValidationError(
            reassignmentRef.getOrElse(ContractIdRef(Set(contract.contractId))),
            contract.contractId,
            rpId,
            reason,
          ): ReassignmentValidationError
        }

    MonadUtil
      .sequentialTraverse(reassignments) { reassign =>
        authenticate(reassign.contract, validatingPackageId(reassign))
      }
      .map(_ => ())
  }

  def ensureMediatorActive(
      topologySnapshot: ReassignmentTag[TopologySnapshot],
      mediator: MediatorGroupRecipient,
      reassignmentId: ReassignmentId,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError.MediatorInactive, Unit] =
    EitherT(topologySnapshot.unwrap.isMediatorActive(mediator).map { isActive =>
      Either
        .cond(isActive, (), ReassignmentValidationError.MediatorInactive(reassignmentId, mediator))
    })

  def checkPackagesVetted(
      stakeholders: Stakeholders,
      contractIds: Set[LfContractId],
      packageIds: Set[LfPackageId],
      topologySnapshot: TopologySnapshot,
      synchronizerId: PhysicalSynchronizerId,
  )(implicit
      traceContext: TraceContext,
      ec: ExecutionContext,
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    UsableSynchronizers
      .checkPackagesVetted(
        synchronizerId,
        topologySnapshot,
        stakeholders.all.map(_ -> packageIds).toMap,
        topologySnapshot.timestamp,
      )
      .leftMap(u => PackageIdUnknownOrUnvetted(contractIds, u.unknownTo, synchronizerId))

  def validateMaxSerializationVersion(
      reassignmentRef: ReassignmentRef,
      targetPsId: Target[PhysicalSynchronizerId],
      batch: ContractsReassignmentBatch,
  )(implicit
      ec: ExecutionContext
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] =
    if (targetPsId.unwrap.protocolVersion > ProtocolVersion.v36)
      checkMaxSerializationVersion(reassignmentRef, targetPsId, batch)
    else
      EitherT.rightT[FutureUnlessShutdown, ReassignmentValidationError](())

  def checkMaxSerializationVersion(
      reassignmentRef: ReassignmentRef,
      targetPsId: Target[PhysicalSynchronizerId],
      batch: ContractsReassignmentBatch,
  )(implicit
      ec: ExecutionContext
  ): EitherT[FutureUnlessShutdown, ReassignmentValidationError, Unit] = {

    val targetSynchronizerId: PhysicalSynchronizerId = targetPsId.unwrap
    val maxSynchronizerVersion: LfSerializationVersion = maxSerializationVersionForProtocolVersion(
      targetPsId.unwrap.protocolVersion
    )
    val maxContractVersion: LfSerializationVersion =
      protocol.maxSerializationVersion(batch.contracts.map(_.contract.inst.version))

    EitherT.cond(
      maxSynchronizerVersion >= maxContractVersion,
      (),
      ContractSerializationVersionNotSupported(
        reassignmentRef = reassignmentRef,
        targetSynchronizerId = targetSynchronizerId,
        maxSynchronizerVersion = maxSynchronizerVersion,
        contractVersion = maxContractVersion,
      ),
    )

  }

}
