// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.*
import cats.syntax.either.*
import cats.syntax.functor.*
import com.digitalasset.canton.data.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.participant.metrics.ReassignmentMetrics
import com.digitalasset.canton.participant.protocol.ProcessingSteps
import com.digitalasset.canton.participant.protocol.conflictdetection.ActivenessResult
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentValidation.{
  CommonUnassignmentValidator,
  ReassigningParticipantUnassignmentValidator,
  ReassigningParticipantValidation,
  ValidationErrorOr,
}
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentValidationResult.ReassigningParticipantValidationResult
import com.digitalasset.canton.participant.protocol.validation.{
  AuthenticationValidator,
  LegacyContractV11StoreCheck,
}
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext

private[reassignment] class UnassignmentValidation(
    participantId: ParticipantId,
    contractValidator: ContractValidator,
    legacyContractV11StoreCheck: LegacyContractV11StoreCheck,
    getTopologyAtTs: GetTopologyAtTimestamp,
    reassignmentMetrics: ReassignmentMetrics,
)(implicit
    val ec: ExecutionContext,
    traceContext: TraceContext,
    errorLoggingContext: ErrorLoggingContext,
) {

  def perform(
      parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree],
      activenessF: FutureUnlessShutdown[ActivenessResult],
  ): ValidationErrorOr[UnassignmentValidationResult] = {
    val isReassigningParticipant =
      parsedRequest.fullViewTree.isReassigningParticipant(participantId)

    for {
      commonValidationResult <- new CommonUnassignmentValidator(
        participantId,
        activenessF,
        contractValidator,
        legacyContractV11StoreCheck,
      )
        .performValidation(
          parsedRequest
        )
      hostedConfirmingParties <- EitherT.right[ReassignmentProcessorError](
        parsedRequest.snapshot.ipsSnapshot
          .canConfirm(participantId, parsedRequest.fullViewTree.reassignmentConfirmingParties)
      )
      reassignmentValidation <-
        if (isReassigningParticipant)
          new ReassigningParticipantUnassignmentValidator(
            participantId,
            contractValidator,
            getTopologyAtTs,
            reassignmentMetrics,
          ).performValidations(
            parsedRequest
          )
        else
          EitherT.right[ReassignmentProcessorError](
            FutureUnlessShutdown.pure(
              ReassigningParticipantValidation(
                assignmentExclusivity = None,
                reassigningParticipantValidationResult = UnassignmentValidationResult
                  .ReassigningParticipantValidationResult(EitherT.pure(()), Nil),
              )
            )
          )
    } yield UnassignmentValidationResult(
      unassignmentData =
        UnassignmentData(parsedRequest.fullViewTree, parsedRequest.requestTimestamp),
      rootHash = parsedRequest.rootHash,
      hostedConfirmingParties = hostedConfirmingParties,
      isReassigningParticipant = isReassigningParticipant,
      assignmentExclusivity = reassignmentValidation.assignmentExclusivity,
      commonValidationResult = commonValidationResult,
      reassigningParticipantValidationResult =
        reassignmentValidation.reassigningParticipantValidationResult,
    )
  }
}

private[reassignment] object UnassignmentValidation {

  type ValidationErrorOr[A] = EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    A,
  ]

  private def validationErrorFromUnitEither[A](f: EitherT[FutureUnlessShutdown, A, Unit])(implicit
      ec: ExecutionContext
  ): ValidationErrorOr[Option[A]] = EitherT.right(f.value.map(e => e.swap.toOption))

  class CommonUnassignmentValidator(
      val participantId: ParticipantId,
      val activenessF: FutureUnlessShutdown[ActivenessResult],
      val contractValidator: ContractValidator,
      legacyContractV11StoreCheck: LegacyContractV11StoreCheck,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ) {
    private def checkSubmitterCheckResult(
        parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree]
    ): ValidationErrorOr[Option[ReassignmentValidationError]] = {
      val fullTree = parsedRequest.fullViewTree

      validationErrorFromUnitEither(
        ReassignmentValidation
          .checkSubmitter(
            ReassignmentRef(fullTree.contracts.contractIds.toSet),
            topologySnapshot = Source(parsedRequest.snapshot.ipsSnapshot),
            submitter = fullTree.submitter,
            participantId = fullTree.submitterMetadata.submittingParticipant,
            stakeholders = fullTree.contracts.stakeholders.all,
          )
      )
    }

    def performValidation(
        parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree]
    ): ValidationErrorOr[UnassignmentValidationResult.CommonValidationResult] = for {
      activenessResult <- EitherT.right(activenessF)
      participantSignatureVerificationResult <- EitherT.right(
        AuthenticationValidator.verifyViewSignature(parsedRequest)
      )
      contractAuthenticationResultF = for {
        _ <- ReassignmentValidation.authenticateContractsAgainstSource(
          contractValidator,
          parsedRequest.fullViewTree,
        )
        _ <- EitherT.fromEither(
          ReassignmentValidation.checkStakeholders(parsedRequest.fullViewTree)
        )
      } yield ()
      storeCheckResult <- validationErrorFromUnitEither(
        ReassignmentValidation.checkContractsAgainstStore(
          legacyContractV11StoreCheck,
          parsedRequest.fullViewTree,
          parsedRequest.fullViewTree.sourceSynchronizer.unwrap.protocolVersion,
        )
      )
      packageVettingErrors <- checkSourcePackagesVetted(
        parsedRequest.fullViewTree,
        Source(parsedRequest.snapshot.ipsSnapshot),
      )
      submitterCheckResult <- checkSubmitterCheckResult(parsedRequest)
      // check multi-synchronizer flag is enabled on the source synchronizer
      multiSynchronizerCheckResult <- validationErrorFromUnitEither(
        ReassignmentValidation
          .checkMultiSynchronizerEnabled(
            topologySnapshot = parsedRequest.snapshot.ipsSnapshot,
            stakeholders = parsedRequest.fullViewTree.stakeholders,
            psid = parsedRequest.fullViewTree.sourceSynchronizer.unwrap,
          )
      )
      replayCheckResult = ReassignmentValidation.checkReplayedReassignment(
        participantId,
        parsedRequest.fullViewTree.submitterMetadata,
        parsedRequest.fullViewTree.sourceSynchronizer.unwrap.protocolVersion,
        isFreshOwnTimelyRequest = parsedRequest.isFreshOwnTimelyRequest,
      )
    } yield UnassignmentValidationResult.CommonValidationResult(
      activenessResult,
      participantSignatureVerificationResult,
      contractAuthenticationResultF,
      packageVettingErrors,
      submitterCheckResult,
      multiSynchronizerCheckResult,
      replayCheckResult,
      storeCheckResult,
    )

    // check the package of the template is vetted
    private def checkSourcePackagesVetted(
        fullTree: FullUnassignmentTree,
        sourceTopology: Source[TopologySnapshot],
    ): ValidationErrorOr[Option[ReassignmentValidationError]] =
      if (fullTree.sourceSynchronizer.unwrap.protocolVersion > ProtocolVersion.v36)
        validationErrorFromUnitEither(
          ReassignmentValidation
            .checkPackagesVetted(
              stakeholders = fullTree.contracts.stakeholders,
              contractIds = fullTree.contracts.contractIds.toSet,
              packageIds = fullTree.contracts.sourcePackageIds.unwrap,
              topologySnapshot = sourceTopology.unwrap,
              synchronizerId = fullTree.sourceSynchronizer.unwrap,
            )
        )
      else
        EitherT.rightT(None)
  }

  final class ReassigningParticipantUnassignmentValidator(
      val participantId: ParticipantId,
      val contractValidator: ContractValidator,
      val getTopologyAtTs: GetTopologyAtTimestamp,
      val reassignmentMetrics: ReassignmentMetrics,
  )(implicit
      val executionContext: ExecutionContext,
      val traceContext: TraceContext,
      errorLoggingContext: ErrorLoggingContext,
  ) {

    /** Returns the assignment exclusivity deadline up to protocol version 36, and None from
      * protocol version 37.
      */
    private def checkAssignmentExclusivity(
        fullTree: FullUnassignmentTree,
        targetPsid: Target[PhysicalSynchronizerId],
        targetTopology: Target[TopologySnapshot],
    ): ValidationErrorOr[Option[Target[CantonTimestamp]]] =
      if (ReassignmentValidation.isAssignmentExclusivityEnforced(targetPsid.unwrap))
        ProcessingSteps
          .getAssignmentExclusivity(targetTopology, fullTree.submitterTargetTimestamp)
          .map(Option(_))
          .leftMap[ReassignmentProcessorError](
            ReassignmentParametersError(targetPsid.unwrap, _)
          )
      else EitherT.rightT(None)

    // check the package of the template is vetted
    private def checkTargetPackagesVetted(
        fullTree: FullUnassignmentTree,
        targetPsid: Target[PhysicalSynchronizerId],
        targetTopology: Target[TopologySnapshot],
    ): ValidationErrorOr[Option[ReassignmentValidationError]] =
      validationErrorFromUnitEither(
        ReassignmentValidation.checkPackagesVetted(
          stakeholders = fullTree.contracts.stakeholders,
          contractIds = fullTree.contracts.contractIds.toSet,
          packageIds = fullTree.contracts.targetPackageIds.unwrap,
          topologySnapshot = targetTopology.unwrap,
          synchronizerId = targetPsid.unwrap,
        )
      )

    // check the declared reassigning participants are included in the computed ones and sufficient
    // check all stakeholders are hosted on active participants
    private def checkReassigningParticipants(
        parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree],
        targetTopology: Target[TopologySnapshot],
    ): ValidationErrorOr[Option[ReassignmentValidationError]] =
      EitherT
        .right(
          new ReassigningParticipantsComputation(
            parsedRequest.fullViewTree.contracts.stakeholders,
            Source(parsedRequest.snapshot.ipsSnapshot),
            targetTopology,
          ).checkSufficient(
            parsedRequest.fullViewTree.reassigningParticipants,
            ReassignmentRef(parsedRequest.fullViewTree.contracts.contractIds.toSet),
          ).value
        )
        .map(_.swap.toOption)

    private def computeReassigningParticipantValidationResult(
        parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree],
        targetPsid: Target[PhysicalSynchronizerId],
        targetTopology: Target[TopologySnapshot],
    ): ValidationErrorOr[ReassigningParticipantValidationResult] =
      for {
        participantsErrors <- checkReassigningParticipants(parsedRequest, targetTopology)
        packageVettingErrors <- checkTargetPackagesVetted(
          parsedRequest.fullViewTree,
          targetPsid,
          targetTopology,
        )
        // check multi-synchronizer flag is enabled on the target synchronizer
        multiSynchronizerCheckResult <- validationErrorFromUnitEither(
          ReassignmentValidation
            .checkMultiSynchronizerEnabled(
              topologySnapshot = targetTopology.unwrap,
              stakeholders = parsedRequest.fullViewTree.stakeholders,
              psid = targetPsid.unwrap,
            )
        )

        contractSerializationErrors <- validationErrorFromUnitEither(
          ReassignmentValidation.validateMaxSerializationVersion(
            parsedRequest.fullViewTree.reassignmentRef,
            targetPsid,
            parsedRequest.fullViewTree.contracts,
          )
        )

      } yield {
        val contractAuthenticationResultF =
          ReassignmentValidation.authenticateContractsAgainstTarget(
            contractValidator,
            parsedRequest.fullViewTree,
          )
        ReassigningParticipantValidationResult(
          contractAuthenticationResultF,
          Seq(
            participantsErrors,
            packageVettingErrors,
            multiSynchronizerCheckResult,
            contractSerializationErrors,
          ).flatten,
        )
      }

    private def recordLocalTargetTsLag(
        fullViewTree: FullUnassignmentTree,
        targetTopology: Target[TopologySnapshot],
    ): Unit = {
      val lag = fullViewTree.submitterTargetTimestamp.unwrap - targetTopology.unwrap.timestamp
      reassignmentMetrics.localTargetTimestampLag.update(math.max(0L, lag.toMillis))(
        ReassignmentMetrics.synchronizers(
          fullViewTree.sourceSynchronizer.map(_.logical),
          fullViewTree.targetSynchronizer.map(_.logical),
        )
      )
    }

    def performValidations(
        parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree]
    ): ValidationErrorOr[ReassigningParticipantValidation] = {
      val fullViewTree = parsedRequest.fullViewTree
      val declaredTarget = fullViewTree.targetSynchronizer

      (for {
        targetPsid <- EitherT.fromEither[FutureUnlessShutdown](
          declaredTarget.unwrap
            .parseAsPhysical()
            .map(Target(_))
            .leftMap[ReassignmentValidationError] { reason =>
              val error = UnsupportedProtocolVersion(declaredTarget.unwrap, reason)
              SyncServiceAlarm.Warn(error.message).report()
              error
            }
        )
        approximateTargetSnapshot <- getTopologyAtTs
          .getTargetApproximateSnapshot(targetPsid)
          .leftMap[ReassignmentValidationError](identity)
      } yield (targetPsid, approximateTargetSnapshot))
        .biflatMap(
          unknownTarget =>
            // Return a validation error rather than a processing error to not halt processing
            EitherT.pure[FutureUnlessShutdown, ReassignmentProcessorError](
              ReassigningParticipantValidation(
                assignmentExclusivity = None,
                reassigningParticipantValidationResult = ReassigningParticipantValidationResult(
                  contractAuthenticationResultF = EitherT.pure(()),
                  errors = Seq(unknownTarget),
                ),
              )
            ),
          { case (targetPsid, approximateTargetSnapshot) =>
            recordLocalTargetTsLag(fullViewTree, approximateTargetSnapshot)
            for {
              assignmentExclusivity <- checkAssignmentExclusivity(
                fullViewTree,
                targetPsid,
                approximateTargetSnapshot,
              )
              reassigningParticipantValidationResult <-
                computeReassigningParticipantValidationResult(
                  parsedRequest,
                  targetPsid,
                  approximateTargetSnapshot,
                )
            } yield ReassigningParticipantValidation(
              assignmentExclusivity,
              reassigningParticipantValidationResult,
            )
          },
        )
    }

  }

  /** @param assignmentExclusivity
    *   before this time (measured on the target synchronizer), only the submitter of the
    *   unassignment can initiate the assignment; None when the target synchronizer runs protocol
    *   version 37 or higher, or when its topology is unknown
    */
  private[reassignment] final case class ReassigningParticipantValidation(
      assignmentExclusivity: Option[Target[CantonTimestamp]],
      reassigningParticipantValidationResult: UnassignmentValidationResult.ReassigningParticipantValidationResult,
  )
}
