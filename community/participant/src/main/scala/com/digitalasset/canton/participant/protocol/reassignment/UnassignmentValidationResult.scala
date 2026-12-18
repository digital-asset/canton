// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import cats.syntax.functor.*
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ContractsReassignmentBatch,
  ReassignmentSubmitterMetadata,
  UnassignmentData,
}
import com.digitalasset.canton.ledger.participant.state.{
  AcsChangeFactory,
  CompletionInfo,
  Reassignment,
  ReassignmentInfo,
  Update,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.protocol.ProcessingSteps.InternalContractIds
import com.digitalasset.canton.participant.protocol.conflictdetection.{ActivenessResult, CommitSet}
import com.digitalasset.canton.participant.protocol.validation.AuthenticationError
import com.digitalasset.canton.protocol.{ReassignmentId, RootHash, UpdateId}
import com.digitalasset.canton.topology.OpaquePhysicalSynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ReassignmentTag
import com.digitalasset.canton.util.ReassignmentTag.Target

/** @param assignmentExclusivity
  *   before this time (measured on the target synchronizer), only the submitter of the unassignment
  *   can initiate the assignment; set on reassigning participants when the target synchronizer runs
  *   protocol version 36 or lower, None otherwise
  */
final case class UnassignmentValidationResult(
    unassignmentData: UnassignmentData,
    override val rootHash: RootHash,
    hostedConfirmingParties: Set[LfPartyId],
    isReassigningParticipant: Boolean,
    assignmentExclusivity: Option[Target[CantonTimestamp]],
    commonValidationResult: UnassignmentValidationResult.CommonValidationResult,
    reassigningParticipantValidationResult: UnassignmentValidationResult.ReassigningParticipantValidationResult,
) extends ReassignmentValidationResult {
  val submitterMetadata: ReassignmentSubmitterMetadata = unassignmentData.submitterMetadata
  val sourceSynchronizer: ReassignmentTag.Source[OpaquePhysicalSynchronizerId] =
    unassignmentData.sourcePsid
  val targetSynchronizer: Target[OpaquePhysicalSynchronizerId] = unassignmentData.targetPsid
  val stakeholders: Set[LfPartyId] = unassignmentData.stakeholders.all
  val targetTimestamp: Target[CantonTimestamp] = unassignmentData.submitterTargetTimestamp

  override def reassignmentId: ReassignmentId = unassignmentData.reassignmentId

  override def activenessResultIsSuccessful: Boolean =
    commonValidationResult.activenessResult.isSuccessful

  override protected def requestDescription: String = "Unassignment request"

  def contracts: ContractsReassignmentBatch = unassignmentData.contractsBatch

  def commitSet: CommitSet =
    CommitSet.createForUnassignment(contracts, targetSynchronizer, stakeholders)

  /** @param shouldEmitCompletion
    *   whether the event carries the command completion of the submitting participant
    * @param recordTime
    *   record time of the emitted event
    * @param trafficCost
    *   traffic cost reported in the completion of the submitting participant
    * @param storedInReassignmentStore
    *   whether the reassignment was recorded in the reassignment store, emitted as
    *   `isReassigningParticipant`
    */
  def createReassignmentAccepted(
      shouldEmitCompletion: Boolean,
      recordTime: CantonTimestamp,
      trafficCost: NonNegativeLong,
      storedInReassignmentStore: Boolean,
  )(implicit
      traceContext: TraceContext
  ): AcsChangeFactory => InternalContractIds => Update.SequencedReassignmentAccepted = {
    val updateId = rootHash
    val completionInfo =
      Option.when(shouldEmitCompletion)(
        CompletionInfo(
          actAs = List(submitterMetadata.submitter),
          userId = submitterMetadata.userId,
          commandId = submitterMetadata.commandId,
          optDeduplicationPeriod = None,
          submissionId = submitterMetadata.submissionId,
          paidTrafficCost = trafficCost,
        )
      )
    (acsChangeFactory: AcsChangeFactory) =>
      (_: InternalContractIds) =>
        Update.SequencedReassignmentAccepted(
          optCompletionInfo = completionInfo,
          workflowId = submitterMetadata.workflowId,
          updateId = UpdateId.fromRootHash(updateId),
          reassignmentInfo = ReassignmentInfo(
            sourceSynchronizer = sourceSynchronizer.map(_.logical),
            targetSynchronizer = targetSynchronizer.map(_.logical),
            submitter = Option(submitterMetadata.submitter),
            reassignmentId = reassignmentId,
            unassignmentRecordTime = unassignmentData.unassignmentTs,
            isReassigningParticipant = storedInReassignmentStore,
          ),
          reassignment =
            Reassignment.Batch(contracts.contracts.zipWithIndex.map { case (reassign, idx) =>
              Reassignment.Unassign(
                contractId = reassign.contract.contractId,
                templateId = reassign.templateId,
                packageName = reassign.packageName,
                stakeholders = contracts.stakeholders.all,
                assignmentExclusivity = assignmentExclusivity.map(_.unwrap.toLf),
                reassignmentCounter = reassign.counter.unwrap,
                nodeId = idx,
                keyOpt = reassign.contract.contractKeyWithMaintainers,
              )
            }),
          recordTime = recordTime,
          synchronizerId = sourceSynchronizer.unwrap.logical,
          acsChangeFactory = acsChangeFactory,
          traceContext = traceContext,
        )
  }
}

object UnassignmentValidationResult {
  final case class CommonValidationResult(
      activenessResult: ActivenessResult,
      participantSignatureVerificationResult: Option[AuthenticationError],
      contractAuthenticationResultF: EitherT[
        FutureUnlessShutdown,
        ReassignmentValidationError,
        Unit,
      ],
      packageVettingResult: Option[ReassignmentValidationError],
      submitterCheckResult: Option[ReassignmentValidationError],
      multiSynchronizerFeatureFlagCheckResult: Option[ReassignmentValidationError],
      replayCheckResult: Option[ReassignmentValidationError],
      storeCheckResult: Option[ReassignmentValidationError],
  ) extends ReassignmentValidationResult.CommonValidationResult {

    // The contract must be serializable on the source synchronizer
    override val contractSerializationResult: Option[ReassignmentValidationError] = None

    // During unassignment the reassignment id is computed, rather than being passed in
    // so there's no need to validate it.
    def reassignmentIdResult: Option[ReassignmentValidationError] = None
  }

  final case class ReassigningParticipantValidationResult(
      contractAuthenticationResultF: EitherT[
        FutureUnlessShutdown,
        ReassignmentValidationError,
        Unit,
      ],
      errors: Seq[ReassignmentValidationError],
  ) extends ReassignmentValidationResult.ReassigningParticipantValidationResult {
    // These validations read the target topology at this participant's localTargetTs, which may not
    // yet reflect recent topology changes, so we abstain on any failure.
    override def isAbstain: Boolean = true
  }
}
