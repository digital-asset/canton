// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.functor.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ContractsReassignmentBatch,
  ReassignmentSubmitterMetadata,
}
import com.digitalasset.canton.ledger.participant.state.{
  AcsChangeFactory,
  CompletionInfo,
  Reassignment,
  ReassignmentInfo,
  SequencedEventUpdate,
  Update,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.protocol.ProcessingSteps.InternalContractIds
import com.digitalasset.canton.participant.protocol.conflictdetection.{ActivenessResult, CommitSet}
import com.digitalasset.canton.participant.protocol.validation.AuthenticationError
import com.digitalasset.canton.participant.store.PersistedContractInstance
import com.digitalasset.canton.protocol.{ReassignmentId, RootHash, UpdateId}
import com.digitalasset.canton.topology.{OpaquePhysicalSynchronizerId, SynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.{LfPartyId, checked}

import AssignmentValidationResult.*

final case class AssignmentValidationResult private[reassignment] (
    rootHash: RootHash,
    contracts: ContractsReassignmentBatch,
    submitterMetadata: ReassignmentSubmitterMetadata,
    reassignmentId: ReassignmentId,
    sourcePsid: Source[OpaquePhysicalSynchronizerId],
    unassignmentTs: CantonTimestamp,
    hostedConfirmingParties: Set[LfPartyId],
    isReassigningParticipant: Boolean,
    commonValidationResult: CommonValidationResult,
    reassigningParticipantValidationResult: ReassigningParticipantValidationResult,
    loggerFactory: NamedLoggerFactory,
) extends ReassignmentValidationResult
    with NamedLogging {

  override def activenessResultIsSuccessful: Boolean = {

    // The activeness check is performed at request time and may flag the reassignmentId as inactive
    // if the unassignment is still in progress. This covers two cases:
    //   Case 1: the unassignment data is still not available at validation time. If the activeness check flags the reassignmentId as inactive
    //          but the reassignment cache indicates it is known and the assignment is not yet completed, the activeness check can be considered valid.
    //           Nevertheless, since the unassignment data is not yet available, we will send an abstain
    //   Case 2: once the unassignment is complete, its data becomes available in the reassignment cache,
    //           so the data only becomes available after the check. We tolerate the inactive flag here
    //           so that we approve.
    // On a non-reassigning participant, the reassignmentId is always flagged as inactive, as the
    // participant does not store the unassignment data. Since isAssignmentCompleted is false there,
    // only the contract activeness is taken into account.
    // The only inactive case we must not tolerate is an actually completed assignment, hence the
    // isAssignmentCompleted guard. The contract activeness must still be successful on its own.
    // TODO(#12871): Once the reassignment store becomes prunable, a completed-and-pruned
    //   reassignment will be reported as UnassignmentDataNotFound, indistinguishable from one
    //   that was never seen. With this guard, isAssignmentCompleted would then be false and we
    //   would wrongly treat it as active (isReassignmentActive = true) instead of rejecting.
    val isReassignmentActive: Boolean =
      !reassigningParticipantValidationResult.isAssignmentCompleted &&
        commonValidationResult.activenessResult.inactiveReassignments.contains(reassignmentId)
        && commonValidationResult.activenessResult.contracts.isSuccessful

    commonValidationResult.activenessResult.isSuccessful || isReassignmentActive
  }

  override protected def requestDescription: String = "Assignment request"

  private[reassignment] def commitSet(storedInReassignmentStore: Boolean) =
    CommitSet.createForAssignment(
      reassignmentId,
      contracts.contracts,
      sourcePsid.map(_.logical),
      completeReassignmentInStore = storedInReassignmentStore,
    )

  /** Returns a factory for the assignment event. The factory must only be applied once the assigned
    * contracts are persisted in the contract store, since the event carries their internal contract
    * ids.
    *
    * @param targetSynchronizer
    *   the synchronizer the contracts are assigned to
    * @param shouldEmitCompletion
    *   whether the event carries the command completion of the submitting participant
    * @param recordTime
    *   record time of the assignment
    * @param trafficCost
    *   traffic cost of the assignment
    * @param storedInReassignmentStore
    *   whether the reassignment was recorded in the reassignment store, emitted as
    *   `isReassigningParticipant`
    */
  private[reassignment] def createReassignmentAccepted(
      targetSynchronizer: Target[SynchronizerId],
      shouldEmitCompletion: Boolean,
      recordTime: CantonTimestamp,
      trafficCost: NonNegativeLong,
      storedInReassignmentStore: Boolean,
  )(implicit
      traceContext: TraceContext
  ): AcsChangeFactory => InternalContractIds => SequencedEventUpdate = {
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
      (internalContractIds: InternalContractIds) =>
        val reassignment = contracts.contracts.zipWithIndex.map { case (reassign, idx) =>
          Reassignment.Assign(
            reassignmentCounter = reassign.counter.unwrap,
            nodeId = idx,
            persistedContractInstance = PersistedContractInstance(
              internalContractId = checked {
                // the internal contract id must exist since we persisted all the contracts before
                internalContractIds.getOrElse(
                  reassign.contract.contractId,
                  ErrorUtil.invalidState(
                    s"The internal contract id for the assigned contract ${reassign.contract.contractId} was not found"
                  ),
                )
              },
              inst = reassign.contract.inst,
            ),
            representativePackageId = reassign.targetValidationPackageId.unwrap,
          )
        }
        Update.SequencedReassignmentAccepted(
          optCompletionInfo = completionInfo,
          workflowId = submitterMetadata.workflowId,
          updateId = UpdateId.fromRootHash(updateId),
          reassignmentInfo = ReassignmentInfo(
            sourceSynchronizer = sourcePsid.map(_.logical),
            targetSynchronizer = targetSynchronizer,
            submitter = Option(submitterMetadata.submitter),
            reassignmentId = reassignmentId,
            unassignmentRecordTime = unassignmentTs,
            isReassigningParticipant = storedInReassignmentStore,
          ),
          reassignment = Reassignment.Batch(reassignment),
          recordTime = recordTime,
          synchronizerId = targetSynchronizer.unwrap,
          acsChangeFactory = acsChangeFactory,
          traceContext = traceContext,
        )
  }
}

object AssignmentValidationResult {
  final case class CommonValidationResult(
      activenessResult: ActivenessResult,
      participantSignatureVerificationResult: Option[AuthenticationError],
      contractAuthenticationResultF: EitherT[
        FutureUnlessShutdown,
        ReassignmentValidationError,
        Unit,
      ],
      packageVettingResult: Option[ReassignmentValidationError],
      contractSerializationResult: Option[ReassignmentValidationError],
      submitterCheckResult: Option[ReassignmentValidationError],
      reassignmentIdResult: Option[ReassignmentValidationError],
      multiSynchronizerFeatureFlagCheckResult: Option[ReassignmentValidationError],
      replayCheckResult: Option[ReassignmentValidationError],
      storeCheckResult: Option[ReassignmentValidationError],
  ) extends ReassignmentValidationResult.CommonValidationResult

  final case class ReassigningParticipantValidationResult(
      errors: Seq[ReassignmentValidationError]
  ) extends ReassignmentValidationResult.ReassigningParticipantValidationResult {

    // On assignment, the contract authentication against the target package is a common validation performed by all
    // participants. We don't authenticate the contract against the source package as vetting may have changed
    // since the unassignment and we don't want this to block assignment.
    override def contractAuthenticationResultF: EitherT[
      FutureUnlessShutdown,
      ReassignmentValidationError,
      Unit,
    ] = EitherT(FutureUnlessShutdown.pure(Either.unit))

    // We abstain when the unassignment data is not found, as this participant may
    // simply not have processed the unassignment yet.
    override def isAbstain: Boolean = isUnassignmentDataNotFound

    def isUnassignmentDataNotFound: Boolean = errors.exists {
      case AssignmentValidationError.UnassignmentDataNotFound(_) => true
      case _ => false
    }

    def isAssignmentCompleted: Boolean = errors.exists {
      case AssignmentValidationError.AssignmentCompleted(_) => true
      case _ => false
    }
  }
}
