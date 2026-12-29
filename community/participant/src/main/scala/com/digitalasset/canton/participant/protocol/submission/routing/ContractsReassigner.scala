// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.submission.routing

import cats.data.EitherT
import cats.syntax.eq.*
import com.digitalasset.canton.error.TransactionRoutingError
import com.digitalasset.canton.error.TransactionRoutingError.AutomaticReassignmentForTransactionFailure
import com.digitalasset.canton.ledger.participant.state.{
  RoutingSynchronizerState,
  SubmitterInfo,
  SynchronizerRank,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentProcessingSteps.{
  AssignmentSubmissionFailure,
  AssignmentSubmissionUnknown,
  AssignmentSubmitted,
}
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentProcessingSteps.{
  UnassignmentSubmissionFailure,
  UnassignmentSubmissionUnknown,
  UnassignmentSubmitted,
}
import com.digitalasset.canton.participant.protocol.reassignment.{
  ReassignmentOrigin,
  ReassignmentSubmissionInfo,
}
import com.digitalasset.canton.participant.sync.ConnectedSynchronizersLookup
import com.digitalasset.canton.platform.apiserver.services.command.SubmissionAccounting
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{EitherTUtil, MonadUtil}
import com.digitalasset.canton.{LfPackageId, LfSubmissionId}

import java.util.UUID
import scala.concurrent.ExecutionContext

private[routing] class ContractsReassigner(
    connectedSynchronizers: ConnectedSynchronizersLookup,
    submittingParticipant: ParticipantId,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContext)
    extends NamedLogging {
  def reassign(
      synchronizerRankTarget: SynchronizerRank,
      submitterInfo: SubmitterInfo,
      synchronizerState: RoutingSynchronizerState,
      accounting: SubmissionAccounting,
      validatedContractPackageIds: Map[LfContractId, Set[LfPackageId]],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TransactionRoutingError, Unit] =
    if (synchronizerRankTarget.reassignments.nonEmpty) {
      val targetPsid = synchronizerRankTarget.synchronizerId
      logger.info(
        s"Automatic transaction reassignment to synchronizer $targetPsid"
      )

      for {
        targetTopology <- EitherT.fromEither[FutureUnlessShutdown](
          synchronizerState.getTopologySnapshotFor(targetPsid)
        )

        // This should not fire because LAPI ensures that submission id is non-empty:
        // if empty, a UUID is generated
        submissionId <- EitherT.fromEither(
          submitterInfo.submissionId.toRight(
            TransactionRoutingError.MalformedInputErrors.InvalidSubmissionId
              .Error(submissionId = "", issue = "Submission id must not be empty")
          )
        )

        /*
          The submission id of the automatic reassignments is:
            submissionId-(a|u)random
          where
            submissionId is the submissionId of the command
            a|u: a assignment, u for unassignment
            random is a UUID without the - (the same uuid is used for the unassignment and the assignment)
          To ensure that the whole string can fit into a submission id (255 characters), we check that the provided
          submission id as length at most 221 = 255 - 32 - 1 - 1.
         */
        _ <- EitherTUtil.condUnitET[FutureUnlessShutdown](
          submissionId.length <= 221,
          TransactionRoutingError.MalformedInputErrors.InvalidSubmissionId.Error(
            submissionId = submissionId,
            issue =
              "The length of the submission id of a command requiring automatic reassignments should be at most 221 characters.",
          ),
        )

        _ <- {
          val allCids = synchronizerRankTarget.reassignments.values.flatten.toSet
          val missing = allCids -- validatedContractPackageIds.keySet
          EitherTUtil.condUnitET[FutureUnlessShutdown](
            missing.isEmpty,
            TransactionRoutingError.AutomaticReassignmentForTransactionFailure.Failed(
              s"Contracts without validation packages detected: $missing"
            ),
          )
        }

        // The source topology is read from a map, not recomputed. Each batch only submits its
        // reassignment.
        // Unbounded parallelism: there is one batch per distinct (submitter, source synchronizer,
        // stakeholders). Each batch is a full reassignment: an unassignment and an assignment,
        // each awaited. The number of batches is not capped here.
        // TODO(#39268): decide whether automatic reassignments need a limit and a setting of
        // their own.
        _ <- MonadUtil.parTraverseUnbounded_(
          synchronizerRankTarget.reassignments.toSeq
        ) { case ((lfParty, sourceSynchronizerId, _), cids) =>
          val randomSuffix = UUID.randomUUID().toString.replace("-", "")

          def reassignmentSubmissionInfo(isUnassigned: Boolean) = {
            val kind = if (isUnassigned) "u" else "a"

            ReassignmentSubmissionInfo(
              submitter = lfParty,
              submittingParticipant = submittingParticipant,
              commandId = submitterInfo.commandId,
              submissionId = Some(
                LfSubmissionId.assertFromString(
                  s"$submissionId-$kind$randomSuffix"
                )
              ),
              userId = submitterInfo.userId,
              workflowId = None,
              origin = ReassignmentOrigin.Automatic,
            )
          }

          for {
            sourceTopology <- EitherT.fromEither[FutureUnlessShutdown](
              synchronizerState.getTopologySnapshotFor(sourceSynchronizerId)
            )

            // We check above all reassigned contracts are validated
            validatedContractIds = validatedContractPackageIds.view
              .filterKeys(cids.contains)
              .toMap

            _ <- perform(
              Source(sourceSynchronizerId),
              Source(sourceTopology),
              Target(targetPsid),
              Target(targetTopology),
              Source(reassignmentSubmissionInfo(isUnassigned = true)),
              Target(reassignmentSubmissionInfo(isUnassigned = false)),
              validatedContractIds,
              accounting,
            )
          } yield ()
        }
      } yield ()
    } else {
      EitherT.pure[FutureUnlessShutdown, TransactionRoutingError](())
    }

  private def perform(
      sourceSynchronizerId: Source[PhysicalSynchronizerId],
      sourceTopology: Source[TopologySnapshot],
      targetSynchronizerId: Target[PhysicalSynchronizerId],
      targetTopology: Target[TopologySnapshot],
      unassignmentSubmissionInfo: Source[ReassignmentSubmissionInfo],
      assignmentSubmissionInfo: Target[ReassignmentSubmissionInfo],
      validatedContractIds: Map[LfContractId, Set[LfPackageId]],
      accounting: SubmissionAccounting,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TransactionRoutingError, Unit] = {
    val reassignment = for {
      sourceSynchronizer <- EitherT.fromEither[FutureUnlessShutdown](
        connectedSynchronizers
          .get(sourceSynchronizerId.unwrap)
          .toRight("Not connected to the source synchronizer")
      )

      targetSynchronizer <- EitherT.fromEither[FutureUnlessShutdown](
        connectedSynchronizers
          .get(targetSynchronizerId.unwrap)
          .toRight("Not connected to the target synchronizer")
      )

      _unit <- EitherT
        .cond[FutureUnlessShutdown](
          sourceSynchronizer.ready,
          (),
          "The source synchronizer is not ready for submissions",
        )

      unassignmentResult <- sourceSynchronizer
        .submitAutoUnassignments(
          unassignmentSubmissionInfo.value,
          validatedContractIds,
          targetSynchronizerId,
          sourceTopology,
          accounting,
        )
        .semiflatMap(Predef.identity)
        .leftMap(_.toString)
      unassignmentSubmitted <- EitherT.fromEither[FutureUnlessShutdown](unassignmentResult match {
        case submitted: UnassignmentSubmitted => Right(submitted)
        case UnassignmentSubmissionFailure(cause) =>
          Left(s"The unassignment was not sequenced${cause.fold("")(status => s": $status")}")
        case UnassignmentSubmissionUnknown(maxSequencingTime) =>
          Left(
            s"The outcome of the unassignment is unknown until its max sequencing time $maxSequencingTime"
          )
      })
      unassignmentStatus <- EitherT.right[String](
        FutureUnlessShutdown.outcomeF(unassignmentSubmitted.unassignmentCompletionF)
      )
      _unassignmentApprove <- EitherT.cond[FutureUnlessShutdown](
        unassignmentStatus.code === com.google.rpc.Code.OK_VALUE,
        (),
        s"The unassignment for ${unassignmentSubmitted.reassignmentId} failed with status $unassignmentStatus",
      )

      _unit <- EitherT
        .cond[FutureUnlessShutdown](
          targetSynchronizer.ready,
          (),
          "The target synchronizer is not ready for submission",
        )

      assignmentResult <- targetSynchronizer
        .submitAssignments(
          assignmentSubmissionInfo.value,
          unassignmentSubmitted.reassignmentId,
          targetTopology,
          accounting,
        )
        .leftMap[String](err => s"Assignment failed with error $err")
        .semiflatMap(Predef.identity)
      assignmentSubmitted <- EitherT.fromEither[FutureUnlessShutdown](assignmentResult match {
        case submitted: AssignmentSubmitted => Right(submitted)
        case AssignmentSubmissionFailure(cause) =>
          Left(
            s"The assignment for ${unassignmentSubmitted.reassignmentId} was not sequenced${cause
                .fold("")(status => s": $status")}"
          )
        case AssignmentSubmissionUnknown(maxSequencingTime) =>
          Left(
            s"The outcome of the assignment for ${unassignmentSubmitted.reassignmentId} is unknown until its max sequencing time $maxSequencingTime"
          )
      })

      assignmentStatus <- EitherT.right[String](
        FutureUnlessShutdown.outcomeF(assignmentSubmitted.assignmentCompletionF)
      )
      _assignmentApprove <- EitherT.cond[FutureUnlessShutdown](
        assignmentStatus.code === com.google.rpc.Code.OK_VALUE,
        (),
        s"The assignment for ${unassignmentSubmitted.reassignmentId} failed with verdict $assignmentStatus",
      )
    } yield ()

    EitherT(reassignment.value.transformOnShutdown(Left("Application is shutting down")))
      .leftMap[TransactionRoutingError](str =>
        AutomaticReassignmentForTransactionFailure.Failed(str)
      )
  }
}
