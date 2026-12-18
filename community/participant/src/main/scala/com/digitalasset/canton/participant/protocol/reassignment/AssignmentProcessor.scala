// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import cats.syntax.functor.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.ReassignmentCounter
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.{ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.{SynchronizerCryptoClient, SynchronizerSnapshotSyncCryptoApi}
import com.digitalasset.canton.data.ViewType.AssignmentViewType
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ContractReassignment,
  ContractsReassignmentBatch,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, PromiseUnlessShutdownFactory}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.metrics.ReassignmentMetrics
import com.digitalasset.canton.participant.protocol.ProtocolProcessor
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.ReassignmentProcessorError
import com.digitalasset.canton.participant.protocol.submission.{
  InFlightSubmissionSynchronizerTracker,
  SeedGenerator,
}
import com.digitalasset.canton.participant.protocol.validation.LegacyContractV11StoreCheck
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend.TrafficRegistration
import com.digitalasset.canton.protocol.messages.DefaultOpenEnvelope
import com.digitalasset.canton.protocol.{
  ContractInstance,
  ReassignmentId,
  StaticSynchronizerParameters,
}
import com.digitalasset.canton.sequencing.client.SequencerClient
import com.digitalasset.canton.sequencing.protocol.{Batch, MediatorGroupRecipient}
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext

class AssignmentProcessor private (
    private val assignmentSteps: AssignmentProcessingSteps,
    override val participantId: ParticipantId,
    inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
    ephemeral: SyncEphemeralState,
    synchronizerCrypto: SynchronizerCryptoClient,
    sequencerClient: SequencerClient,
    clock: Clock,
    override protected val timeouts: ProcessingTimeout,
    loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
    override val testingConfig: TestingConfigInternal,
    promiseFactory: PromiseUnlessShutdownFactory,
    trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
)(implicit ec: ExecutionContext)
    extends ProtocolProcessor[
      AssignmentProcessingSteps.SubmissionParam,
      AssignmentProcessingSteps.SubmissionResult,
      AssignmentViewType,
      ReassignmentProcessorError,
    ](
      assignmentSteps,
      inFlightSubmissionSynchronizerTracker,
      ephemeral,
      synchronizerCrypto,
      sequencerClient,
      clock,
      loggerFactory,
      futureSupervisor,
      promiseFactory,
    ) {
  def this(
      synchronizerId: Target[PhysicalSynchronizerId],
      participantId: ParticipantId,
      staticSynchronizerParameters: Target[StaticSynchronizerParameters],
      reassignmentCoordination: ReassignmentCoordination,
      inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
      ephemeral: SyncEphemeralState,
      synchronizerCrypto: SynchronizerCryptoClient,
      contractValidator: ContractValidator,
      seedGenerator: SeedGenerator,
      sequencerClient: SequencerClient,
      clock: Clock,
      timeouts: ProcessingTimeout,
      targetProtocolVersion: Target[ProtocolVersion],
      reassignmentMetrics: ReassignmentMetrics,
      participantNodeParameters: ParticipantNodeParameters,
      loggerFactory: NamedLoggerFactory,
      futureSupervisor: FutureSupervisor,
      testingConfig: TestingConfigInternal,
      promiseFactory: PromiseUnlessShutdownFactory,
      trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
  )(implicit ec: ExecutionContext) = this(
    new AssignmentProcessingSteps(
      synchronizerId,
      participantId,
      reassignmentCoordination,
      synchronizerCrypto,
      seedGenerator,
      contractValidator,
      LegacyContractV11StoreCheck(ephemeral.contractStore, participantNodeParameters),
      staticSynchronizerParameters,
      clock,
      targetProtocolVersion,
      reassignmentMetrics,
      participantNodeParameters,
      loggerFactory,
    ),
    participantId,
    inFlightSubmissionSynchronizerTracker,
    ephemeral,
    synchronizerCrypto,
    sequencerClient,
    clock,
    timeouts,
    loggerFactory,
    futureSupervisor,
    testingConfig,
    promiseFactory,
    trafficEnforcementBackendO,
  )

  override protected def metricsContextForSubmissionParam(
      submissionParam: AssignmentProcessingSteps.SubmissionParam
  ): MetricsContext =
    MetricsContext(
      "user-id" -> submissionParam.submissionInfo.userId,
      "type" -> "assignment",
    )

  override protected def registerTrafficCost(
      submissionParam: AssignmentProcessingSteps.SubmissionParam,
      trafficCost: Long,
      maxSequencingTime: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, RpcError, Option[TrafficRegistration]] =
    ReassignmentProcessingSteps.registerWithTrafficEnforcement(
      trafficEnforcementBackendO,
      submissionParam.submissionInfo,
      submissionParam.accounting,
      trafficCost,
      maxSequencingTime,
      logger,
    )

  override protected def releaseTrafficRegistration(registration: TrafficRegistration)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Unit] =
    trafficEnforcementBackendO.fold(FutureUnlessShutdown.unit)(
      _.releaseSubmission(
        registration.changeId,
        registration.submissionId,
        registration.registrationId,
      )
    )

  /** Builds a submission batch for cost estimation.
    *
    * Note: This method is intended for cost estimation purposes only
    *
    * @param contracts
    *   A collection of contracts with common stakeholders.
    */
  def buildSubmissionBatchForCostEstimation(
      submissionInfo: ReassignmentSubmissionInfo,
      contracts: Seq[ContractInstance],
      sourceSynchronizer: Source[PhysicalSynchronizerId],
      sourceSnapshot: Source[TopologySnapshot],
      mediator: MediatorGroupRecipient,
      recentSnapshot: SynchronizerSnapshotSyncCryptoApi,
      unassignmentTs: CantonTimestamp,
      counter: ReassignmentCounter,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Batch[DefaultOpenEnvelope]] =
    for {
      batch <- EitherT
        .fromEither(ContractsReassignmentBatch.create(contracts.map { contract =>
          ContractReassignment(
            contract,
            // As this is not using source/target validation package ids it must only be used for cost estimation.
            Source(contract.templateId.packageId),
            Target(contract.templateId.packageId),
            counter,
          )
        }))
        .leftMap(err =>
          UnassignmentProcessorError.AutomaticAssignmentError(s"Failed to build assignment: $err")
        )

      reassignmentId = ReassignmentId(
        Source(sourceSynchronizer.unwrap.logical),
        Target(assignmentSteps.psid.unwrap.logical),
        unassignmentTs,
        batch.contractIdCounters.toMap.forgetNE,
      )

      reassigningParticipants <- new ReassigningParticipantsComputation(
        stakeholders = batch.stakeholders,
        sourceTopology = sourceSnapshot,
        targetTopology = Target(recentSnapshot.ipsSnapshot),
      ).compute.leftMap(_.toSubmissionValidationError)

      data <- assignmentSteps.buildSubmissionData(
        reassignmentId,
        submissionInfo,
        batch,
        sourceSynchronizer.map(_.opaque),
        mediator,
        reassigningParticipants,
        unassignmentTs,
        batch.stakeholders,
        recentSnapshot,
        ephemeral.sessionKeyStore,
        sequencerClient.generateMaxSequencingTime,
      )

    } yield Batch.of(assignmentSteps.protocolVersion.unwrap, data.messages*)

}
