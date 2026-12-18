// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import com.daml.metrics.api.MetricsContext
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.{ProcessingTimeout, TestingConfigInternal}
import com.digitalasset.canton.crypto.{SynchronizerCryptoClient, SynchronizerSnapshotSyncCryptoApi}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.data.ViewType.UnassignmentViewType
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
import com.digitalasset.canton.participant.store.memory.PackageMetadataView
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend.TrafficRegistration
import com.digitalasset.canton.protocol.StaticSynchronizerParameters
import com.digitalasset.canton.protocol.messages.DefaultOpenEnvelope
import com.digitalasset.canton.sequencing.client.SequencerClient
import com.digitalasset.canton.sequencing.protocol.{Batch, MediatorGroupRecipient}
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.{ParticipantId, PhysicalSynchronizerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator
import com.digitalasset.canton.util.ReassignmentTag.Source
import com.digitalasset.canton.version.ProtocolVersion

import scala.concurrent.ExecutionContext

class UnassignmentProcessor private (
    private val unassignmentSteps: UnassignmentProcessingSteps,
    synchronizerId: Source[PhysicalSynchronizerId],
    override val participantId: ParticipantId,
    staticSynchronizerParameters: Source[StaticSynchronizerParameters],
    reassignmentCoordination: ReassignmentCoordination,
    inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
    ephemeral: SyncEphemeralState,
    synchronizerCrypto: SynchronizerCryptoClient,
    contractValidator: ContractValidator,
    seedGenerator: SeedGenerator,
    sequencerClient: SequencerClient,
    clock: Clock,
    override protected val timeouts: ProcessingTimeout,
    sourceProtocolVersion: Source[ProtocolVersion],
    reassignmentMetrics: ReassignmentMetrics,
    participantNodeParameters: ParticipantNodeParameters,
    loggerFactory: NamedLoggerFactory,
    futureSupervisor: FutureSupervisor,
    override val testingConfig: TestingConfigInternal,
    promiseFactory: PromiseUnlessShutdownFactory,
    trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
    packageMetadataView: PackageMetadataView,
)(implicit ec: ExecutionContext)
    extends ProtocolProcessor[
      UnassignmentProcessingSteps.SubmissionParam,
      UnassignmentProcessingSteps.SubmissionResult,
      UnassignmentViewType,
      ReassignmentProcessorError,
    ](
      new UnassignmentProcessingSteps(
        synchronizerId,
        participantId,
        reassignmentCoordination,
        synchronizerCrypto,
        seedGenerator,
        staticSynchronizerParameters,
        contractValidator,
        LegacyContractV11StoreCheck(ephemeral.contractStore, participantNodeParameters),
        clock,
        sourceProtocolVersion,
        reassignmentMetrics,
        participantNodeParameters,
        packageMetadataView,
        loggerFactory,
      ),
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
      synchronizerId: Source[PhysicalSynchronizerId],
      participantId: ParticipantId,
      staticSynchronizerParameters: Source[StaticSynchronizerParameters],
      reassignmentCoordination: ReassignmentCoordination,
      inFlightSubmissionSynchronizerTracker: InFlightSubmissionSynchronizerTracker,
      ephemeral: SyncEphemeralState,
      synchronizerCrypto: SynchronizerCryptoClient,
      contractValidator: ContractValidator,
      seedGenerator: SeedGenerator,
      sequencerClient: SequencerClient,
      clock: Clock,
      timeouts: ProcessingTimeout,
      sourceProtocolVersion: Source[ProtocolVersion],
      reassignmentMetrics: ReassignmentMetrics,
      participantNodeParameters: ParticipantNodeParameters,
      loggerFactory: NamedLoggerFactory,
      futureSupervisor: FutureSupervisor,
      testingConfig: TestingConfigInternal,
      promiseFactory: PromiseUnlessShutdownFactory,
      trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
      packageMetadataView: PackageMetadataView,
  )(implicit ec: ExecutionContext) = this(
    new UnassignmentProcessingSteps(
      synchronizerId,
      participantId,
      reassignmentCoordination,
      synchronizerCrypto,
      seedGenerator,
      staticSynchronizerParameters,
      contractValidator,
      LegacyContractV11StoreCheck(ephemeral.contractStore, participantNodeParameters),
      clock,
      sourceProtocolVersion,
      reassignmentMetrics,
      participantNodeParameters,
      packageMetadataView,
      loggerFactory,
    ),
    synchronizerId,
    participantId,
    staticSynchronizerParameters,
    reassignmentCoordination,
    inFlightSubmissionSynchronizerTracker,
    ephemeral,
    synchronizerCrypto,
    contractValidator,
    seedGenerator,
    sequencerClient,
    clock,
    timeouts,
    sourceProtocolVersion,
    reassignmentMetrics,
    participantNodeParameters,
    loggerFactory,
    futureSupervisor,
    testingConfig,
    promiseFactory,
    trafficEnforcementBackendO,
    packageMetadataView,
  )

  override protected def metricsContextForSubmissionParam(
      submissionParam: UnassignmentProcessingSteps.SubmissionParam
  ): MetricsContext =
    MetricsContext(
      "user-id" -> submissionParam.submissionInfo.userId,
      "type" -> "unassignment",
    )

  override protected def registerTrafficCost(
      submissionParam: UnassignmentProcessingSteps.SubmissionParam,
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

  def buildSubmissionBatch(
      submissionParam: UnassignmentProcessingSteps.SubmissionParam,
      mediator: MediatorGroupRecipient,
      recentSnapshot: SynchronizerSnapshotSyncCryptoApi,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Batch[DefaultOpenEnvelope]] =
    unassignmentSteps
      .buildSubmissionData(
        submissionParam,
        mediator,
        ephemeral,
        recentSnapshot,
        sequencerClient.generateMaxSequencingTime,
      )
      .map(data => Batch.of(unassignmentSteps.protocolVersion.unwrap, data.messages*))
}
