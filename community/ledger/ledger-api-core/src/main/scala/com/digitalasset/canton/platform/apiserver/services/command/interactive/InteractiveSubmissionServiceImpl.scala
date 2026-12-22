// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command.interactive

import cats.data.EitherT
import cats.syntax.bifunctor.*
import cats.syntax.either.*
import cats.syntax.traverse.*
import com.daml.ledger.api.v2.interactive.interactive_submission_service as proto
import com.daml.ledger.api.v2.interactive.interactive_submission_service.{
  CostEstimation,
  ExecuteSubmissionAndWaitForTransactionResponse,
  ExecuteSubmissionAndWaitResponse,
  ReassignmentCost,
}
import com.daml.ledger.api.v2.transaction_filter.TransactionFormat
import com.daml.ledger.api.v2.update_service.GetUpdateResponse
import com.digitalasset.base.error.ErrorCode.LoggedApiException
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.LfTimestamp
import com.digitalasset.canton.config.{NonNegativeFiniteDuration, PositiveFiniteDuration}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.interactive.InteractiveSubmissionEnricher
import com.digitalasset.canton.ledger.api.services.InteractiveSubmissionService
import com.digitalasset.canton.ledger.api.services.InteractiveSubmissionService.{
  ExecuteRequest,
  PrepareRequest as PrepareRequestInternal,
}
import com.digitalasset.canton.ledger.api.validation.GetPreferredPackagesRequestValidator.PackageVettingRequirements
import com.digitalasset.canton.ledger.api.{PackageReference, Commands as ApiCommands}
import com.digitalasset.canton.ledger.error.groups.CommandExecutionErrors.{
  InteractiveSubmissionExecuteError,
  InteractiveSubmissionPreparationError,
}
import com.digitalasset.canton.ledger.participant.state
import com.digitalasset.canton.ledger.participant.state.SubmissionResult
import com.digitalasset.canton.ledger.participant.state.SyncService.{
  CostEstimateWithReassignments,
  ReassignmentCostEstimation,
  SubmissionCostEstimation,
}
import com.digitalasset.canton.ledger.participant.state.index.ContractStore
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.LoggingContextWithTrace.*
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.PackagePreferenceBackend
import com.digitalasset.canton.platform.apiserver.SubmissionSeed
import com.digitalasset.canton.platform.apiserver.execution.{
  CommandExecutionResult,
  CommandExecutor,
}
import com.digitalasset.canton.platform.apiserver.services.command.CommandServiceImpl.{
  UpdateServices,
  validateRequestTimeout,
}
import com.digitalasset.canton.platform.apiserver.services.command.interactive.codec.ExternalTransactionProcessor
import com.digitalasset.canton.platform.apiserver.services.command.{
  CommandServiceImpl,
  SubmissionAccounting,
  SubmittedExercises,
  TrafficEnforcementBackend,
}
import com.digitalasset.canton.platform.apiserver.services.tracking.SubmissionTracker.SubmissionKey
import com.digitalasset.canton.platform.apiserver.services.tracking.{
  CompletionResponse,
  SubmissionTracker,
}
import com.digitalasset.canton.platform.apiserver.services.{RejectionGenerators, logging}
import com.digitalasset.canton.platform.config.InteractiveSubmissionServiceConfig
import com.digitalasset.canton.protocol.ContractIdSyntax.*
import com.digitalasset.canton.protocol.hash.HashTracer
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, SynchronizerId}
import com.digitalasset.canton.tracing.{Spanning, TraceContext}
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.TryUtil
import com.digitalasset.canton.version.{HashingSchemeVersion, HashingSchemeVersionConverter}
import com.digitalasset.daml.lf.command.ApiCommand
import com.digitalasset.daml.lf.crypto
import io.grpc.Context
import io.opentelemetry.api.trace.Tracer

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

private[apiserver] object InteractiveSubmissionServiceImpl {

  def createApiService(
      updateServices: UpdateServices,
      submissionSyncService: state.SyncService,
      commandExecutor: CommandExecutor,
      metrics: LedgerApiServerMetrics,
      checkOverloaded: TraceContext => Option[state.SubmissionResult],
      interactiveSubmissionEnricher: InteractiveSubmissionEnricher,
      config: InteractiveSubmissionServiceConfig,
      contractStore: ContractStore,
      packagePreferenceBackend: PackagePreferenceBackend,
      transactionSubmissionTracker: SubmissionTracker,
      defaultTrackingTimeout: NonNegativeFiniteDuration,
      maxTrackingTimeout: PositiveFiniteDuration,
      trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
      loggerFactory: NamedLoggerFactory,
  )(implicit
      executionContext: ExecutionContext,
      tracer: Tracer,
  ): InteractiveSubmissionService & AutoCloseable = new InteractiveSubmissionServiceImpl(
    updateServices,
    submissionSyncService,
    commandExecutor,
    metrics,
    checkOverloaded,
    interactiveSubmissionEnricher,
    config,
    contractStore,
    packagePreferenceBackend,
    transactionSubmissionTracker,
    defaultTrackingTimeout = defaultTrackingTimeout,
    maxTrackingTimeout = maxTrackingTimeout,
    trafficEnforcementBackendO = trafficEnforcementBackendO,
    loggerFactory = loggerFactory,
  )

}

private[apiserver] final class InteractiveSubmissionServiceImpl private[services] (
    updateServices: UpdateServices,
    syncService: state.SyncService,
    commandExecutor: CommandExecutor,
    metrics: LedgerApiServerMetrics,
    checkOverloaded: TraceContext => Option[state.SubmissionResult],
    interactiveSubmissionEnricher: InteractiveSubmissionEnricher,
    config: InteractiveSubmissionServiceConfig,
    contractStore: ContractStore,
    packagePreferenceService: PackagePreferenceBackend,
    transactionSubmissionTracker: SubmissionTracker,
    defaultTrackingTimeout: NonNegativeFiniteDuration,
    maxTrackingTimeout: PositiveFiniteDuration,
    trafficEnforcementBackendO: Option[TrafficEnforcementBackend],
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext, tracer: Tracer)
    extends InteractiveSubmissionService
    with AutoCloseable
    with Spanning
    with NamedLogging {

  private val externalTransactionProcessor = new ExternalTransactionProcessor(
    interactiveSubmissionEnricher,
    contractStore,
    syncService,
    config,
    loggerFactory,
  )

  override def prepare(
      request: PrepareRequestInternal
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[proto.PrepareSubmissionResponse] =
    withEnrichedLoggingContext(logging.commands(request.commands)) { implicit loggingContext =>
      logger.info(
        s"Requesting preparation of daml transaction with command ID ${request.commands.commandId}"
      )
      val cmds = request.commands.commands.commands
      // TODO(i20726): make sure this does not leak information
      logger.debug(
        show"Submitted commands for prepare are: ${if (cmds.length > 1) "\n  " else ""}${cmds
            .map {
              case ApiCommand.Create(templateRef, _) =>
                s"create ${templateRef.qualifiedName}"
              case ApiCommand.Exercise(templateRef, _, choiceId, _) =>
                s"exercise @${templateRef.qualifiedName} $choiceId"
              case ApiCommand.ExerciseByKey(templateRef, _, choiceId, _) =>
                s"exerciseByKey @${templateRef.qualifiedName} $choiceId"
              case ApiCommand.CreateAndExercise(templateRef, _, choiceId, _) =>
                s"createAndExercise ${templateRef.qualifiedName} ... $choiceId ..."
            }
            .map(_.singleQuoted)
            .toSeq
            .mkString("\n  ")}"
      )

      implicit val errorLoggingContext: ErrorLoggingContext =
        ErrorLoggingContext.fromOption(
          logger,
          loggingContext,
          request.commands.submissionId.map(_.unwrap),
        )

      if (config.enforceSingleRootNode && cmds.length > 1) {
        FutureUnlessShutdown.failed(
          InteractiveSubmissionPreparationError
            .Reject("Preparing multiple commands is currently not supported")
            .asGrpcError
        )
      } else {
        evaluateAndHash(
          SubmissionSeed.generate(syncService.randomOps),
          request.commands,
          request.verboseHashing,
          request.maxRecordTime,
          request.costEstimationHints,
          request.hashingSchemeVersion,
        )
      }
    }

  private def evaluateAndHash(
      submissionSeed: crypto.Hash,
      commands: ApiCommands,
      verboseHashing: Boolean,
      maxRecordTime: Option[LfTimestamp],
      costEstimationHints: Option[CostEstimationHints],
      hashingSchemeVersion: HashingSchemeVersion,
  )(implicit
      loggingContext: LoggingContextWithTrace,
      errorLoggingContext: ErrorLoggingContext,
  ): FutureUnlessShutdown[proto.PrepareSubmissionResponse] = {
    val result: EitherT[FutureUnlessShutdown, RpcError, proto.PrepareSubmissionResponse] = for {
      commandExecutionResult <- withSpan("InteractiveSubmissionService.evaluate") { _ => _ =>
        for {
          synchronizerState <- EitherT.liftF(syncService.getRoutingSynchronizerState)
          result <- commandExecutor
            .execute(
              commands = commands,
              submissionSeed = submissionSeed,
              routingSynchronizerState = synchronizerState,
              forExternallySigned = true,
            )
            .leftFlatMap { errCause =>
              metrics.commands.failedCommandInterpretations.mark()
              EitherT.right[RpcError](
                RejectionGenerators.commandExecutorErrorFUS[CommandExecutionResult](errCause)
              )
            }
        } yield result
      }
      _ <- trafficEnforcementBackendO.traverse(backend =>
        backend.checkAccountSynchronizerPermissions(
          prepareAccounting(backend, commands, commandExecutionResult),
          commandExecutionResult.synchronizerRank.synchronizers,
          TrafficEnforcementBackend.trafficControlEnabled(psid =>
            commandExecutionResult.routingSynchronizerState
              .getTopologySnapshotFor(psid)
              .leftMap(_.cause)
          ),
        )
      )
      hashTracer: HashTracer =
        if (config.enableVerboseHashing && verboseHashing)
          HashTracer.StringHashTracer(traceSubNodes = true)
        else
          HashTracer.NoOp
      prepareResult <- externalTransactionProcessor
        .processPrepare(
          commandExecutionResult,
          commands,
          config.contractLookupParallelism,
          hashTracer,
          maxRecordTime,
          hashingSchemeVersion,
        )
        .leftWiden[RpcError]
      hashingDetails = hashTracer match {
        // If we have a NoOp tracer but verboseHashing was requested, it means it's disabled on the participant
        // Return a message to explain that
        case HashTracer.NoOp if verboseHashing =>
          Some(
            "Verbose hashing is disabled on this participant. Contact the node administrator for more details."
          )
        case HashTracer.NoOp => None
        case stringTracer: HashTracer.StringHashTracer => Some(stringTracer.result)
      }
      // With enforcement on, we estimate for the balance check even when the client disabled estimation.
      estimationHints = costEstimationHints.orElse(
        Option.when(trafficEnforcementBackendO.exists(_.enforceCostOnSubmissions))(
          CostEstimationHints()
        )
      )
      estimations <- estimationHints.traverse(doCostEstimations(commandExecutionResult, _))
      estimate = estimations.fold(CostEstimateWithReassignments.empty) {
        case (transaction, reassignments) =>
          CostEstimateWithReassignments.from(transaction, reassignments)
      }
      _ <- trafficEnforcementBackendO.traverse(trafficEnforcementBackend =>
        trafficEnforcementBackend
          .checkEstimatedCost(
            accounting =
              prepareAccounting(trafficEnforcementBackend, commands, commandExecutionResult),
            estimate = estimate,
            exercisesO = Some(
              SubmittedExercises(commandExecutionResult.commandInterpretationResult.transaction)
            ),
          )
      )
      scale = trafficEnforcementBackendO.fold[Long => Long](x => x)(_.scaleEstimate)
      costEstimation =
        if (costEstimationHints.isEmpty) None
        else
          estimations.map { case (transaction, reassignments) =>
            CostEstimation(
              estimationTimestamp = Some(transaction.estimationTimestamp.toProtoTimestamp),
              confirmationRequestTrafficCostEstimation =
                scale(transaction.confirmationRequestCost.value),
              confirmationResponseTrafficCostEstimation =
                scale(transaction.confirmationResponseCost.value),
              totalTrafficCostEstimation = scale(estimate.total.value),
              reassignmentCosts = toProto(reassignments, scale),
            )
          }
    } yield proto.PrepareSubmissionResponse(
      preparedTransaction = Some(prepareResult.transaction),
      preparedTransactionHash = prepareResult.hash.unwrap,
      hashingSchemeVersion = HashingSchemeVersionConverter.toLAPIProto(prepareResult.hashVersion),
      hashingDetails = hashingDetails,
      costEstimation = costEstimation,
    )

    result.value.map(_.leftMap(_.asGrpcError).toTry).flatMap(FutureUnlessShutdown.fromTry)
  }

  private def prepareAccounting(
      backend: TrafficEnforcementBackend,
      commands: ApiCommands,
      commandExecutionResult: CommandExecutionResult,
  ): SubmissionAccounting =
    SubmissionAccounting.forSubmitter(
      accountId = commands.accountId,
      actAs = commandExecutionResult.commandInterpretationResult.submitterInfo.actAs.toSet,
      adminParty = backend.adminParty,
    )

  private def doCostEstimations(
      commandExecutionResult: CommandExecutionResult,
      costEstimationHints: CostEstimationHints,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    RpcError,
    (SubmissionCostEstimation, Seq[ReassignmentCostEstimation]),
  ] = {
    val submitterInfo = commandExecutionResult.commandInterpretationResult.submitterInfo
    val synchronizerId = commandExecutionResult.synchronizerRank.synchronizerId

    (for {
      estimation <- syncService.estimateTrafficCost(
        synchronizerId = synchronizerId.logical,
        transaction = commandExecutionResult.commandInterpretationResult.transaction,
        transactionMetadata = commandExecutionResult.commandInterpretationResult.transactionMeta,
        submitterInfo = submitterInfo,
        disclosedContracts =
          commandExecutionResult.commandInterpretationResult.processedDisclosedContracts
            .map(contract => contract.contractId -> contract)
            .toList
            .toMap,
        costHints = costEstimationHints,
      )
      reassignEstimations <- syncService.estimateReassignmentCosts(
        synchronizerRank = commandExecutionResult.synchronizerRank,
        submitterInfo = submitterInfo,
        targetSynchronizer = synchronizerId,
      )
    } yield (estimation, reassignEstimations))
      .leftMap(InteractiveSubmissionPreparationError.Reject(_))
      .leftWiden[RpcError]
  }

  private def toProto(
      reassignEstimations: Seq[ReassignmentCostEstimation],
      scale: Long => Long,
  ): Seq[ReassignmentCost] =
    reassignEstimations.map { estimation =>
      ReassignmentCost(
        sourceSynchronizerId = estimation.sourceSynchronizerId.toProtoPrimitive,
        targetSynchronizerId = estimation.targetSynchronizerId.toProtoPrimitive,
        contractIds = estimation.contractIds.map(_.toProtoPrimitive),
        unassignmentRequestTrafficCostEstimation = scale(estimation.unassignmentRequestCost.value),
        unassignmentResponseTrafficCostEstimation =
          scale(estimation.unassignmentResponseCost.value),
        assignmentRequestTrafficCostEstimation = scale(estimation.assignmentRequestCost.value),
        assignmentResponseTrafficCostEstimation = scale(estimation.assignmentResponseCost.value),
        totalReassignmentCostEstimation = scale(estimation.totalCost.value),
      )
    }

  override def close(): Unit = ()

  private def submitIfNotOverloaded(executionResult: CommandExecutionResult)(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[SubmissionResult] =
    checkOverloaded(loggingContext.traceContext) match {
      case Some(submissionResult) => Future.successful(submissionResult)
      case None => submitTransaction(executionResult)
    }

  private def submitTransaction(result: CommandExecutionResult)(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[state.SubmissionResult] = {
    metrics.commands.validSubmissions.mark()
    logger.trace("Submitting transaction to ledger.")
    syncService
      .submitTransaction(
        result.commandInterpretationResult.transaction,
        result.synchronizerRank,
        result.routingSynchronizerState,
        result.commandInterpretationResult.submitterInfo,
        result.commandInterpretationResult.transactionMeta,
        result.commandInterpretationResult.interpretationTimeNanos,
        result.commandInterpretationResult.processedDisclosedContracts,
      )
  }

  private def handleSubmissionResult(result: Try[state.SubmissionResult])(implicit
      loggingContext: LoggingContextWithTrace
  ): Try[Unit] = {
    import state.SubmissionResult.*
    result match {
      case Success(Acknowledged) =>
        logger.debug("Interactive submission acknowledged by sync-service.")
        TryUtil.unit

      case Success(result: SynchronousError) =>
        logger.info(s"Rejected: ${result.description}")
        Failure(result.exception)

      // Do not log again on errors that are logging on creation
      case Failure(error: LoggedApiException) => Failure(error)
      case Failure(error) =>
        logger.info(s"Rejected: ${error.getMessage}")
        Failure(error)
    }
  }

  override def execute(
      executionRequest: ExecuteRequest
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[proto.ExecuteSubmissionResponse] = {
    val commandIdLogging =
      executionRequest.preparedTransaction.metadata
        .flatMap(_.submitterInfo.map(_.commandId))
        .map(logging.commandId)
        .toList

    withEnrichedLoggingContext(
      logging.submissionId(executionRequest.submissionId),
      commandIdLogging *,
    ) { implicit loggingContext =>
      logger.info(
        s"Requesting execution of daml transaction with submission ID ${executionRequest.submissionId}"
      )
      val result = for {
        executionResult <- externalTransactionProcessor.processExecute(executionRequest)
        _ <- EitherT
          .liftF[Future, InteractiveSubmissionExecuteError.Reject, Unit](
            submitIfNotOverloaded(executionResult)
              .transform(handleSubmissionResult)
          )
          .mapK(FutureUnlessShutdown.outcomeK)
      } yield proto.ExecuteSubmissionResponse()

      result.value.map(_.leftMap(_.asGrpcError).toTry).flatMap(FutureUnlessShutdown.fromTry)
    }
  }

  override def getPreferredPackages(
      packageVettingRequirements: PackageVettingRequirements,
      synchronizerId: Option[SynchronizerId],
      vettingValidAt: Option[CantonTimestamp],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[Either[String, (Seq[PackageReference], PhysicalSynchronizerId)]] =
    packagePreferenceService
      .getPreferredPackages(
        packageVettingRequirements = packageVettingRequirements,
        packageFilter = PackagePreferenceBackend.AllowAllPackageIds,
        synchronizerId = synchronizerId,
        vettingValidAt = vettingValidAt,
      )

  private def executeAndWaitInternal(executionRequest: ExecuteRequest)(implicit
      loggingContext: LoggingContextWithTrace
  ): EitherT[FutureUnlessShutdown, InteractiveSubmissionExecuteError.Reject, CompletionResponse] = {
    val commandIdLogging =
      executionRequest.preparedTransaction.metadata
        .flatMap(_.submitterInfo.map(_.commandId))
        .map(logging.commandId)
        .toList

    withEnrichedLoggingContext(
      logging.submissionId(executionRequest.submissionId),
      commandIdLogging *,
    ) { implicit loggingContext =>
      logger.info(
        s"Requesting execution of daml transaction with submission ID ${executionRequest.submissionId}"
      )
      // Capture deadline before thread switching in Future for-comprehension
      val deadlineO = Option(Context.current().getDeadline)
      for {
        executionResult <- externalTransactionProcessor.processExecute(executionRequest)
        commandId = executionResult.commandInterpretationResult.submitterInfo.commandId
        submissionId = executionRequest.submissionId
        nonNegativeTimeout <- EitherT
          .liftF(
            Future.fromTry(
              validateRequestTimeout(
                deadlineO,
                commandId,
                submissionId,
                defaultTrackingTimeout = defaultTrackingTimeout,
                maxTrackingTimeout = maxTrackingTimeout,
              )(errorLoggingContext)
            )
          )
          .mapK(FutureUnlessShutdown.outcomeK)
        completion <- EitherT
          .liftF[Future, InteractiveSubmissionExecuteError.Reject, CompletionResponse](
            transactionSubmissionTracker.track(
              submissionKey = SubmissionKey(
                commandId = commandId,
                submissionId = submissionId,
                userId = executionRequest.userId,
                parties = executionResult.commandInterpretationResult.submitterInfo.actAs.toSet,
              ),
              timeout = nonNegativeTimeout,
              submit = childContext => {
                LoggingContextWithTrace.withNewLoggingContext(
                  loggingContext.entries.contents.toList*
                )(childLoggingContextWithTrace =>
                  FutureUnlessShutdown.outcomeF(
                    submitIfNotOverloaded(executionResult)(childLoggingContextWithTrace)
                      .transform(handleSubmissionResult)
                  )
                )(childContext)
              },
            )(errorLoggingContext, loggingContext.traceContext)
          )
          .mapK(FutureUnlessShutdown.outcomeK)
      } yield completion
    }
  }

  override def executeAndWait(executionRequest: ExecuteRequest)(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[ExecuteSubmissionAndWaitResponse] =
    executeAndWaitInternal(executionRequest)
      .map { completion =>
        proto.ExecuteSubmissionAndWaitResponse(
          completion.completion.updateId,
          completion.completion.offset,
        )
      }
      .value
      .map(_.leftMap(_.asGrpcError).toTry)
      .flatMap(FutureUnlessShutdown.fromTry)

  override def executeAndWaitForTransaction(
      executionRequest: ExecuteRequest,
      transactionFormat: Option[TransactionFormat],
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): FutureUnlessShutdown[ExecuteSubmissionAndWaitForTransactionResponse] = {
    val result = for {
      completionResponse <- executeAndWaitInternal(executionRequest)
      transaction <- EitherT
        .liftF[Future, InteractiveSubmissionExecuteError.Reject, GetUpdateResponse](
          CommandServiceImpl.fetchTransactionFromCompletion(
            resp = completionResponse,
            transactionFormat = transactionFormat,
            updateServices = updateServices,
            logger = logger,
          )
        )
        .mapK(FutureUnlessShutdown.outcomeK)
    } yield proto.ExecuteSubmissionAndWaitForTransactionResponse(
      Some(transaction.getTransaction)
    )

    result.value.map(_.leftMap(_.asGrpcError).toTry).flatMap(FutureUnlessShutdown.fromTry)
  }
}
