// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.client

import cats.data.EitherT
import com.digitalasset.base.error.RpcError
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.concurrent.ExecutionContextIdlenessExecutorService
import com.digitalasset.canton.config.{PositiveFiniteDuration, ProcessingTimeout}
import com.digitalasset.canton.error.GenericCantonRpcError
import com.digitalasset.canton.ledger.error.CommonErrors.ServiceNotRunning
import com.digitalasset.canton.ledger.error.{CommonErrors, LedgerApiErrors}
import com.digitalasset.canton.lifecycle.{FlagCloseable, FutureUnlessShutdown}
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  NamedLoggerFactory,
  NamedLogging,
  TracedLogger,
}
import com.digitalasset.canton.networking.grpc.{
  CantonGrpcUtil,
  GrpcClient,
  GrpcError,
  GrpcManagedChannel,
}
import com.digitalasset.canton.tea.TrafficEnforcementErrors
import com.digitalasset.canton.tea.v1.*
import com.digitalasset.canton.tea.v1.SubmissionAccountingServiceGrpc.SubmissionAccountingServiceStub
import com.digitalasset.canton.tea.v1.TrafficServiceGrpc.TrafficServiceStub
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import io.grpc.inprocess.InProcessChannelBuilder
import io.grpc.protobuf.StatusProto
import io.grpc.{ManagedChannel, StatusRuntimeException}

/** gRPC client to the external traffic service used for local traffic enforcement operations by the
  * participant node. It talks to both the `TrafficService` and the participant-internal
  * `SubmissionAccountingService` over one channel.
  *
  * As part of the proxied traffic service operations, this client handles retries with timeouts and
  * logging. It does not normalize failures: all methods return the raw `GrpcError`, and the caller
  * is responsible for passing it through `normalizeTeaError` before it reaches a Ledger API client.
  *
  * @param channel
  *   The managed channel to the traffic service. This channel is closed when this client is closed.
  */
class RichTrafficServiceClient(
    channel: ManagedChannel,
    override protected val timeouts: ProcessingTimeout,
    accountLookupTimeout: PositiveFiniteDuration,
    override val loggerFactory: NamedLoggerFactory,
) extends FlagCloseable
    with NamedLogging {

  private val serverName: String = "traffic-service"

  private val managedChannel: GrpcManagedChannel =
    GrpcManagedChannel("traffic-service-channel", channel, this, logger)

  private val client: GrpcClient[TrafficServiceStub] =
    GrpcClient.create(managedChannel, TrafficServiceGrpc.stub)

  private val submissionAccountingClient: GrpcClient[SubmissionAccountingServiceStub] =
    GrpcClient.create(managedChannel, SubmissionAccountingServiceGrpc.stub)

  def getAccount(
      request: GetAccountRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, GetAccountResponse] =
    CantonGrpcUtil.sendGrpcRequest(client, serverName)(
      _.getAccount(request),
      requestDescription = "get-account",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogRefusedRequests,
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def updateAccount(
      request: UpdateAccountRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, UpdateAccountResponse] =
    CantonGrpcUtil.sendGrpcRequest(client, serverName)(
      _.updateAccount(request),
      requestDescription = "update-account",
      timeout = timeouts.network.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogRefusedRequests,
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def listAccounts(
      request: ListAccountsRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, ListAccountsResponse] =
    CantonGrpcUtil.sendGrpcRequest(client, serverName)(
      _.listAccounts(request),
      requestDescription = "list-accounts",
      timeout = timeouts.network.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogRefusedRequests,
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def prune(
      request: PruneRequest
  )(implicit traceContext: TraceContext): EitherT[FutureUnlessShutdown, GrpcError, PruneResponse] =
    CantonGrpcUtil.sendGrpcRequest(client, serverName)(
      _.prune(request),
      requestDescription = "prune",
      timeout = timeouts.network.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogRefusedRequests,
      // Response is not idempotent, so we don't retry. The traffic service will log the error and the caller can retry if they want.
      retryPolicy = CantonGrpcUtil.RetryPolicy.noRetry,
    )

  def registerSubmission(
      request: RegisterSubmissionRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, RegisterSubmissionResponse] =
    CantonGrpcUtil.sendGrpcRequest(submissionAccountingClient, serverName)(
      _.registerSubmission(request),
      requestDescription = "register-submission",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogTeaErrors,
      // TEA returns success for a repeated registration id, so a retry can't report a false
      // conflict.
      retryPolicy = RichTrafficServiceClient.retryRegistration,
    )

  def releaseSubmission(
      request: ReleaseSubmissionRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, ReleaseSubmissionResponse] =
    CantonGrpcUtil.sendGrpcRequest(submissionAccountingClient, serverName)(
      _.releaseSubmission(request),
      requestDescription = "release-submission",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogTeaErrors,
      // The delete matches the registration id, so a retry can't remove a newer correlation.
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def checkEstimatedCost(
      request: CheckEstimatedCostRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, CheckEstimatedCostResponse] =
    CantonGrpcUtil.sendGrpcRequest(submissionAccountingClient, serverName)(
      _.checkEstimatedCost(request),
      requestDescription = "check-estimated-cost",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogTeaErrors,
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def createRoutingBudget(
      request: CreateRoutingBudgetRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, CreateRoutingBudgetResponse] =
    CantonGrpcUtil.sendGrpcRequest(submissionAccountingClient, serverName)(
      _.createRoutingBudget(request),
      requestDescription = "create-routing-budget",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogTeaErrors,
      // TEA returns success for an existing budget id, so a retry doesn't count the budget twice.
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )

  def releaseRoutingBudget(
      request: ReleaseRoutingBudgetRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, GrpcError, ReleaseRoutingBudgetResponse] =
    CantonGrpcUtil.sendGrpcRequest(submissionAccountingClient, serverName)(
      _.releaseRoutingBudget(request),
      requestDescription = "release-routing-budget",
      timeout = accountLookupTimeout.duration,
      logger = logger,
      logPolicy = RichTrafficServiceClient.doNotLogTeaErrors,
      retryPolicy = RichTrafficServiceClient.retryUnlessClientGaveUp,
    )
}

object RichTrafficServiceClient {

  private[client] def retryUnlessClientGaveUp(error: GrpcError): Boolean = error match {
    case _: GrpcError.GrpcClientGaveUp => false
    case other => other.retry
  }

  // A conflict may only be cleared at pruning, so we return it at once and let the Ledger API client retry.
  private def retryRegistration(error: GrpcError): Boolean =
    retryUnlessClientGaveUp(error) &&
      !error.decodedCantonError.exists(
        _.code.id == TrafficEnforcementErrors.CorrelationConflict.id
      )

  private def isFromTrafficService(error: GrpcError): Boolean = error match {
    case _: GrpcError.GrpcClientError => true
    case other =>
      other.decodedCantonError.exists(decoded =>
        TrafficEnforcementErrors.allErrorIds.contains(decoded.code.id)
      )
  }

  /** TEA errors are passed through, so their id and retry info survive. Everything else isn't safe
    * to expose to a Ledger API client, so it's replaced with an error type we control.
    */
  private[apiserver] def normalizeTeaError(
      error: GrpcError
  )(implicit errorLoggingContext: ErrorLoggingContext): StatusRuntimeException =
    if (isFromTrafficService(error)) error.asRuntimeException
    else
      error match {
        case _: GrpcError.GrpcServiceUnavailable =>
          ServiceNotRunning.Reject("User traffic service").asGrpcError
        case _: GrpcError.GrpcClientGaveUp =>
          CommonErrors.RequestTimeOut
            .Reject(
              "The request to the traffic service did not complete in time.",
              definiteAnswer = false,
            )
            .asGrpcError
        case other =>
          // Redacted category: this cause reaches the log only, never the client.
          LedgerApiErrors.InternalError
            .Generic(s"Error in submitting request to traffic service:\n$other")
            .asGrpcError
      }

  /** Like [[normalizeTeaError]], but returns an `RpcError` so submissions can return a `Left`
    * instead of failing the future. The normalized gRPC status stays unchanged.
    */
  private[apiserver] def normalizeTeaErrorToRpcError(
      error: GrpcError
  )(implicit errorLoggingContext: ErrorLoggingContext): RpcError = {
    val normalized = normalizeTeaError(error)
    DecodedCantonError.fromStatusRuntimeException(normalized) match {
      case Right(decoded) =>
        GenericCantonRpcError(
          code = decoded.code,
          context = decoded.context,
          cause = decoded.cause,
          resources = decoded.resources,
          correlationId = decoded.correlationId,
          traceId = decoded.traceId,
          asGrpcStatus = StatusProto.fromThrowable(normalized),
          asGrpcError = normalized,
        )
      case Left(_) =>
        LedgerApiErrors.InternalError
          .Generic(s"Error in submitting request to traffic service:\n$error")
    }
  }

  /** A refused request is the caller's mistake, and the traffic service already logged it where it
    * was raised, so the participant doesn't need to log it again at ERROR. This only holds while
    * the server is in-process and logs into the same file.
    *
    * TODO(#34917): make this configurable once external TEA is supported, since its logs go
    * somewhere else.
    */
  private[client] val doNotLogRefusedRequests: CantonGrpcUtil.GrpcLogPolicy =
    new CantonGrpcUtil.GrpcLogPolicy {
      override def log(error: GrpcError, logger: TracedLogger)(implicit
          traceContext: TraceContext
      ): Unit = error match {
        case _: GrpcError.GrpcClientError => ()
        case other => other.log(logger)
      }
    }

  /** Like [[doNotLogRefusedRequests]], but also skips TEA's business rejections such as
    * `InsufficientBalance` and `CorrelationConflict`, which TEA already logged.
    *
    * TODO(#34917): same caveat as [[doNotLogRefusedRequests]].
    */
  private[client] val doNotLogTeaErrors: CantonGrpcUtil.GrpcLogPolicy =
    new CantonGrpcUtil.GrpcLogPolicy {
      override def log(error: GrpcError, logger: TracedLogger)(implicit
          traceContext: TraceContext
      ): Unit = if (isFromTrafficService(error)) () else error.log(logger)
    }

  def toInternalServer(
      grpcChannelName: String,
      timeout: ProcessingTimeout,
      accountLookupTimeout: PositiveFiniteDuration,
      loggerFactory: NamedLoggerFactory,
  )(implicit executor: ExecutionContextIdlenessExecutorService): RichTrafficServiceClient = {
    val channel =
      InProcessChannelBuilder
        .forName(grpcChannelName)
        .executor(executor)
        .intercept(TraceContextGrpc.clientInterceptor())
        .build()

    new RichTrafficServiceClient(
      channel,
      timeout,
      accountLookupTimeout,
      loggerFactory,
    )
  }
}
