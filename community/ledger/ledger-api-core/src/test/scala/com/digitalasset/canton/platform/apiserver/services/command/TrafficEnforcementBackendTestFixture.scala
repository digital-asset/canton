// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import cats.data.EitherT
import com.daml.metrics.api.noop.NoOpMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveDouble}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.ChangeId
import com.digitalasset.canton.ledger.participant.state.SyncService.CostEstimateWithReassignments
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.networking.grpc.GrpcError
import com.digitalasset.canton.platform.apiserver.client.RichTrafficServiceClient
import com.digitalasset.canton.platform.apiserver.services.metrics.{
  TrafficEnforcementInventory,
  TrafficEnforcementMetrics,
}
import com.digitalasset.canton.platform.config.AccountSynchronizerRule
import com.digitalasset.canton.tea.v1.{
  CheckEstimatedCostRequest,
  CheckEstimatedCostResponse,
  CreateRoutingBudgetRequest,
  CreateRoutingBudgetResponse,
  RegisterSubmissionRequest,
  RegisterSubmissionResponse,
  ReleaseRoutingBudgetRequest,
  ReleaseRoutingBudgetResponse,
  ReleaseSubmissionRequest,
  ReleaseSubmissionResponse,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext, LfPartyId}
import com.digitalasset.daml.lf.data.Ref
import io.grpc.StatusRuntimeException
import org.mockito.captor.ArgCaptor
import org.mockito.{ArgumentMatchersSugar, MockitoSugar}

import java.util.UUID

private[command] trait TrafficEnforcementBackendTestFixture {
  this: BaseTest with HasExecutionContext with MockitoSugar with ArgumentMatchersSugar =>

  protected val adminParty = LfPartyId.assertFromString("participantAdmin")
  protected val alice = LfPartyId.assertFromString("Alice")

  protected val changeId = ChangeId(
    Ref.UserId.assertFromString("user"),
    Ref.CommandId.assertFromString("command"),
    Set(alice),
  )
  protected val submissionId = Ref.SubmissionId.assertFromString("submission")
  protected val maxSequencingTime = CantonTimestamp.Epoch.plusSeconds(60)
  protected val insufficientId = TrafficEnforcementErrors.InsufficientBalance.id

  private val noOpMetrics = new TrafficEnforcementMetrics(
    inventory = new TrafficEnforcementInventory(MetricName("test"))(new HistogramInventory()),
    metricsFactory = NoOpMetricsFactory,
  )(MetricsContext.Empty)

  protected def newBackend(
      trafficServiceClient: RichTrafficServiceClient,
      enforceCostOnSubmissions: Boolean = true,
      rejectMultiPartySubmissions: Boolean = true,
      allowSubmissionsOnDegradation: Boolean = false,
      estimateMultiplier: Double = 1.0,
      selfFundedPurchases: Boolean = false,
      accountSynchronizerPermissions: Map[AccountId, AccountSynchronizerRule] = Map.empty,
  ): TrafficEnforcementBackend =
    new TrafficEnforcementBackendImpl(
      enforceCostOnSubmissions = enforceCostOnSubmissions,
      rejectMultiPartySubmissions = rejectMultiPartySubmissions,
      allowSubmissionsOnDegradation = allowSubmissionsOnDegradation,
      estimateMultiplier = PositiveDouble.tryCreate(estimateMultiplier),
      selfFundedPurchases = selfFundedPurchases,
      trafficServiceClient = trafficServiceClient,
      adminParty = adminParty,
      accountSynchronizerPermissions = accountSynchronizerPermissions,
      metrics = noOpMetrics,
      timeouts = ProcessingTimeout(),
      loggerFactory = loggerFactory,
    )

  protected def trafficServiceError(request: String, error: StatusRuntimeException): GrpcError =
    GrpcError(request, "traffic-service", error)

  protected def checkEstimatedCost(
      backend: TrafficEnforcementBackend,
      actAs: Seq[LfPartyId] = Seq(alice),
      trafficCost: Long = 10L,
      exercisesO: Option[SubmittedExercises] = None,
  ) =
    backend.checkEstimatedCost(
      SubmissionAccounting.forSubmitter(None, actAs.toSet, adminParty),
      CostEstimateWithReassignments(
        transactionRequestCost = NonNegativeLong.tryCreate(trafficCost),
        transactionResponseCost = NonNegativeLong.zero,
        reassignments = Seq.empty,
      ),
      exercisesO,
    )

  /** Each call to `checkEstimatedCost` returns the next supplied result. Any additional call fails
    * the test.
    */
  protected def estimateClient(
      first: Either[GrpcError, CheckEstimatedCostResponse],
      rest: Either[GrpcError, CheckEstimatedCostResponse]*
  ): RichTrafficServiceClient = {
    val client = mock[RichTrafficServiceClient]
    when(client.checkEstimatedCost(any[CheckEstimatedCostRequest])(any[TraceContext]))
      .thenReturn(
        EitherT.fromEither[FutureUnlessShutdown](first),
        rest.map(EitherT.fromEither[FutureUnlessShutdown](_))*
      )
      .andThenThrow(new AssertionError("Unexpected estimate check"))
      .discard
    client
  }

  protected def checkedRequests(
      client: RichTrafficServiceClient
  ): Seq[CheckEstimatedCostRequest] = {
    val captor = ArgCaptor[CheckEstimatedCostRequest]
    verify(client, atLeastOnce).checkEstimatedCost(captor)(any[TraceContext])
    captor.values
  }

  protected val estimateCovered: Either[GrpcError, CheckEstimatedCostResponse] =
    Right(CheckEstimatedCostResponse())

  protected def estimateFailure(
      error: StatusRuntimeException
  ): Either[GrpcError, CheckEstimatedCostResponse] =
    Left(trafficServiceError("check-estimated-cost", error))

  protected val estimateInsufficient = estimateFailure(
    TrafficEnforcementErrors.InsufficientBalance.EstimateReject(alice, 5L, 2L, 10L).asGrpcError
  )

  /** Each call to `createRoutingBudget` returns the next supplied result. Any additional call fails
    * the test.
    */
  protected def budgetClient(
      first: Either[GrpcError, CreateRoutingBudgetResponse],
      rest: Either[GrpcError, CreateRoutingBudgetResponse]*
  ): RichTrafficServiceClient = {
    val client = mock[RichTrafficServiceClient]
    when(client.createRoutingBudget(any[CreateRoutingBudgetRequest])(any[TraceContext]))
      .thenReturn(
        EitherT.fromEither[FutureUnlessShutdown](first),
        rest.map(EitherT.fromEither[FutureUnlessShutdown](_))*
      )
      .andThenThrow(new AssertionError("Unexpected budget creation"))
      .discard
    stubBudgetRelease(client)
    client
  }

  protected def createdBudgets(
      client: RichTrafficServiceClient
  ): Seq[CreateRoutingBudgetRequest] = {
    val captor = ArgCaptor[CreateRoutingBudgetRequest]
    verify(client, atLeastOnce).createRoutingBudget(captor)(any[TraceContext])
    captor.values
  }

  protected def budgetFailure(
      error: StatusRuntimeException
  ): Either[GrpcError, CreateRoutingBudgetResponse] =
    Left(trafficServiceError("create-routing-budget", error))

  protected def info(
      actAs: Set[LfPartyId],
      accountId: Option[AccountId] = None,
      routingBudget: Option[UUID] = None,
  ): SubmissionAccountingInfo =
    SubmissionAccountingInfo(
      changeId.copy(actAs = actAs),
      submissionId,
      SubmissionAccounting
        .forSubmitter(accountId, actAs, adminParty)
        .copy(routingBudget = routingBudget),
    )

  protected def stubRegistration(
      client: RichTrafficServiceClient,
      result: Either[GrpcError, RegisterSubmissionResponse],
  ): Unit =
    when(
      client.registerSubmission(any[RegisterSubmissionRequest])(any[TraceContext])
    ).thenReturn(EitherT.fromEither[FutureUnlessShutdown](result)).discard

  protected def stubRelease(client: RichTrafficServiceClient): Unit =
    when(client.releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext]))
      .thenReturn(EitherT.rightT[FutureUnlessShutdown, GrpcError](ReleaseSubmissionResponse()))
      .discard

  protected def stubBudgetRelease(client: RichTrafficServiceClient): Unit =
    when(client.releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(any[TraceContext]))
      .thenReturn(EitherT.rightT[FutureUnlessShutdown, GrpcError](ReleaseRoutingBudgetResponse()))
      .discard
}
