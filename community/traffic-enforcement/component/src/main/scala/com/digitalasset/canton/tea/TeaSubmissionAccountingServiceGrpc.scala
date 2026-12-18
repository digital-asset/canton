// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import com.digitalasset.canton.ledger.api.grpc.GrpcApiService
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.tea.v1.SubmissionAccountingServiceGrpc.SubmissionAccountingService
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
  SubmissionAccountingServiceGrpc,
}
import io.grpc.ServerServiceDefinition

import scala.concurrent.{ExecutionContext, Future}

/** Grpc service implementing
  * [[com.digitalasset.canton.tea.v1.SubmissionAccountingServiceGrpc.SubmissionAccountingService]].
  */
class TeaSubmissionAccountingServiceGrpc(
    service: TrafficEnforcementService,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends SubmissionAccountingService
    with GrpcApiService
    with TeaGrpcService {

  override def registerSubmission(
      request: RegisterSubmissionRequest
  ): Future[RegisterSubmissionResponse] =
    toGrpcResponse(service.registerSubmission(request)(_))

  override def releaseSubmission(
      request: ReleaseSubmissionRequest
  ): Future[ReleaseSubmissionResponse] =
    toGrpcResponse(service.releaseSubmission(request)(_))

  override def checkEstimatedCost(
      request: CheckEstimatedCostRequest
  ): Future[CheckEstimatedCostResponse] =
    toGrpcResponse(service.checkEstimatedCost(request)(_))

  override def createRoutingBudget(
      request: CreateRoutingBudgetRequest
  ): Future[CreateRoutingBudgetResponse] =
    toGrpcResponse(service.createRoutingBudget(request)(_))

  override def releaseRoutingBudget(
      request: ReleaseRoutingBudgetRequest
  ): Future[ReleaseRoutingBudgetResponse] =
    toGrpcResponse(service.releaseRoutingBudget(request)(_))

  override def bindService(): ServerServiceDefinition =
    SubmissionAccountingServiceGrpc.bindService(this, executionContext)

  override def close(): Unit = ()
}
