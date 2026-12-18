// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import com.digitalasset.canton.ledger.api.grpc.GrpcApiService
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.tea.v1.TrafficServiceGrpc.TrafficService
import com.digitalasset.canton.tea.v1.{
  GetAccountRequest,
  GetAccountResponse,
  ListAccountsRequest,
  ListAccountsResponse,
  PruneEventsRequest,
  PruneEventsResponse,
  PruneRequest,
  PruneResponse,
  TrafficServiceGrpc,
  UpdateAccountRequest,
  UpdateAccountResponse,
}
import io.grpc.{ServerServiceDefinition, Status}

import scala.concurrent.{ExecutionContext, Future}

/** Grpc service implementing [[com.digitalasset.canton.tea.v1.TrafficServiceGrpc.TrafficService]].
  */
class TrafficEnforcementServiceGrpc(
    service: TrafficEnforcementService,
    val loggerFactory: NamedLoggerFactory,
)(implicit executionContext: ExecutionContext)
    extends TrafficService
    with GrpcApiService
    with TeaGrpcService {

  override def getAccount(request: GetAccountRequest): Future[GetAccountResponse] =
    toGrpcResponse(service.getAccount(request)(_))

  override def updateAccount(request: UpdateAccountRequest): Future[UpdateAccountResponse] =
    toGrpcResponse(service.updateAccount(request)(_))

  override def listAccounts(request: ListAccountsRequest): Future[ListAccountsResponse] =
    toGrpcResponse(service.listAccounts(request)(_))

  override def prune(request: PruneRequest): Future[PruneResponse] =
    toGrpcResponse(service.prune(request)(_))

  // The participant serves PruneEvents by calling Prune, so this server never receives it.
  override def pruneEvents(request: PruneEventsRequest): Future[PruneEventsResponse] =
    Future.failed(
      Status.UNIMPLEMENTED
        .withDescription("PruneEvents is not served by the traffic enforcement server")
        .asRuntimeException()
    )

  override def bindService(): ServerServiceDefinition =
    TrafficServiceGrpc.bindService(this, executionContext)

  override def close(): Unit = ()
}
