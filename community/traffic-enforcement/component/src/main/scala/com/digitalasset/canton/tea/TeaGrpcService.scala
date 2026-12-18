// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import cats.data.EitherT
import cats.syntax.either.*
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.NamedLogging
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.*
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}

import scala.concurrent.{ExecutionContext, Future}

private[tea] trait TeaGrpcService extends NamedLogging {

  /** Runs `call` with the request's trace context and turns its errors into gRPC errors. */
  protected def toGrpcResponse[A](
      call: TraceContext => FutureUnlessShutdown[Either[RpcError, A]]
  )(implicit executionContext: ExecutionContext): Future[A] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    EitherT(call(traceContext).map(_.leftMap(_.asGrpcError))).asGrpcResponse
  }
}
