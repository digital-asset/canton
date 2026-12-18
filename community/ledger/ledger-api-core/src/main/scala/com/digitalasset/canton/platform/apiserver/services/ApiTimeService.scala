// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services

import cats.syntax.either.*
import com.daml.ledger.api.v2.testing.time_service.TimeServiceGrpc.TimeService
import com.daml.ledger.api.v2.testing.time_service.{
  GetTimeRequest,
  GetTimeResponse,
  SetTimeRequest,
  TimeServiceGrpc,
}
import com.digitalasset.canton.ledger.api.grpc.GrpcApiService
import com.digitalasset.canton.ledger.api.util.TimestampConversion.*
import com.digitalasset.canton.ledger.api.validation.ValidationErrors.invalidArgument
import com.digitalasset.canton.ledger.api.validation.ValueValidator.*
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.TracedLoggerOps.TracedLoggerOps
import com.digitalasset.canton.logging.{LoggingContextWithTrace, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.apiserver.TimeServiceBackend
import com.digitalasset.canton.tracing.TraceContextGrpc
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.google.protobuf.empty.Empty
import io.grpc.{ServerServiceDefinition, StatusRuntimeException}

import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}

private[apiserver] final class ApiTimeService(
    backend: TimeServiceBackend,
    val loggerFactory: NamedLoggerFactory,
)(implicit
    executionContext: ExecutionContext
) extends TimeService
    with GrpcApiService
    with NamedLogging {

  def getTime(request: GetTimeRequest): Future[GetTimeResponse] = {
    implicit val loggingContext =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)

    logger.info(s"Received request for time.")
    Future.successful(GetTimeResponse(Some(fromInstant(backend.getCurrentTime))))
  }

  @SuppressWarnings(Array("org.wartremover.warts.JavaSerializable"))
  override def setTime(request: SetTimeRequest): Future[Empty] = {
    implicit val loggingContext =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)

    def updateTime(
        expectedTime: Instant,
        requestedTime: Instant,
    ): Future[Either[StatusRuntimeException, Instant]] = {
      logger.info(s"Setting time to $requestedTime")
      backend
        .setCurrentTime(expectedTime, requestedTime)
        .map(success =>
          if (success) Right(requestedTime)
          else
            Left(
              invalidArgument(
                s"current_time mismatch. Provided: $expectedTime. Actual: ${backend.getCurrentTime}"
              )
            )
        )
    }

    val validatedInput: Either[StatusRuntimeException, (Instant, Instant)] = for {
      expectedTimeProto <- requirePresence(request.currentTime, "current_time")
      expectedTime <- toInstant(expectedTimeProto).leftMap(err =>
        invalidArgument(
          s"current_time [$expectedTimeProto] is not a valid timestamp: ${err.message}"
        )
      )
      requestedTimeProto <- requirePresence(request.newTime, "new_time")
      requestedTime <- toInstant(requestedTimeProto).leftMap(err =>
        invalidArgument(s"new_time [$requestedTimeProto] is not a valid timestamp: ${err.message}")
      )
      _ <-
        if (!requestedTime.isBefore(expectedTime))
          Either.unit
        else
          Left(
            invalidArgument(
              s"new_time [$requestedTime] is before current_time [$expectedTime]. Setting time backwards is not allowed."
            )
          )
    } yield (expectedTime, requestedTime)

    val result = validatedInput match {
      case Left(err) => Future.failed(err)
      case Right((expectedTime, requestedTime)) =>
        updateTime(expectedTime, requestedTime).flatMap(resultET =>
          Future.fromTry(resultET.map(_ => Empty()).toTry)
        )
    }

    result.thereafter(logger.logErrorsOnCall)
  }

  override def bindService(): ServerServiceDefinition =
    TimeServiceGrpc.bindService(this, executionContext)

  def getCurrentTime: Instant = backend.getCurrentTime

  override def close(): Unit = ()
}
