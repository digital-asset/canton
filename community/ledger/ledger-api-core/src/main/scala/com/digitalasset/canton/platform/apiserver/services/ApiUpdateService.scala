// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services

import cats.data.OptionT
import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.ledger.api.v2.update_service.*
import com.daml.logging.entries.LoggingEntries
import com.digitalasset.canton.ledger.api.grpc.StreamingServiceLifecycleManagement
import com.digitalasset.canton.ledger.api.validation.{
  LedgerApiSizeLimitsConfig,
  UpdateServiceRequestValidator,
}
import com.digitalasset.canton.ledger.api.{TemplatePartyFilter, UpdateFormat, ValidationLogger}
import com.digitalasset.canton.ledger.error.groups.RequestValidationErrors
import com.digitalasset.canton.ledger.participant.state.index.IndexUpdateService
import com.digitalasset.canton.logging.LoggingContextWithTrace.implicitExtractTraceContext
import com.digitalasset.canton.logging.TracedLoggerOps.TracedLoggerOps
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LoggingContextWithTrace,
  NamedLoggerFactory,
  NamedLogging,
}
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.config.UpdateServiceConfig
import com.digitalasset.canton.platform.store.backend.common.UpdatePointwiseQueries.LookupKey
import com.digitalasset.canton.protocol.UpdateId
import com.digitalasset.canton.tracing.TraceContextGrpc
import com.digitalasset.canton.util.HexString
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.daml.lf.data.Ref
import io.grpc.stub.StreamObserver
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Source

import scala.concurrent.{ExecutionContext, Future}

final class ApiUpdateService(
    updateService: IndexUpdateService,
    metrics: LedgerApiServerMetrics,
    val loggerFactory: NamedLoggerFactory,
    participantId: Ref.ParticipantId,
    updateServiceConfig: UpdateServiceConfig,
)(implicit
    esf: ExecutionSequencerFactory,
    executionContext: ExecutionContext,
    mat: Materializer,
    sizeLimitsConfig: LedgerApiSizeLimitsConfig,
) extends StreamingServiceLifecycleManagement
    with NamedLogging {

  def getUpdates(
      request: RequestWithReadAsParty[GetUpdatesRequest],
      responseObserver: StreamObserver[GetUpdatesResponse],
  ): Unit = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    registerStream(responseObserver) {
      implicit val errorLoggingContext: ErrorLoggingContext =
        ErrorLoggingContext(logger, loggingContextWithTrace)

      logger.debug(s"Received new update request $request.")
      Source.single(updateService.currentLedgerEnd()).flatMapConcat { ledgerEnd =>
        val validation =
          UpdateServiceRequestValidator.validate(request, ledgerEnd.map(_.lastOffset))

        validation.fold(
          t => Source.failed(ValidationLogger.logFailureWithTrace(logger, request, t)),
          req => {
            LoggingContextWithTrace.withEnrichedLoggingContext(
              logging.startExclusive(req.startExclusive),
              logging.endInclusive(req.endInclusive),
              logging.updateFormat(req.updateFormat),
              logging.descendingOrder(req.descendingOrder),
            ) { implicit loggingContext =>
              logger.info(
                s"Received request for updates, ${loggingContext
                    .serializeFiltered("startExclusive", "endInclusive", "updateFormat", "descendingOrder")}."
              )(loggingContext.traceContext)
            }
            logger.trace(s"Update request: $req.")
            updateService
              .updates(
                req.startExclusive,
                req.endInclusive,
                req.updateFormat,
                req.descendingOrder,
                skipPruningChecks = false,
              )
              .collect { case IndexUpdateService.UpdatesResponse.ProtoUpdates(Some(update), _) =>
                update
              }
              .via(logger.enrichedDebugStream("Responding with updates.", updatesLoggable))
              .via(logger.logErrorsOnStream)
              .via(StreamMetrics.countElements(metrics.lapi.streams.updates))
          },
        )
      }
    }
  }

  def getUpdateByOffset(
      req: GetUpdateByOffsetRequest
  ): Future[GetUpdateResponse] = {
    implicit val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext(logger, loggingContextWithTrace)

    UpdateServiceRequestValidator
      .validateUpdateByOffset(req)
      .fold(
        t => Future.failed(ValidationLogger.logFailureWithTrace(logger, req, t)),
        request => {
          implicit val enrichedLoggingContext: LoggingContextWithTrace =
            LoggingContextWithTrace.enriched(
              logging.offset(request.offset.unwrap),
              logging.updateFormat(request.updateFormat),
            )(loggingContextWithTrace)
          logger.info(s"Received request for update by offset, ${enrichedLoggingContext
              .serializeFiltered("offset", "updateFormat")}.")(loggingContextWithTrace.traceContext)
          logger.trace(s"Update by offset request: $request")(
            loggingContextWithTrace.traceContext
          )
          val offset = request.offset
          OptionT(
            updateService.getUpdateBy(LookupKey.ByOffset(offset), request.updateFormat)(
              loggingContextWithTrace
            )
          )
            .getOrElseF(
              Future.failed(
                RequestValidationErrors.NotFound.Update.RejectWithOffset(offset.unwrap).asGrpcError
              )
            )
            .thereafter(
              logger.logErrorsOnCall[GetUpdateResponse](loggingContextWithTrace.traceContext)
            )
        },
      )
  }

  def getUpdateById(
      req: GetUpdateByIdRequest
  ): Future[GetUpdateResponse] = {
    val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    val errorLoggingContext = ErrorLoggingContext(logger, loggingContextWithTrace)

    UpdateServiceRequestValidator
      .validateUpdateById(req)(errorLoggingContext, sizeLimitsConfig)
      .fold(
        t =>
          Future
            .failed(ValidationLogger.logFailureWithTrace(logger, req, t)(loggingContextWithTrace)),
        request => {
          implicit val enrichedLoggingContext: LoggingContextWithTrace =
            LoggingContextWithTrace.enriched(
              logging.updateId(request.updateId),
              logging.updateFormat(request.updateFormat),
            )(loggingContextWithTrace)
          logger.info(
            s"Received request for update by ID, ${enrichedLoggingContext
                .serializeFiltered("eventId", "updateFormat")}."
          )(loggingContextWithTrace.traceContext)
          logger.trace(s"Update by ID request: $request")(loggingContextWithTrace.traceContext)

          internalGetUpdateById(request.updateId, request.updateFormat)
            .thereafter(
              logger.logErrorsOnCall[GetUpdateResponse](loggingContextWithTrace.traceContext)
            )
        },
      )
  }

  def getUpdatesPage(
      request: RequestWithReadAsParty[GetUpdatesPageRequest]
  ): Future[GetUpdatesPageResponse] = {
    val loggingContextWithTrace: LoggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext(logger, loggingContextWithTrace)
    logger.debug(s"Received new update request $request.")(loggingContextWithTrace.traceContext)
    val ledgerEnd = updateService.currentLedgerEnd()
    val validation = UpdateServiceRequestValidator.validateUpdatesPageRequest(
      req = request,
      ledgerEnd = ledgerEnd.map(_.lastOffset),
      participantId = participantId,
      updateServiceConfig = updateServiceConfig,
    )
    for {
      res <- validation.fold(
        t =>
          Future.failed(
            ValidationLogger.logFailureWithTrace(logger, request, t)(
              loggingContextWithTrace
            )
          ),
        request => {
          implicit val loggingContext: LoggingContextWithTrace =
            LoggingContextWithTrace.enriched(
              logging.startExclusiveOpt(request.startExclusive),
              logging.endInclusive(request.endInclusive),
              logging.maxPageSize(request.maxPageSize),
              logging.updateFormat(request.updateFormat),
              logging.descendingOrder(request.descendingOrder),
              logging.continueStreamFromIncl(request.continueStreamFromIncl),
            )(loggingContextWithTrace)
          internalGetUpdatesPage(request)
        },
      )
    } yield res
  }
  private def internalGetUpdatesPage(
      request: com.digitalasset.canton.ledger.api.messages.update.GetUpdatesPageRequest
  )(implicit
      loggingContext: LoggingContextWithTrace
  ): Future[GetUpdatesPageResponse] =
    updateService.updatesPage(request)

  private def internalGetUpdateById(
      updateId: UpdateId,
      updateFormat: UpdateFormat[TemplatePartyFilter],
  )(implicit
      loggingContextWithTrace: LoggingContextWithTrace
  ): Future[GetUpdateResponse] =
    OptionT(updateService.getUpdateBy(LookupKey.ByUpdateId(updateId), updateFormat))
      .getOrElseF(
        Future.failed(
          RequestValidationErrors.NotFound.Update
            .RejectWithTxId(updateId.toHexString)
            .asGrpcError
        )
      )

  private def updatesLoggable(updates: GetUpdatesResponse): LoggingEntries =
    updates.update match {
      case GetUpdatesResponse.Update.Transaction(t) =>
        entityLoggable(t.commandId, t.updateId, t.workflowId, t.offset)
      case GetUpdatesResponse.Update.Reassignment(r) =>
        entityLoggable(r.commandId, r.updateId, r.workflowId, r.offset)
      case GetUpdatesResponse.Update.OffsetCheckpoint(c) =>
        LoggingEntries(logging.offset(c.offset))
      case GetUpdatesResponse.Update.TopologyTransaction(tt) =>
        LoggingEntries(logging.offset(tt.offset))
      case GetUpdatesResponse.Update.Empty =>
        LoggingEntries()
    }

  private def entityLoggable(
      commandId: String,
      updateId: String,
      workflowId: String,
      offset: Long,
  ): LoggingEntries =
    LoggingEntries(
      logging.commandId(commandId),
      logging.updateId(updateId),
      logging.workflowId(workflowId),
      logging.offset(offset),
    )

  def getUpdateByHash(request: GetUpdateByHashRequest): Future[GetUpdateResponse] = {
    val loggingContextWithTrace =
      LoggingContextWithTrace(loggerFactory)(TraceContextGrpc.fromGrpcContext)
    implicit val errorLoggingContext: ErrorLoggingContext =
      ErrorLoggingContext(logger, loggingContextWithTrace)

    UpdateServiceRequestValidator
      .validateUpdateByHash(request)(errorLoggingContext, sizeLimitsConfig)
      .fold(
        t =>
          Future.failed(
            ValidationLogger.logFailureWithTrace(logger, request, t)(loggingContextWithTrace)
          ),
        validatedRequest => {
          implicit val enrichedLoggingContext: LoggingContextWithTrace =
            LoggingContextWithTrace.enriched(
              logging.updateFormat(validatedRequest.updateFormat)
            )(loggingContextWithTrace)
          logger.info(
            s"Received request for update by hash."
          )(loggingContextWithTrace.traceContext)
          logger.trace(s"Update by hash request: $validatedRequest")(
            loggingContextWithTrace.traceContext
          )

          OptionT(
            updateService.getUpdateBy(
              LookupKey.ByHash(validatedRequest.hash),
              validatedRequest.updateFormat,
            )(enrichedLoggingContext)
          ).getOrElseF(
            Future.failed(
              RequestValidationErrors.NotFound.Update
                .RejectWithHash(HexString.toHexString(validatedRequest.hash))
                .asGrpcError
            )
          ).thereafter(
            logger.logErrorsOnCall[GetUpdateResponse](loggingContextWithTrace.traceContext)
          )
        },
      )
  }
}
