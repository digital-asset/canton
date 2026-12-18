// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services

import com.daml.ledger.api.v2.commands.{Command, CreateCommand}
import com.daml.ledger.api.v2.value.{Identifier, Record, RecordField, Value}
import com.daml.tracing.SpanAttribute
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.ledger.api.MockMessages.*
import com.digitalasset.canton.ledger.api.messages.command.submission.SubmitRequest
import com.digitalasset.canton.ledger.api.services.CommandSubmissionService
import com.digitalasset.canton.ledger.api.validation.{
  CommandsValidator,
  LedgerApiSizeLimitsConfig,
  ValidateUpgradingPackageResolutions,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.metrics.LedgerApiServerMetrics
import com.digitalasset.canton.platform.apiserver.execution.CommandProgressTracker
import com.digitalasset.canton.tracing.{Spanning, TestTelemetrySetup, TraceContextGrpc}
import com.digitalasset.daml.lf.data.Ref
import com.google.protobuf.timestamp.Timestamp as ProtoTimestamp
import io.grpc.{Status, StatusRuntimeException}
import org.mockito.captor.ArgCaptor
import org.mockito.{ArgumentMatchersSugar, MockitoSugar}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import java.time.{Duration, Instant}

class ApiCommandSubmissionServiceSpec
    extends AsyncWordSpec
    with MockitoSugar
    with Matchers
    with ArgumentMatchersSugar
    with BaseTest
    with BeforeAndAfterEach
    with Spanning {
  private val generatedSubmissionId = "generated-submission-id"

  var testTelemetrySetup: TestTelemetrySetup = _
  override def beforeEach(): Unit =
    testTelemetrySetup = new TestTelemetrySetup()
  override def afterEach(): Unit =
    testTelemetrySetup.close()

  import ApiCommandSubmissionServiceSpec.*
  "ApiCommandSubmissionService" should {
    "propagate trace context" in {
      // Simulate the creation of a span and attaching it to the gRPC context, as would happen in a real interceptor.
      withSpan("grpc-span") { tc => _ =>
        TraceContextGrpc.withGrpcContext(tc) {
          grpcCommandSubmissionService(createMockCommandSubmissionService)
            .submit(aSubmitRequest)
        }
      }(traceContext, testTelemetrySetup.tracer)
        .map { _ =>
          val spanAttributes = testTelemetrySetup.reportedSpanAttributes
          spanAttributes should contain(SpanAttribute.UserId -> userId)
          spanAttributes should contain(SpanAttribute.CommandId -> commandId)
          spanAttributes should contain(SpanAttribute.Submitter -> party)
          spanAttributes should contain(SpanAttribute.WorkflowId -> workflowId)
        }
    }

    "propagate submission id" in {
      val expectedSubmissionId = "explicitSubmissionId"
      val requestWithSubmissionId =
        aSubmitRequest.update(_.commands.submissionId := expectedSubmissionId)
      val requestCaptor =
        ArgCaptor[SubmitRequest]
      val mockCommandSubmissionService = createMockCommandSubmissionService
      when(
        mockCommandSubmissionService
          .submit(any[SubmitRequest])(any[LoggingContextWithTrace])
      )
        .thenReturn(FutureUnlessShutdown.unit)

      grpcCommandSubmissionService(mockCommandSubmissionService)
        .submit(requestWithSubmissionId)
        .map { _ =>
          verify(mockCommandSubmissionService)
            .submit(requestCaptor.capture)(any[LoggingContextWithTrace])
          requestCaptor.value.commands.submissionId.map(_.unwrap) shouldBe Some(
            expectedSubmissionId
          )
        }
    }

    "set submission id if empty" in {
      val requestCaptor =
        ArgCaptor[SubmitRequest]

      val mockCommandSubmissionService = createMockCommandSubmissionService
      when(
        mockCommandSubmissionService
          .submit(any[SubmitRequest])(any[LoggingContextWithTrace])
      )
        .thenReturn(FutureUnlessShutdown.unit)

      grpcCommandSubmissionService(mockCommandSubmissionService)
        .submit(aSubmitRequest)
        .map { _ =>
          verify(mockCommandSubmissionService)
            .submit(requestCaptor.capture)(any[LoggingContextWithTrace])
          requestCaptor.value.commands.submissionId.map(_.unwrap) shouldBe Some(
            generatedSubmissionId
          )
        }
    }

    "accept submission with provided disclosed contracts" in {
      val mockCommandSubmissionService = createMockCommandSubmissionService

      val submissionWithDisclosedContracts =
        aSubmitRequest.update(
          _.commands.disclosedContracts.set(Seq(DisclosedContractCreator.disclosedContract))
        )

      grpcCommandSubmissionService(mockCommandSubmissionService)
        .submit(submissionWithDisclosedContracts)
        .map { _ =>
          succeed
        }
    }

    "report an invalid argument on invalid timestamp for min_ledger_time" in {
      val request = aSubmitRequest.update(
        _.commands.minLedgerTimeAbs := ProtoTimestamp(seconds = Long.MaxValue)
      )

      recoverToExceptionIf[StatusRuntimeException](
        grpcCommandSubmissionService(createMockCommandSubmissionService).submit(request)
      ).map { err =>
        err.getStatus.getCode shouldBe Status.Code.INVALID_ARGUMENT
        err.getStatus.getDescription should include("min_ledger_time_abs")
      }
    }
  }

  private def grpcCommandSubmissionService(
      commandSubmissionService: CommandSubmissionService & AutoCloseable
  ) = {
    implicit val sizeLimitsConfig: LedgerApiSizeLimitsConfig = LedgerApiSizeLimitsConfig()
    new ApiCommandSubmissionService(
      commandSubmissionService = commandSubmissionService,
      commandsValidator = new CommandsValidator(
        validateUpgradingPackageResolutions = ValidateUpgradingPackageResolutions.Empty
      ),
      submissionSyncService = null,
      currentLedgerTime = () => Instant.EPOCH,
      currentUtcTime = () => Instant.EPOCH,
      maxDeduplicationDuration = Duration.ZERO,
      submissionIdGenerator = () => Ref.SubmissionId.assertFromString(generatedSubmissionId),
      tracker = CommandProgressTracker.NoOp,
      metrics = LedgerApiServerMetrics.ForTesting,
      loggerFactory = loggerFactory,
    )
  }
}

object ApiCommandSubmissionServiceSpec {
  private val aCommand = Command.of(
    Command.Command.Create(
      CreateCommand(
        Some(Identifier("package", moduleName = "module", entityName = "entity")),
        Some(
          Record(
            Some(Identifier("package", moduleName = "module", entityName = "entity")),
            Seq(RecordField("something", Some(Value(Value.Sum.Bool(true))))),
          )
        ),
      )
    )
  )

  private val aSubmitRequest = submitRequest.copy(
    commands = Some(commands.copy(commands = Seq(aCommand)))
  )

  def createMockCommandSubmissionService: CommandSubmissionService & AutoCloseable = {
    import MockitoSugar.*
    import org.mockito.ArgumentMatchersSugar.*
    val mockCommandSubmissionService = mock[CommandSubmissionService & AutoCloseable]
    when(
      mockCommandSubmissionService
        .submit(any[SubmitRequest])(any[LoggingContextWithTrace])
    )
      .thenReturn(FutureUnlessShutdown.unit)
    mockCommandSubmissionService
  }
}
