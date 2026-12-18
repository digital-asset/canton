// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import cats.data.EitherT
import com.digitalasset.base.error.RpcError
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.SyncService.CostEstimateWithReassignments
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.networking.grpc.GrpcError
import com.digitalasset.canton.platform.apiserver.client.RichTrafficServiceClient
import com.digitalasset.canton.protocol.ExampleTransactionFactory
import com.digitalasset.canton.tea.TrafficEnforcementErrors.{
  InsufficientBalance,
  OverdraftLimitExceeded,
}
import com.digitalasset.canton.tea.v1.CheckEstimatedCostRequest.CoveredBy
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount
import com.digitalasset.canton.tea.v1.{
  AvailableBalanceCheck,
  CheckEstimatedCostRequest,
  CreateRoutingBudgetRequest,
  CreateRoutingBudgetResponse,
  RegisterSubmissionRequest,
  RegisterSubmissionResponse,
  ReleaseRoutingBudgetRequest,
  ReleaseSubmissionRequest,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.{BaseTest, FailOnShutdown, HasExecutionContext}
import com.digitalasset.daml.lf.transaction.test.TreeTransactionBuilder
import io.grpc.{Status, StatusRuntimeException}
import org.mockito.captor.ArgCaptor
import org.mockito.{ArgumentMatchersSugar, MockitoSugar}
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID

class TrafficEnforcementBackendSelfFundedPurchasesTest
    extends AsyncWordSpec
    with MockitoSugar
    with ArgumentMatchersSugar
    with HasExecutionContext
    with FailOnShutdown
    with BaseTest
    with TrafficEnforcementBackendTestFixture {

  private val exercises = SubmittedExercises(
    TreeTransactionBuilder.toVersionedTransaction(
      ExampleTransactionFactory.exerciseNode(
        ExampleTransactionFactory.unsuffixedId(0),
        actingParties = Set(alice),
      )
    )
  )

  private class Fixture(
      selfFundedPurchases: Boolean = true,
      allowSubmissionsOnDegradation: Boolean = false,
  ) {
    private def refusal(
        error: StatusRuntimeException
    ): Either[GrpcError, RegisterSubmissionResponse] =
      Left(trafficServiceError("register-submission", error))

    val insufficient = refusal(
      InsufficientBalance.Reject(alice, 5L, 2L, 10L).asGrpcError
    )
    val overLimit = refusal(
      OverdraftLimitExceeded.Reject(alice, 5L, 2L, 10L, 1L).asGrpcError
    )
    val client = mock[RichTrafficServiceClient]
    private val backend =
      newBackend(
        trafficServiceClient = client,
        selfFundedPurchases = selfFundedPurchases,
        allowSubmissionsOnDegradation = allowSubmissionsOnDegradation,
      )

    val initialBalanceCheck =
      ChargedAccount.CoveredBy.CheckAvailable(AvailableBalanceCheck(Seq.empty))

    def stubRetry(result: Either[GrpcError, RegisterSubmissionResponse]): Unit =
      when(client.registerSubmission(any[RegisterSubmissionRequest])(any[TraceContext]))
        .thenReturn(
          EitherT.fromEither[FutureUnlessShutdown](insufficient),
          EitherT.fromEither[FutureUnlessShutdown](result),
        )
        .andThenThrow(new AssertionError("Unexpected third registration"))
        .discard

    def register(exercisesO: Option[SubmittedExercises] = Some(exercises)) =
      backend
        .registerSubmission(info(Set(alice)), trafficCost = 10L, maxSequencingTime, exercisesO)
        .value

    def registeredRequests: Seq[RegisterSubmissionRequest] = {
      val captor = ArgCaptor[RegisterSubmissionRequest]
      verify(client, atLeastOnce).registerSubmission(captor)(any[TraceContext])
      captor.values
    }

    def expectedRetry(first: RegisterSubmissionRequest): RegisterSubmissionRequest =
      first.update(_.account.checkAvailable.exercises := exercises.toProto.value)
  }

  val emptyExercises = SubmittedExercises(
    TreeTransactionBuilder.toVersionedTransaction(
      ExampleTransactionFactory.createNode(ExampleTransactionFactory.unsuffixedId(0))
    )
  )
  private val conversionError = "exercise conversion failed"

  private def unserializableExercises: SubmittedExercises = {
    val exercises = mock[SubmittedExercises]
    when(exercises.toProto).thenReturn(Left(conversionError)).discard
    exercises
  }

  private val conversionFailureMessage =
    s"Skipping self-funded purchase retry because exercise serialization failed: $conversionError"

  "checkEstimatedCost" should {

    val plainCheck = CheckEstimatedCostRequest(
      accountId = alice,
      trafficCost = 10L,
      coveredBy = CoveredBy.AvailableBalance(AvailableBalanceCheck(Seq.empty)),
    )
    val creditCheck =
      plainCheck.withCoveredBy(
        CoveredBy.AvailableBalance(AvailableBalanceCheck(exercises.toProto.value))
      )

    "not send exercises when the available balance covers the estimated cost" in {
      val client = estimateClient(estimateCovered)

      checkEstimatedCost(
        newBackend(client, selfFundedPurchases = true),
        exercisesO = Some(exercises),
      ).value
        .map { result =>
          result shouldBe Right(())
          checkedRequests(client) shouldBe Seq(plainCheck)
        }
    }

    "retry an insufficient-balance estimate check with exercises when self-funded purchases are enabled" in {
      val client = estimateClient(estimateInsufficient, estimateCovered)

      checkEstimatedCost(
        newBackend(client, selfFundedPurchases = true),
        exercisesO = Some(exercises),
      ).value
        .map { result =>
          result shouldBe Right(())
          checkedRequests(client) shouldBe Seq(plainCheck, creditCheck)
        }
    }

    Seq[(String, RpcError, (String, String))](
      (
        "the balance is still insufficient",
        InsufficientBalance.EstimateRejectWithCredit(alice, 5L, 2L, 10L, 4L),
        "credited" -> "4",
      ),
      (
        "the overdraft limit is exceeded",
        OverdraftLimitExceeded.Reject(alice, 5L, 2L, 10L, 1L),
        "max_overdraft" -> "1",
      ),
    ).foreach { case (name, rejection, expectedContext) =>
      Seq(false, true).foreach { allowDegradation =>
        s"return the credit-aware rejection without a third check when $name (degradation: $allowDegradation)" in {
          val client = estimateClient(
            estimateInsufficient,
            estimateFailure(rejection.asGrpcError),
          )

          checkEstimatedCost(
            newBackend(
              client,
              selfFundedPurchases = true,
              allowSubmissionsOnDegradation = allowDegradation,
            ),
            exercisesO = Some(exercises),
          ).value.map { result =>
            val error = result.left.value
            error.code.id shouldBe rejection.code.id
            DecodedCantonError
              .fromStatusRuntimeException(error.asGrpcError)
              .value
              .context should contain(expectedContext)
            checkedRequests(client) shouldBe Seq(plainCheck, creditCheck)
          }
        }
      }
    }

    "allow the submission when the credit-aware retry is unavailable and degradation is enabled" in {
      val client = estimateClient(
        estimateInsufficient,
        estimateFailure(Status.UNAVAILABLE.asRuntimeException()),
      )

      loggerFactory.assertLogs(
        checkEstimatedCost(
          newBackend(
            client,
            selfFundedPurchases = true,
            allowSubmissionsOnDegradation = true,
          ),
          exercisesO = Some(exercises),
        ).value.map { result =>
          result shouldBe Right(())
          checkedRequests(client) shouldBe Seq(plainCheck, creditCheck)
        },
        _.warningMessage should include("degrading"),
      )
    }

    "reject when the credit-aware retry is unavailable and degradation is disabled" in {
      val client = estimateClient(
        estimateInsufficient,
        estimateFailure(Status.UNAVAILABLE.asRuntimeException()),
      )

      checkEstimatedCost(
        newBackend(client, selfFundedPurchases = true),
        exercisesO = Some(exercises),
      ).value.map { result =>
        result.left.value.code.id shouldBe "SERVICE_NOT_RUNNING"
        checkedRequests(client) shouldBe Seq(plainCheck, creditCheck)
      }
    }

    Seq(
      ("self-funded purchases are disabled", false, Some(exercises)),
      ("the exercises are absent", true, None),
      ("the transaction contains no exercise nodes", true, Some(emptyExercises)),
    ).foreach { case (name, selfFunded, exercisesO) =>
      s"return the original insufficient-balance rejection without retrying when $name" in {
        val client = estimateClient(estimateInsufficient)

        checkEstimatedCost(
          newBackend(client, selfFundedPurchases = selfFunded),
          exercisesO = exercisesO,
        ).value
          .map { result =>
            val error = result.left.value
            error.code.id shouldBe insufficientId
            DecodedCantonError
              .fromStatusRuntimeException(error.asGrpcError)
              .value
              .context shouldBe estimateInsufficient.left.value.decodedCantonError.value.context
            checkedRequests(client) shouldBe Seq(plainCheck)
          }
      }
    }

    "log the conversion error and return the original rejection without retrying when exercises cannot be serialized" in {
      val client = estimateClient(estimateInsufficient)

      loggerFactory.assertLogs(
        checkEstimatedCost(
          newBackend(client, selfFundedPurchases = true),
          exercisesO = Some(unserializableExercises),
        ).value.map { result =>
          val error = result.left.value
          error.code.id shouldBe insufficientId
          DecodedCantonError
            .fromStatusRuntimeException(error.asGrpcError)
            .value
            .context shouldBe estimateInsufficient.left.value.decodedCantonError.value.context
          checkedRequests(client) shouldBe Seq(plainCheck)
        },
        _.warningMessage shouldBe conversionFailureMessage,
      )
    }

    "not retry when the initial check returns an overdraft-limit rejection" in {
      val client = estimateClient(
        estimateFailure(
          OverdraftLimitExceeded.Reject(alice, 5L, 2L, 10L, 1L).asGrpcError
        )
      )

      checkEstimatedCost(
        newBackend(client, selfFundedPurchases = true),
        exercisesO = Some(exercises),
      ).value
        .map { result =>
          result.left.value.code.id shouldBe OverdraftLimitExceeded.id
          checkedRequests(client) shouldBe Seq(plainCheck)
        }
    }
  }

  "reserveRoutingBudget" should {

    Seq(true, false).foreach { selfFunded =>
      s"create the routing budget again with the exercises and the same id only when self-funded purchases are on (self-funded purchases: $selfFunded)" in {
        val client = budgetClient(
          budgetFailure(InsufficientBalance.EstimateReject(alice, 5L, 2L, 10L).asGrpcError),
          Right(CreateRoutingBudgetResponse()),
        )

        newBackend(client, selfFundedPurchases = selfFunded)
          .reserveRoutingBudget(
            SubmissionAccounting.forSubmitter(None, Set(alice), adminParty),
            CostEstimateWithReassignments(
              transactionRequestCost = NonNegativeLong.tryCreate(10L),
              transactionResponseCost = NonNegativeLong.zero,
              reassignments = Seq.empty,
            ),
            Some(exercises),
          )
          .value
          .map { result =>
            val sent = createdBudgets(client)
            val first = sent.headOption.value
            first.coveredBy shouldBe CreateRoutingBudgetRequest.CoveredBy.AvailableBalance(
              AvailableBalanceCheck(Seq.empty)
            )
            if (selfFunded) {
              result shouldBe Right(UUID.fromString(first.budgetId))
              sent shouldBe Seq(
                first,
                first.withCoveredBy(
                  CreateRoutingBudgetRequest.CoveredBy.AvailableBalance(
                    AvailableBalanceCheck(exercises.toProto.value)
                  )
                ),
              )
            } else {
              result.left.value.code.id shouldBe insufficientId
              sent shouldBe Seq(first)
            }
          }
      }
    }

    "release the budget with the first attempt's id when the second attempt's outcome is unknown" in {
      val client = budgetClient(
        budgetFailure(InsufficientBalance.EstimateReject(alice, 5L, 2L, 10L).asGrpcError),
        budgetFailure(Status.UNAVAILABLE.asRuntimeException()),
      )

      newBackend(client, selfFundedPurchases = true)
        .reserveRoutingBudget(
          SubmissionAccounting.forSubmitter(None, Set(alice), adminParty),
          CostEstimateWithReassignments(
            transactionRequestCost = NonNegativeLong.tryCreate(10L),
            transactionResponseCost = NonNegativeLong.zero,
            reassignments = Seq.empty,
          ),
          Some(exercises),
        )
        .value
        .map { result =>
          result.left.value.code.id shouldBe "SERVICE_NOT_RUNNING"
          inside(createdBudgets(client)) { case Seq(first, second) =>
            second.budgetId shouldBe first.budgetId
            verify(client).releaseRoutingBudget(
              eqTo(ReleaseRoutingBudgetRequest(first.budgetId))
            )(any[TraceContext])
            succeed
          }
        }
    }
  }

  "registerSubmission" should {

    "register again with the exercises if self-funded purchases are enabled" in {
      val fixture = new Fixture
      import fixture.*

      stubRetry(Right(RegisterSubmissionResponse()))

      register().map { result =>
        inside(registeredRequests) { case Seq(first, retry) =>
          result shouldBe Right(Some(UUID.fromString(first.registrationId)))
          first.account.value.coveredBy shouldBe initialBalanceCheck
          retry shouldBe expectedRetry(first)
        }
      }
    }

    "reject when the self-funded retry exceeds the overdraft limit" in {
      val fixture = new Fixture
      import fixture.*

      stubRetry(overLimit)

      register().map { result =>
        result.left.value.code.id shouldBe OverdraftLimitExceeded.id

        inside(registeredRequests) { case Seq(first, retry) =>
          first.account.value.coveredBy shouldBe initialBalanceCheck
          retry shouldBe expectedRetry(first)
        }
      }
    }

    "degrade without releasing when the self-funded retry is unavailable and degradation is allowed" in {
      val fixture = new Fixture(allowSubmissionsOnDegradation = true)
      import fixture.*

      stubRetry(
        Left(trafficServiceError("register-submission", Status.UNAVAILABLE.asRuntimeException()))
      )

      loggerFactory.assertLogs(
        register().map { result =>
          verify(client, never)
            .releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext])
            .discard

          inside(registeredRequests) { case Seq(first, retry) =>
            result shouldBe Right(Some(UUID.fromString(first.registrationId)))
            first.account.value.coveredBy shouldBe initialBalanceCheck
            retry shouldBe expectedRetry(first)
          }
        },
        _.warningMessage should include("degrading"),
      )
    }

    "not register again when submitted exercises are absent" in {
      val fixture = new Fixture
      import fixture.*

      stubRegistration(client, insufficient)

      register(exercisesO = None).map { result =>
        result.left.value.code.id shouldBe insufficientId
        registeredRequests should have size 1
      }
    }

    "not retry when the transaction contains no exercise nodes" in {
      val fixture = new Fixture
      import fixture.*

      stubRegistration(client, insufficient)

      register(exercisesO = Some(emptyExercises)).map { result =>
        result.left.value.code.id shouldBe insufficientId
        registeredRequests should have size 1
      }
    }

    "log the conversion error and return the original rejection without retrying when exercises cannot be serialized" in {
      val fixture = new Fixture
      import fixture.*

      stubRegistration(client, insufficient)

      loggerFactory.assertLogs(
        register(exercisesO = Some(unserializableExercises)).map { result =>
          result.left.value.code.id shouldBe insufficientId
          DecodedCantonError
            .fromStatusRuntimeException(result.left.value.asGrpcError)
            .value
            .context shouldBe insufficient.left.value.decodedCantonError.value.context
          registeredRequests should have size 1
        },
        _.warningMessage shouldBe conversionFailureMessage,
      )
    }

    "not register again when the first registration is rejected for exceeding the overdraft limit" in {
      val fixture = new Fixture
      import fixture.*

      stubRegistration(client, overLimit)

      register().map { result =>
        result.left.value.code.id shouldBe OverdraftLimitExceeded.id
        registeredRequests should have size 1
      }
    }

    "not register again when self-funded purchases are disabled" in {
      val fixture = new Fixture(selfFundedPurchases = false)
      import fixture.*

      stubRegistration(client, insufficient)

      register().map { result =>
        result.left.value.code.id shouldBe insufficientId
        registeredRequests should have size 1
      }
    }
  }
}
