// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.platform.apiserver.services.command

import cats.data.EitherT
import com.digitalasset.base.error.RpcError
import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.SyncService.{
  CostEstimateWithReassignments,
  ReassignmentCostEstimation,
}
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.networking.grpc.GrpcError
import com.digitalasset.canton.platform.apiserver.client.RichTrafficServiceClient
import com.digitalasset.canton.platform.apiserver.services.command.TrafficEnforcementBackend.TrafficRegistration
import com.digitalasset.canton.platform.config.AccountSynchronizerRule
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount
import com.digitalasset.canton.tea.v1.{
  AvailableBalanceCheck,
  CreateRoutingBudgetRequest,
  CreateRoutingBudgetResponse,
  FromRoutingBudget,
  RegisterSubmissionRequest,
  RegisterSubmissionResponse,
  ReleaseRoutingBudgetRequest,
  ReleaseRoutingBudgetResponse,
  ReleaseSubmissionRequest,
  ReleaseSubmissionResponse,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.topology.{
  DefaultTestIdentities,
  PhysicalSynchronizerId,
  SynchronizerId,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.MonadUtil
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutionContext,
  LfPartyId,
  ProtoDeserializationError,
}
import com.digitalasset.daml.lf.data.Ref
import com.google.rpc.status.Status as RpcStatus
import io.grpc.Status
import org.mockito.captor.ArgCaptor
import org.mockito.{ArgumentMatchersSugar, MockitoSugar}
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID
import scala.collection.immutable.ListSet

class TrafficEnforcementBackendTest
    extends AsyncWordSpec
    with MockitoSugar
    with ArgumentMatchersSugar
    with HasExecutionContext
    with FailOnShutdown
    with BaseTest
    with TrafficEnforcementBackendTestFixture {

  private val bob = LfPartyId.assertFromString("Bob")
  private val registrationId = UUID.randomUUID()

  private val estimateWithReassignments = CostEstimateWithReassignments(
    transactionRequestCost = NonNegativeLong.tryCreate(5L),
    transactionResponseCost = NonNegativeLong.tryCreate(100L),
    reassignments = Seq(
      ReassignmentCostEstimation(
        sourceSynchronizerId = DefaultTestIdentities.physicalSynchronizerId,
        targetSynchronizerId = DefaultTestIdentities.physicalSynchronizerId,
        contractIds = Seq.empty,
        unassignmentRequestCost = NonNegativeLong.tryCreate(1L),
        unassignmentResponseCost = NonNegativeLong.tryCreate(50L),
        assignmentRequestCost = NonNegativeLong.tryCreate(3L),
        assignmentResponseCost = NonNegativeLong.tryCreate(50L),
      )
    ),
  )

  "checkEstimatedCost" should {

    "pass TEA's rejection through when the account's available balance is insufficient" in {
      checkEstimatedCost(newBackend(estimateClient(estimateInsufficient))).value.map { result =>
        val err = result.left.value
        err.code.id shouldBe insufficientId
        // Check that the values actually survive the round-trip
        DecodedCantonError
          .fromStatusRuntimeException(err.asGrpcError)
          .value
          .context should contain allOf (
          "account_id" -> alice,
          "balance" -> "5",
          "reserved" -> "2",
          "traffic_cost" -> "10",
        )
      }
    }

    "check the request cost estimate times the multiplier, rounded up" in {
      // The request costs add up to 9. Response costs aren't charged, so they don't count.
      val client = estimateClient(estimateCovered)

      newBackend(client, estimateMultiplier = 1.5)
        .checkEstimatedCost(
          SubmissionAccounting.forSubmitter(None, Set(alice), adminParty),
          estimateWithReassignments,
          exercisesO = None,
        )
        .value
        .map { result =>
          result shouldBe Right(())
          checkedRequests(client).map(_.trafficCost) shouldBe Seq(14L)
        }
    }

    "scale with exact decimal rounding, capped at Long.MaxValue" in {
      def scale(cost: Long, multiplier: Double): Long =
        newBackend(
          trafficServiceClient = mock[RichTrafficServiceClient],
          estimateMultiplier = multiplier,
        ).scaleEstimate(cost)

      scale(100L, 1.1) shouldBe 110L
      scale(Long.MaxValue, 2.0) shouldBe Long.MaxValue
    }

    Seq(true, false).foreach { enforce =>
      s"reject a non-singleton actAs submission when configured to, without calling TEA (cost enforcement: $enforce)" in {
        val client = mock[RichTrafficServiceClient]
        val backend =
          newBackend(trafficServiceClient = client, enforceCostOnSubmissions = enforce)

        checkEstimatedCost(backend, actAs = Seq(alice, bob)).value.map { result =>
          verifyZeroInteractions(client)
          result.left.value.code.id shouldBe "TRAFFIC_MULTI_PARTY_SUBMISSION_REJECTED"
        }
      }
    }

    "not call TEA at all when cost enforcement is disabled" in {
      val client = mock[RichTrafficServiceClient]
      val backend =
        newBackend(
          trafficServiceClient = client,
          enforceCostOnSubmissions = false,
          rejectMultiPartySubmissions = false,
        )

      checkEstimatedCost(backend).value.map { result =>
        verifyZeroInteractions(client)
        result shouldBe Right(())
      }
    }

    val transientFailure = TrafficEnforcementErrors.TransientFailure
      .Reject(new RuntimeException("db down"))
      .asGrpcError
    val refusal = ProtoDeserializationError.ProtoDeserializationFailure
      .Wrap(ProtoDeserializationError.OtherError("malformed account id"))
      .asGrpcError

    Seq(
      "a TEA transient failure" -> transientFailure,
      "a bare DEADLINE_EXCEEDED, which is not a client cancellation" ->
        Status.DEADLINE_EXCEEDED.asRuntimeException(),
    ).foreach { case (name, error) =>
      s"degrade a failed check when configured to, allowing the submission to proceed: $name" in {
        val backend = newBackend(
          trafficServiceClient = estimateClient(estimateFailure(error)),
          allowSubmissionsOnDegradation = true,
        )

        loggerFactory.assertLogs(
          checkEstimatedCost(backend).value.map(_ shouldBe Right(())),
          _.warningMessage should include("degrading"),
        )
      }
    }

    Seq(
      ("preserve a TEA error id", transientFailure, false, "TRAFFIC_TRANSIENT_FAILURE"),
      (
        "normalize a bare transport failure to a participant-owned error",
        Status.UNAVAILABLE.asRuntimeException(),
        false,
        "SERVICE_NOT_RUNNING",
      ),
      (
        "never degrade a bare CANCELLED, an explicit client cancellation",
        Status.CANCELLED.asRuntimeException(),
        true,
        "REQUEST_TIME_OUT",
      ),
      (
        "never degrade a refusal, the traffic service already answered",
        refusal,
        true,
        "PROTO_DESERIALIZATION_FAILURE",
      ),
    ).foreach { case (name, error, degrade, expectedId) =>
      s"return a failed check as a Left: $name" in {
        val backend = newBackend(
          trafficServiceClient = estimateClient(estimateFailure(error)),
          allowSubmissionsOnDegradation = degrade,
        )

        checkEstimatedCost(backend).value.map(_.left.value.code.id shouldBe expectedId)
      }
    }

    "never degrade a bare PERMISSION_DENIED check failure, a deterministic refusal" in {
      val backend = newBackend(
        trafficServiceClient =
          estimateClient(estimateFailure(Status.PERMISSION_DENIED.asRuntimeException())),
        allowSubmissionsOnDegradation = true,
      )

      loggerFactory.assertLogs(
        checkEstimatedCost(backend).value.map {
          _.left.value.asGrpcError.getStatus.getCode shouldBe Status.Code.INTERNAL
        },
        _.errorMessage should include("Error in submitting request to traffic service"),
      )
    }
  }

  "reserveRoutingBudget" should {

    def reserve(client: RichTrafficServiceClient, allowSubmissionsOnDegradation: Boolean = false) =
      newBackend(
        trafficServiceClient = client,
        allowSubmissionsOnDegradation = allowSubmissionsOnDegradation,
        estimateMultiplier = 1.5,
      )
        .reserveRoutingBudget(
          SubmissionAccounting.forSubmitter(None, Set(alice), adminParty),
          estimateWithReassignments,
          exercisesO = None,
        )
        .value

    "reserve the scaled request cost of the transaction and reassignments and return the budget id" in {
      val client = budgetClient(Right(CreateRoutingBudgetResponse()))

      reserve(client).map { result =>
        val sent = createdBudgets(client).loneElement
        sent shouldBe CreateRoutingBudgetRequest(
          budgetId = sent.budgetId,
          accountId = alice,
          amount = 14L,
          coveredBy = CreateRoutingBudgetRequest.CoveredBy
            .AvailableBalance(AvailableBalanceCheck(Seq.empty)),
        )
        result shouldBe Right(UUID.fromString(sent.budgetId))
        verify(client, never).releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(
          any[TraceContext]
        )
        succeed
      }
    }

    "return TEA's rejection without releasing the budget" in {
      val rejection =
        TrafficEnforcementErrors.InsufficientBalance.EstimateReject(alice, 5L, 2L, 14L)
      val client = budgetClient(budgetFailure(rejection.asGrpcError))

      reserve(client).map { result =>
        result.left.value.code.id shouldBe insufficientId
        verify(client, never).releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(
          any[TraceContext]
        )
        succeed
      }
    }

    "release the budget when TEA might have stored it and we reject the submission" in {
      val client = budgetClient(budgetFailure(Status.UNAVAILABLE.asRuntimeException()))

      reserve(client).map { result =>
        result.left.value.code.id shouldBe "SERVICE_NOT_RUNNING"
        val sentId = createdBudgets(client).loneElement.budgetId
        verify(client).releaseRoutingBudget(eqTo(ReleaseRoutingBudgetRequest(sentId)))(
          any[TraceContext]
        )
        succeed
      }
    }

    "return the budget id without releasing it when we degrade" in {
      val client = budgetClient(budgetFailure(Status.UNAVAILABLE.asRuntimeException()))

      loggerFactory.assertLogs(
        reserve(client, allowSubmissionsOnDegradation = true).map { result =>
          val sentId = createdBudgets(client).loneElement.budgetId
          result shouldBe Right(UUID.fromString(sentId))
          verify(client, never)
            .releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(any[TraceContext])
          succeed
        },
        _.warningMessage should include("degrading"),
      )
    }

    "keep the original error when shutdown aborts the budget release" in {
      val client = budgetClient(budgetFailure(Status.UNAVAILABLE.asRuntimeException()))
      when(client.releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(any[TraceContext]))
        .thenReturn(
          EitherT[FutureUnlessShutdown, GrpcError, ReleaseRoutingBudgetResponse](
            FutureUnlessShutdown.abortedDueToShutdown
          )
        )

      reserve(client).map { result =>
        result.left.value.code.id shouldBe "SERVICE_NOT_RUNNING"
        val sentId = createdBudgets(client).loneElement.budgetId
        verify(client).releaseRoutingBudget(eqTo(ReleaseRoutingBudgetRequest(sentId)))(
          any[TraceContext]
        )
        succeed
      }
    }
  }

  "checksBalance" should {

    def checksBalance(enforce: Boolean, accounting: SubmissionAccounting): Boolean =
      newBackend(
        trafficServiceClient = mock[RichTrafficServiceClient],
        enforceCostOnSubmissions = enforce,
      ).checksBalance(accounting)

    "be true only for a charged account when enforcement is on" in {
      val explicit = SubmissionAccounting.forSubmitter(
        Some(AccountId.tryCreate("account")),
        Set(alice, bob),
        adminParty,
      )
      val fallbackParty = SubmissionAccounting.forSubmitter(None, Set(alice), adminParty)
      val admin = SubmissionAccounting.participantAdmin(adminParty)
      val noAccount = SubmissionAccounting.forSubmitter(None, Set(alice, bob), adminParty)

      checksBalance(enforce = true, explicit) shouldBe true
      checksBalance(enforce = true, fallbackParty) shouldBe true
      checksBalance(enforce = true, admin) shouldBe false
      checksBalance(enforce = true, noAccount) shouldBe false
      checksBalance(enforce = false, explicit) shouldBe false
      checksBalance(enforce = false, fallbackParty) shouldBe false
    }
  }

  "checkAccountSynchronizerPermissions" should {

    val syncA = DefaultTestIdentities.physicalSynchronizerId
    val syncB = syncA.copy(logical = SynchronizerId.tryFromString("synchronizerB::namespace"))
    val syncC = syncA.copy(logical = SynchronizerId.tryFromString("synchronizerC::namespace"))
    // C comes before B, so a lookup that finds traffic control off doesn't end the check.
    val aliceRoute = ListSet(syncA, syncC, syncB)
    val client = mock[RichTrafficServiceClient]
    val backend = newBackend(
      trafficServiceClient = client,
      accountSynchronizerPermissions = Map(
        AccountId.tryCreate(alice) ->
          AccountSynchronizerRule(AccountSynchronizerRule.Allowlist, Set(syncA.logical)),
        AccountId.tryCreate("ops") ->
          AccountSynchronizerRule(AccountSynchronizerRule.Denylist, Set(syncA.logical)),
        AccountId.tryCreate(adminParty) ->
          AccountSynchronizerRule(AccountSynchronizerRule.Allowlist, Set.empty),
      ),
    )

    def explicit(account: String) =
      SubmissionAccounting.forSubmitter(Some(AccountId.tryCreate(account)), Set(alice), adminParty)

    // Traffic control is on except on C, so a synchronizer we wrongly exclude gets denied.
    def run(
        accounting: SubmissionAccounting,
        synchronizers: Set[PhysicalSynchronizerId],
        onB: FutureUnlessShutdown[Either[String, Boolean]] = FutureUnlessShutdown.pure(Right(true)),
    ) = {
      val result = backend
        .checkAccountSynchronizerPermissions(
          accounting,
          synchronizers,
          {
            case `syncC` => EitherT.rightT(false)
            case `syncB` => EitherT(onB)
            case _ => EitherT.rightT(true)
          },
        )
        .futureValueUS
      verifyZeroInteractions(client)
      result
    }

    def check(accounting: SubmissionAccounting, synchronizers: PhysicalSynchronizerId*) =
      run(accounting, synchronizers.toSet)

    def denied(
        account: String,
        accounting: SubmissionAccounting,
        synchronizers: Set[PhysicalSynchronizerId],
        blocked: PhysicalSynchronizerId,
    ): Assertion = {
      val status = run(accounting, synchronizers).left.value.asGrpcStatus
      status.getCode shouldBe Status.Code.FAILED_PRECONDITION.value()
      status.getMessage should (startWith(
        TrafficEnforcementErrors.AccountSynchronizerPermissionDenied.id
      ) and include(
        s"Account '$account' may not submit to synchronizer ${blocked.logical.toProtoPrimitive}"
      ))
    }

    "deny a synchronizer the rule blocks while traffic control is on there" in {
      denied(alice, explicit(alice), aliceRoute, blocked = syncB)
    }

    "allow a synchronizer the rule blocks while traffic control is off there" in {
      run(explicit(alice), aliceRoute, FutureUnlessShutdown.pure(Right(false))) shouldBe Right(())
    }

    "reject the submission when we can't tell whether traffic control is on" in {
      def lookupFailed(onB: FutureUnlessShutdown[Either[String, Boolean]], reason: String) =
        loggerFactory.assertLogs(
          run(explicit(alice), aliceRoute, onB).left.value,
          _.errorMessage should (include(syncB.toProtoPrimitive) and include(reason)),
        ) shouldBe a[TrafficEnforcementErrors.TrafficControlLookupFailed.Reject]

      lookupFailed(FutureUnlessShutdown.pure(Left("no snapshot")), "no snapshot")
      lookupFailed(FutureUnlessShutdown.failed(new RuntimeException("lookup broke")), "broke")
    }

    "apply a denylist" in {
      check(explicit("ops"), syncB) shouldBe Right(())
      denied("ops", explicit("ops"), Set(syncA), blocked = syncA)
    }

    "treat an empty allowlist as blocking every synchronizer" in {
      denied(adminParty, explicit(adminParty), Set(syncA), blocked = syncA)
    }

    "apply the submitting party's rule when the submission names no account" in {
      val fallbackAlice = SubmissionAccounting.forSubmitter(None, Set(alice), adminParty)
      denied(alice, fallbackAlice, Set(syncB), blocked = syncB)
    }

    "not restrict an account without a rule, a participant admin submission, or one without an account" in {
      check(explicit("Alice/fees"), syncB) shouldBe Right(())
      check(SubmissionAccounting.participantAdmin(adminParty), syncA) shouldBe Right(())
      check(SubmissionAccounting.forSubmitter(None, Set(alice, bob), adminParty), syncA) shouldBe
        Right(())
    }
  }

  "registerSubmission" should {

    final case class RegistrationCase(
        name: String,
        actAs: Set[LfPartyId],
        expectedAccount: Option[String],
        expectedCoveredBy: ChargedAccount.CoveredBy,
        accountId: Option[AccountId] = None,
        enforce: Boolean = true,
        routingBudget: Option[UUID] = None,
    )

    val explicitAccount = "explicit-account"
    val budgetId = UUID.randomUUID()
    val checkAvailable =
      ChargedAccount.CoveredBy.CheckAvailable(AvailableBalanceCheck(Seq.empty))

    Seq(
      RegistrationCase(
        name = "check the explicit account's balance for a multi-party submission",
        actAs = Set(alice, bob),
        accountId = Some(AccountId.tryCreate(explicitAccount)),
        expectedAccount = Some(explicitAccount),
        expectedCoveredBy = checkAvailable,
      ),
      RegistrationCase(
        name = "check the sole submitting party's balance when no account is specified",
        actAs = Set(alice),
        expectedAccount = Some(alice),
        expectedCoveredBy = checkAvailable,
      ),
      RegistrationCase(
        name = "register the submitting party without a balance check when enforcement is disabled",
        actAs = Set(alice),
        enforce = false,
        expectedAccount = Some(alice),
        expectedCoveredBy = ChargedAccount.CoveredBy.Empty,
      ),
      RegistrationCase(
        name = "use the routing budget instead of checking the available balance",
        actAs = Set(alice),
        routingBudget = Some(budgetId),
        expectedAccount = Some(alice),
        expectedCoveredBy =
          ChargedAccount.CoveredBy.CheckRoutingBudget(FromRoutingBudget(budgetId.toString)),
      ),
      RegistrationCase(
        name = "ignore the routing budget when enforcement is disabled",
        actAs = Set(alice),
        enforce = false,
        routingBudget = Some(budgetId),
        expectedAccount = Some(alice),
        expectedCoveredBy = ChargedAccount.CoveredBy.Empty,
      ),
      RegistrationCase(
        name = "register the admin party without a balance check",
        actAs = Set(adminParty),
        expectedAccount = Some(adminParty),
        expectedCoveredBy = ChargedAccount.CoveredBy.Empty,
      ),
      RegistrationCase(
        name = "omit the account for a multi-party submission without an explicit account",
        actAs = Set(alice, bob),
        expectedAccount = None,
        expectedCoveredBy = ChargedAccount.CoveredBy.Empty,
      ),
    ).foreach { scenario =>
      scenario.name in {
        val client = mock[RichTrafficServiceClient]
        stubRegistration(client, Right(RegisterSubmissionResponse()))
        val backend = newBackend(
          trafficServiceClient = client,
          enforceCostOnSubmissions = scenario.enforce,
          rejectMultiPartySubmissions = false,
        )

        backend
          .registerSubmission(
            info(scenario.actAs, scenario.accountId, scenario.routingBudget),
            trafficCost = 10L,
            maxSequencingTime,
            exercisesO = None,
          )
          .value
          .map { result =>
            val captor = ArgCaptor[RegisterSubmissionRequest]
            verify(client).registerSubmission(captor)(any[TraceContext])
            val sentId = captor.value.registrationId
            result shouldBe Right(Some(UUID.fromString(sentId)))
            captor.value shouldBe RegisterSubmissionRequest(
              changeIdHash = changeId.copy(actAs = scenario.actAs).hash.toHexString,
              submissionId = submissionId,
              account = scenario.expectedAccount.map(
                ChargedAccount(
                  _,
                  trafficCost = 10L,
                  maxSequencingTime = Some(maxSequencingTime.toProtoTimestamp),
                  coveredBy = scenario.expectedCoveredBy,
                )
              ),
              registrationId = sentId,
            )
          }
      }
    }

    "pass a TEA rejection through unchanged, even when degradation is allowed" in {
      val rejection = TrafficEnforcementErrors.InsufficientBalance
        .Reject(alice, balance = 5L, reserved = 3L, trafficCost = 10L)
      val client = mock[RichTrafficServiceClient]
      stubRegistration(
        client,
        Left(trafficServiceError("register-submission", rejection.asGrpcError)),
      )
      val backend = newBackend(
        trafficServiceClient = client,
        allowSubmissionsOnDegradation = true,
      )

      backend
        .registerSubmission(
          info(Set(alice)),
          trafficCost = 10L,
          maxSequencingTime,
          exercisesO = None,
        )
        .value
        .map { result =>
          val decoded = DecodedCantonError
            .fromGrpcStatus(RpcStatus.fromJavaProto(result.left.value.asGrpcStatus))
            .value
          decoded.code.id shouldBe rejection.code.id
          decoded.context should contain allElementsOf rejection.context
          // TEA answered, so it stored nothing to release.
          verify(client, never).releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext])
          succeed
        }
    }

    "reject, or degrade only when allowed, when TEA can't answer or the answer is lost, but never degrade a client cancellation" in {
      val cases = for {
        (status, normalizedId) <- Seq(
          Status.UNAVAILABLE -> "SERVICE_NOT_RUNNING",
          Status.DEADLINE_EXCEEDED -> "REQUEST_TIME_OUT",
          Status.CANCELLED -> "REQUEST_TIME_OUT",
        )
        enforce <- Seq(true, false)
        degrade <- Seq(true, false)
      } yield (status, normalizedId, enforce, degrade)

      MonadUtil
        .sequentialTraverse(cases) { case (status, normalizedId, enforce, degrade) =>
          val client = mock[RichTrafficServiceClient]
          stubRegistration(
            client,
            Left(trafficServiceError("register-submission", status.asRuntimeException())),
          )
          stubRelease(client)
          val backend = newBackend(
            trafficServiceClient = client,
            enforceCostOnSubmissions = enforce,
            allowSubmissionsOnDegradation = degrade,
          )

          def result = backend
            .registerSubmission(
              info(Set(alice)),
              trafficCost = 10L,
              maxSequencingTime,
              exercisesO = None,
            )
            .value
          def sentId = {
            val captor = ArgCaptor[RegisterSubmissionRequest]
            verify(client).registerSubmission(captor)(any[TraceContext])
            captor.value.registrationId
          }
          // TEA might have stored the registration, so we return its id or release it.
          if (degrade && status != Status.CANCELLED)
            loggerFactory.assertLogs(
              result.map { registered =>
                registered shouldBe Right(Some(UUID.fromString(sentId)))
                verify(client, never)
                  .releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext])
                succeed
              },
              _.warningMessage should include("degrading"),
            )
          else
            result.map { rejected =>
              rejected.left.value.code.id shouldBe normalizedId
              val sent = sentId
              verify(client).releaseSubmission(
                eqTo(
                  ReleaseSubmissionRequest(
                    changeIdHash = changeId.hash.toHexString,
                    submissionId = submissionId,
                    registrationId = sent,
                  )
                )
              )(any[TraceContext])
              succeed
            }
        }
        .map(_ => succeed)
    }

    "degrade a failed marker write, returning its id only if TEA might have stored it" in {
      val refusal = ProtoDeserializationError.ProtoDeserializationFailure
        .Wrap(ProtoDeserializationError.OtherError("malformed request"))
        .asGrpcError
      val cases = Seq(
        Status.UNAVAILABLE.asRuntimeException() -> true,
        refusal -> false,
      )

      MonadUtil
        .sequentialTraverse(cases) { case (error, mightBeStored) =>
          val client = mock[RichTrafficServiceClient]
          stubRegistration(client, Left(trafficServiceError("register-submission", error)))
          val backend = newBackend(
            trafficServiceClient = client,
            rejectMultiPartySubmissions = false,
          )

          loggerFactory.assertLogs(
            backend
              .registerSubmission(
                info(Set(alice, bob)),
                trafficCost = 10L,
                maxSequencingTime,
                exercisesO = None,
              )
              .value
              .map { result =>
                val captor = ArgCaptor[RegisterSubmissionRequest]
                verify(client).registerSubmission(captor)(any[TraceContext])
                val sentId = UUID.fromString(captor.value.registrationId)
                result shouldBe Right(Option.when(mightBeStored)(sentId))
                verify(client, never)
                  .releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext])
                succeed
              },
            _.warningMessage should include("Failed to store the no-account marker"),
          )
        }
        .map(_ => succeed)
    }
  }

  "releaseSubmission and releaseRoutingBudget" should {

    "not hide the original result when releasing a correlation or routing budget fails" in {
      val budgetId = UUID.randomUUID()
      def failure[A](request: String, unexpected: Boolean) =
        EitherT[FutureUnlessShutdown, GrpcError, A](
          if (unexpected) FutureUnlessShutdown.failed(new RuntimeException("unexpected"))
          else
            FutureUnlessShutdown.pure(
              Left(trafficServiceError(request, Status.UNAVAILABLE.asRuntimeException()))
            )
        )

      MonadUtil
        .sequentialTraverse(Seq(false, true)) { unexpected =>
          val client = mock[RichTrafficServiceClient]
          when(client.releaseSubmission(any[ReleaseSubmissionRequest])(any[TraceContext]))
            .thenReturn(failure[ReleaseSubmissionResponse]("release-submission", unexpected))
          when(client.releaseRoutingBudget(any[ReleaseRoutingBudgetRequest])(any[TraceContext]))
            .thenReturn(
              failure[ReleaseRoutingBudgetResponse]("release-routing-budget", unexpected)
            )
          val backend = newBackend(trafficServiceClient = client)

          FutureUnlessShutdown.outcomeF(
            for {
              released <- loggerFactory.assertLogs(
                backend.releaseSubmission(changeId, submissionId, registrationId).unwrap,
                _.warningMessage should include("Failed to release the traffic correlation"),
              )
              budgetReleased <- loggerFactory.assertLogs(
                backend.releaseRoutingBudget(budgetId).unwrap,
                _.warningMessage should include(s"Failed to release routing budget $budgetId"),
              )
            } yield {
              released shouldBe UnlessShutdown.unit
              budgetReleased shouldBe UnlessShutdown.unit
              verify(client).releaseSubmission(
                eqTo(
                  ReleaseSubmissionRequest(
                    changeIdHash = changeId.hash.toHexString,
                    submissionId = submissionId,
                    registrationId = registrationId.toString,
                  )
                )
              )(any[TraceContext])
              verify(client).releaseRoutingBudget(
                eqTo(ReleaseRoutingBudgetRequest(budgetId.toString))
              )(any[TraceContext])
            }
          )
        }
        .map(_ => succeed)
    }
  }

  "registerIfEnabled" should {

    val accounting = SubmissionAccounting.forSubmitter(None, Set(alice), adminParty)

    def register(
        backendO: Option[TrafficEnforcementBackend],
        submissionIdO: Option[Ref.SubmissionId] = Some(submissionId),
    ) =
      TrafficEnforcementBackend
        .registerIfEnabled(
          backendO,
          changeId,
          submissionIdO,
          accounting,
          trafficCost = 10L,
          maxSequencingTime,
          exercisesO = None,
        )
        .value

    "succeed without a backend" in {
      register(None).map(_ shouldBe Right(None))
    }

    "return the registration TEA stored" in {
      val backend = mock[TrafficEnforcementBackend]
      when(
        backend.registerSubmission(
          any[SubmissionAccountingInfo],
          any[Long],
          any[CantonTimestamp],
          any[Option[SubmittedExercises]],
        )(any[TraceContext])
      )
        .thenReturn(EitherT.rightT[FutureUnlessShutdown, RpcError](Option(registrationId)))

      register(Some(backend)).map { registered =>
        registered shouldBe Right(
          Some(TrafficRegistration(changeId, submissionId, registrationId))
        )
        verify(backend).registerSubmission(
          eqTo(SubmissionAccountingInfo(changeId, submissionId, accounting)),
          eqTo(10L),
          eqTo(maxSequencingTime),
          eqTo(None),
        )(any[TraceContext])
        succeed
      }
    }

    "pass the backend's rejection through" in {
      val rejection = TrafficEnforcementErrors.InsufficientBalance
        .Reject(alice, balance = 5L, reserved = 0L, trafficCost = 10L)
      val backend = mock[TrafficEnforcementBackend]
      when(
        backend.registerSubmission(
          any[SubmissionAccountingInfo],
          any[Long],
          any[CantonTimestamp],
          any[Option[SubmittedExercises]],
        )(any[TraceContext])
      )
        .thenReturn(
          EitherT.leftT[FutureUnlessShutdown, Option[UUID]](rejection: RpcError)
        )

      register(Some(backend)).map(_ shouldBe Left(rejection))
    }

    "reject a send without a submission id before calling the backend" in {
      val backend = mock[TrafficEnforcementBackend]

      loggerFactory
        .assertLogs(
          register(Some(backend), submissionIdO = None).unwrap,
          _.shouldBeCantonErrorCode(TrafficEnforcementErrors.FatalFailure),
        )
        .map { result =>
          verifyZeroInteractions(backend)
          inside(result) { case UnlessShutdown.Outcome(Left(error)) =>
            error.code.id shouldBe TrafficEnforcementErrors.FatalFailure.id
          }
        }
    }
  }
}
