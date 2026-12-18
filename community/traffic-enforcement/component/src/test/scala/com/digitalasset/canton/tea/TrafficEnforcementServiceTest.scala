// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import cats.syntax.functor.*
import com.daml.ledger.api.v2.value.{Identifier, Record, Value}
import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.base.error.RpcError
import com.digitalasset.canton.ProtoDeserializationError.ProtoDeserializationFailure
import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.ChangeId
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.platform.apiserver.services.metrics.{
  TrafficEnforcementInventory,
  TrafficEnforcementMetrics,
}
import com.digitalasset.canton.platform.config.TopUpConfig
import com.digitalasset.canton.platform.config.TopUpConfig.SelfFundedPurchases
import com.digitalasset.canton.tea.TrafficEnforcementErrors.{
  CorrelationConflict,
  InsufficientBalance,
  OverdraftLimitExceeded,
  UnsafeToPrune,
}
import com.digitalasset.canton.tea.TrafficEnforcementService.{RoutingBudgetLifetime, SelfFunding}
import com.digitalasset.canton.tea.credit.TrafficCreditRules
import com.digitalasset.canton.tea.daml.java.canton.api.traffic.creditv1.{
  Metadata,
  TrafficCreditReporter,
  TrafficCreditReporter_PublishCredit,
}
import com.digitalasset.canton.tea.projection.memory.TeaMemoryTrafficStore
import com.digitalasset.canton.tea.projection.{
  CompletionAccountingPolicy,
  CompletionRecord,
  CorrelationAccount,
  CorrelationKey,
  EventId,
  EventSource,
  ProjectionEvent,
  ReservationCheck,
  SendReservation,
  SubmissionCorrelation,
  TrafficDelta,
}
import com.digitalasset.canton.tea.v1.RegisterSubmissionRequest.ChargedAccount
import com.digitalasset.canton.tea.v1.{
  AvailableBalanceCheck,
  CheckEstimatedCostRequest,
  CheckEstimatedCostResponse,
  CreateRoutingBudgetRequest,
  CreateRoutingBudgetResponse,
  FromRoutingBudget,
  GetAccountRequest,
  GetAccountResponse,
  ListAccountsPageTokenPayload,
  ListAccountsRequest,
  PruneRequest,
  PruneResponse,
  RegisterSubmissionRequest,
  RegisterSubmissionResponse,
  ReleaseRoutingBudgetRequest,
  ReleaseRoutingBudgetResponse,
  ReleaseSubmissionRequest,
  ReleaseSubmissionResponse,
  TransactionExercise,
  UpdateAccountRequest,
  UpdateAccountResponse,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.{BaseTest, DefaultDamlValues, FailOnShutdown}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.compatible.Assertion
import org.scalatest.wordspec.AsyncWordSpec

import java.time.Duration
import java.util.{Base64, UUID}
import scala.jdk.CollectionConverters.*

class TrafficEnforcementServiceTest extends AsyncWordSpec with BaseTest with FailOnShutdown {

  private def newService(
      store: TeaMemoryTrafficStore,
      clock: SimClock,
      retention: NonNegativeFiniteDuration = NonNegativeFiniteDuration.ofDays(7),
      selfFunding: Option[SelfFunding] = None,
  ): TrafficEnforcementService =
    new TrafficEnforcementService(
      store,
      clock,
      retention,
      new TrafficEnforcementMetrics(
        inventory = new TrafficEnforcementInventory(MetricName("test"))(new HistogramInventory()),
        metricsFactory = new InMemoryMetricsFactory,
      )(MetricsContext.Empty),
      selfFunding,
      loggerFactory,
    )

  "SelfFunding.fromConfig" should {
    val paymasters = NonEmpty(
      Set,
      PartyId.tryFromProtoPrimitive("paymaster::default"),
      PartyId.tryFromProtoPrimitive("other-paymaster::default"),
    )

    "return None when top-ups are disabled" in {
      SelfFunding.fromConfig(TopUpConfig.Disabled) shouldBe None
    }

    "return None when self-funded purchases are disabled" in {
      SelfFunding.fromConfig(TopUpConfig.DamlCredit(paymasters)) shouldBe None
    }

    "preserve the configured paymasters and overdraft when enabled" in {
      val maxOverdraft = NonNegativeLong.tryCreate(25L)
      val config = TopUpConfig.DamlCredit(
        paymasters,
        selfFundedPurchases = SelfFundedPurchases(enabled = true, maxOverdraft = maxOverdraft),
      )

      SelfFunding.fromConfig(config) shouldBe Some(SelfFunding(paymasters.forgetNE, maxOverdraft))
    }
  }

  "prune" should {
    "only prune data older than the minimum retention" in {
      val retention = NonNegativeFiniteDuration.ofDays(7)
      val alice = AccountId.tryCreate("alice")
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock, retention)
      val seededAt = clock.now
      val request = PruneRequest(Some(seededAt.toProtoTimestamp))

      for {
        _ <- store
          .persistTrafficDelta(
            alice,
            EventId.tryCreate("event"),
            EventSource.TeaAPI,
            TrafficDelta.creditBalanceDelta(10),
            seededAt,
          )
          .valueOrFail("persist")
        _ <- store
          .registerCorrelation(
            SubmissionCorrelation(
              CorrelationKey(DefaultDamlValues.lfhash(), "submission"),
              CorrelationAccount.Account(alice, SendReservation(NonNegativeLong.zero, seededAt)),
              seededAt,
              UUID.randomUUID(),
            ),
            ReservationCheck.Unchecked,
          )
          .valueOrFail("insert correlation")
        _ <- FutureUnlessShutdown.outcomeF(
          store.applyCompletion(
            ProjectionEvent.Completion(
              1L,
              seededAt,
              CompletionRecord(
                ChangeId(
                  Ref.UserId.assertFromString("user"),
                  Ref.CommandId.assertFromString("uncharged"),
                  Set(Ref.Party.assertFromString("alice")),
                ),
                "uncharged-submission",
                NonNegativeLong.one,
                accepted = true,
              ),
            ),
            "completion",
            EventSource.LedgerAPICompletions,
            CompletionAccountingPolicy(
              debitRejectedCompletions = true,
              adminParty = Ref.Party.assertFromString("admin"),
            ),
          )
        )
        // Try pruning before the retention period has passed. This should be rejected.
        rejected <- service.prune(request)
        // Move the clock outside the retention boundary is so pruning is allowed.
        _ = clock.advance(retention.asJava)
        pruned <- service.prune(request)
      } yield {
        inside(rejected) { case Left(error) =>
          error.code.id shouldBe UnsafeToPrune.id
          error.context should contain(
            "safe_before_or_at" -> seededAt.minus(retention.asJava).toString
          )
        }
        pruned shouldBe Right(
          PruneResponse(
            prunedEventCount = 1,
            prunedCorrelationCount = 1,
            prunedUnchargedCompletionCount = 1,
          )
        )
      }
    }
  }

  "listAccounts" should {
    "page through the accounts and filter by prefix" in {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock)
      val names = Seq("acme/a", "acme/b", "acme/c", "acmeX", "bob")

      for {
        _ <- names.foldLeft(FutureUnlessShutdown.pure(())) { (previous, name) =>
          previous.flatMap(_ =>
            store
              .persistTrafficDelta(
                AccountId.tryCreate(name),
                EventId.tryCreate(name),
                EventSource.TeaAPI,
                TrafficDelta.creditBalanceDelta(10),
                clock.now,
              )
              .valueOrFail("persist")
              .map(_ => ())
          )
        }
        page1 <- service.listAccounts(listRequest(pageSize = Some(3)))
        page2 <- service.listAccounts(
          listRequest(pageSize = Some(3), pageToken = page1.value.nextPageToken)
        )
        prefixed <- service.listAccounts(listRequest(accountIdPrefix = Some("acme/")))

        emptyPrefixAndToken <- service.listAccounts(
          listRequest(pageToken = Some(""), accountIdPrefix = Some(""))
        )
        exactlyFull <- service.listAccounts(
          listRequest(pageSize = Some(3), accountIdPrefix = Some("acme/"))
        )
        allExactlyFull <- service.listAccounts(listRequest(pageSize = Some(names.size)))
      } yield {
        page1.value.accounts.map(_.accountId) shouldBe Seq("acme/a", "acme/b", "acme/c")
        page1.value.accounts.map(_.balance).distinct shouldBe Seq(10L)
        // Base64 encoding of page token payload
        page1.value.nextPageToken shouldBe Some("CgZhY21lL2M=")
        page2.value.accounts.map(_.accountId) shouldBe Seq("acmeX", "bob")
        page2.value.nextPageToken shouldBe None
        prefixed.value.accounts.map(_.accountId) shouldBe Seq("acme/a", "acme/b", "acme/c")
        prefixed.value.nextPageToken shouldBe None
        // Populated empty prefix acts the same as not unpopulated
        emptyPrefixAndToken.value.accounts.map(_.accountId) shouldBe names
        emptyPrefixAndToken.value.nextPageToken shouldBe None
        // No next page token when the last page is exactly full
        exactlyFull.value.accounts.map(_.accountId) shouldBe Seq("acme/a", "acme/b", "acme/c")
        exactlyFull.value.nextPageToken shouldBe None
        allExactlyFull.value.accounts.map(_.accountId) shouldBe names
        allExactlyFull.value.nextPageToken shouldBe None
      }
    }

    "page past accounts stored with a legacy-format ID" in {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock)

      // "b%" is a legacy valid Account ID
      val accounts = Seq("a", "b%", "c").map(AccountId.fromLegacyFormat(_).value)

      for {
        _ <- FutureUnlessShutdown.sequence(accounts.zipWithIndex.map { case (account, idx) =>
          store
            .persistTrafficDelta(
              account,
              EventId.tryCreate(s"event-$idx"),
              EventSource.TeaAPI,
              TrafficDelta.creditBalanceDelta(10),
              clock.now,
            )
            .valueOrFail("persist")
        })
        page1 <- service.listAccounts(listRequest(pageSize = Some(2)))
        page2 <- service.listAccounts(
          listRequest(pageSize = Some(2), pageToken = page1.value.nextPageToken)
        )
      } yield {
        page1.value.accounts.map(_.accountId) shouldBe Seq("a", "b%")
        page1.value.nextPageToken should not be empty
        page2.value.accounts.map(_.accountId) shouldBe Seq("c")
        page2.value.nextPageToken shouldBe None
      }
    }

    "reject malformed requests" in {
      def encodeToken(accountId: String): Option[String] =
        Some(
          Base64.getUrlEncoder.encodeToString(
            ListAccountsPageTokenPayload(accountIdLowerBoundExcl = accountId).toByteArray
          )
        )

      val clock = new SimClock(loggerFactory = loggerFactory)
      val service = newService(new TeaMemoryTrafficStore(loggerFactory), clock)

      for {
        zeroPageSize <- service.listAccounts(listRequest(pageSize = Some(0)))
        negativePageSize <- service.listAccounts(listRequest(pageSize = Some(-1)))
        tooLargePageSize <- service.listAccounts(
          listRequest(pageSize = Some(TrafficEnforcementService.MaxListAccountsPageSize + 1))
        )
        badPrefix <- service.listAccounts(listRequest(accountIdPrefix = Some("acme%")))
        longPrefix <- service.listAccounts(listRequest(accountIdPrefix = Some("a" * 256)))
        longToken <- service.listAccounts(listRequest(pageToken = encodeToken("a" * 256)))
        notBase64Token <- service.listAccounts(listRequest(pageToken = Some("acme/c")))
        notProtoToken <- service.listAccounts(
          // No payload token proto wrapper
          listRequest(pageToken = Some(Base64.getUrlEncoder.encodeToString(Array(0xff.toByte))))
        )
      } yield forEvery(
        Seq(
          zeroPageSize,
          negativePageSize,
          tooLargePageSize,
          badPrefix,
          longPrefix,
          longToken,
          notBase64Token,
          notProtoToken,
        )
      )(inside(_) { case Left(error) => error.code.id shouldBe ProtoDeserializationFailure.id })
    }
  }

  "registerSubmission" should {
    "reserve the send's cost, check the available balance when asked, and report what's reserved" in {
      val alice = AccountId.tryCreate("alice")
      val bob = AccountId.tryCreate("bob")
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock)
      val registeredAt = clock.now.plusSeconds(1)
      val maxSequencingTime = registeredAt.plusSeconds(120)
      val aliceKey = CorrelationKey(DefaultDamlValues.lfhash(1), "alice-submission")
      val secondAliceKey = CorrelationKey(DefaultDamlValues.lfhash(4), "alice-submission-2")
      val bobKey = CorrelationKey(DefaultDamlValues.lfhash(2), "bob-submission")
      val markerKey = CorrelationKey(DefaultDamlValues.lfhash(3), "marker-submission")

      def request(
          key: CorrelationKey,
          accountId: Option[String],
          cost: Long = 0L,
          checkBalance: Boolean = false,
      ) = RegisterSubmissionRequest(
        changeIdHash = key.changeIdHash.toHexString,
        submissionId = key.submissionId,
        account = accountId.map(
          ChargedAccount(
            _,
            cost,
            maxSequencingTime = Some(maxSequencingTime.toProtoTimestamp),
            coveredBy =
              if (checkBalance)
                ChargedAccount.CoveredBy.CheckAvailable(AvailableBalanceCheck(Seq.empty))
              else ChargedAccount.CoveredBy.Empty,
          )
        ),
        registrationId = UUID.randomUUID().toString,
      )
      def idOf(request: RegisterSubmissionRequest) = UUID.fromString(request.registrationId)
      def release(key: CorrelationKey, registrationId: UUID) =
        service.releaseSubmission(
          ReleaseSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            registrationId.toString,
          )
        )
      def reserved(cost: Long) =
        SendReservation(NonNegativeLong.tryCreate(cost), maxSequencingTime.plusSeconds(120))
      def assertRejected(result: Either[RpcError, RegisterSubmissionResponse])(
          accountId: String,
          balance: Long,
          reserved: Long,
          trafficCost: Long,
      ) = inside(result) { case Left(error: InsufficientBalance.Reject) =>
        (error.accountId, error.balance, error.reserved, error.trafficCost) shouldBe
          (accountId, balance, reserved, trafficCost)
      }
      val enoughRequest = request(aliceKey, Some("alice"), 10L, checkBalance = true)
      val uncheckedRequest = request(bobKey, Some("bob"), 5L)
      val markerRequest = request(markerKey, None)

      for {
        _ <- store
          .persistTrafficDelta(
            alice,
            EventId.tryCreate("event"),
            EventSource.TeaAPI,
            TrafficDelta.creditBalanceDelta(10),
            clock.now,
          )
          .valueOrFail("persist")
        _ = clock.advanceTo(registeredAt)
        // The cost is above alice's balance of 10.
        tooLow <- service.registerSubmission(
          request(aliceKey, Some("alice"), 11L, checkBalance = true)
        )
        afterTooLow <- store.lookupCorrelation(aliceKey).valueOrFail("lookup after too low")
        // The balance covers the cost exactly.
        enough <- service.registerSubmission(enoughRequest)
        afterEnough <- store.lookupCorrelation(aliceKey).valueOrFail("lookup after enough")
        // The live reservation shows up next to the balance, which still counts only credits and debits.
        aliceWhileReserved <- service.getAccount(GetAccountRequest("alice"))
        // The previous reservation takes alice's whole balance until it expires.
        reservedAway <- service.registerSubmission(
          request(secondAliceKey, Some("alice"), 1L, checkBalance = true)
        )
        afterReservedAway <- store
          .lookupCorrelation(secondAliceKey)
          .valueOrFail("lookup second alice")
        // A retry repeats the registration id, so it finds its own row before the balance check.
        retried <- service.registerSubmission(enoughRequest)
        // Another registration of the key conflicts, and the conflict comes before the check.
        repeated <- service.registerSubmission(
          request(aliceKey, Some("alice"), 10L, checkBalance = true)
        )
        // Releasing with another registration id leaves the row in place.
        releasedOther <- release(aliceKey, UUID.randomUUID())
        afterReleasedOther <- store.lookupCorrelation(aliceKey).valueOrFail("lookup other id")
        released <- release(aliceKey, idOf(enoughRequest))
        afterReleased <- store.lookupCorrelation(aliceKey).valueOrFail("lookup released")
        // Releasing the send frees its reservation.
        aliceAfterRelease <- service.getAccount(GetAccountRequest("alice"))
        // Without a balance row, the balance is 0.
        unknownChecked <- service.registerSubmission(
          request(bobKey, Some("bob"), 1L, checkBalance = true)
        )
        afterUnknownChecked <- store.lookupCorrelation(bobKey).valueOrFail("lookup bob checked")
        // Unchecked sends still reserve their cost.
        unchecked <- service.registerSubmission(uncheckedRequest)
        afterUnchecked <- store.lookupCorrelation(bobKey).valueOrFail("lookup bob")
        // Bob still has no balance row, but his unchecked send holds 5.
        bobWhileReserved <- service.getAccount(GetAccountRequest("bob"))
        // The update's response reports the reserved amount too.
        bobUpdated <- service.updateAccount(UpdateAccountRequest("bob", Some(20L), "bob-credit"))
        // Each listed account gets its own reserved amount.
        listed <- service.listAccounts(listRequest())
        // Without an account, there is nothing to check or reserve.
        marker <- service.registerSubmission(markerRequest)
        afterMarker <- store.lookupCorrelation(markerKey).valueOrFail("lookup marker")
      } yield {
        assertRejected(tooLow)("alice", balance = 10L, reserved = 0L, trafficCost = 11L)
        afterTooLow shouldBe None
        enough shouldBe Right(RegisterSubmissionResponse())
        val aliceCorrelation = SubmissionCorrelation(
          aliceKey,
          CorrelationAccount.Account(alice, reserved(10L)),
          registeredAt,
          idOf(enoughRequest),
        )
        afterEnough shouldBe Some(aliceCorrelation)
        aliceWhileReserved shouldBe Right(GetAccountResponse("alice", 10L, 10L))
        assertRejected(reservedAway)("alice", balance = 10L, reserved = 10L, trafficCost = 1L)
        afterReservedAway shouldBe None
        retried shouldBe Right(RegisterSubmissionResponse())
        inside(repeated) { case Left(error) => error.code.id shouldBe CorrelationConflict.id }
        releasedOther shouldBe Right(ReleaseSubmissionResponse())
        afterReleasedOther shouldBe Some(aliceCorrelation)
        released shouldBe Right(ReleaseSubmissionResponse())
        afterReleased shouldBe None
        aliceAfterRelease shouldBe Right(GetAccountResponse("alice", 10L, 0L))
        assertRejected(unknownChecked)("bob", balance = 0L, reserved = 0L, trafficCost = 1L)
        afterUnknownChecked shouldBe None
        unchecked shouldBe Right(RegisterSubmissionResponse())
        afterUnchecked shouldBe Some(
          SubmissionCorrelation(
            bobKey,
            CorrelationAccount.Account(bob, reserved(5L)),
            registeredAt,
            idOf(uncheckedRequest),
          )
        )
        bobWhileReserved shouldBe Right(GetAccountResponse("bob", 0L, 5L))
        bobUpdated shouldBe Right(UpdateAccountResponse(Some(GetAccountResponse("bob", 20L, 5L))))
        listed.map(_.accounts) shouldBe Right(
          Seq(GetAccountResponse("alice", 10L, 0L), GetAccountResponse("bob", 20L, 5L))
        )
        marker shouldBe Right(RegisterSubmissionResponse())
        afterMarker shouldBe Some(
          SubmissionCorrelation(
            markerKey,
            CorrelationAccount.NoAccountSelected,
            registeredAt,
            idOf(markerRequest),
          )
        )
      }
    }

    abstract class SelfFundedPurchasesTest {
      val paymaster = PartyId.tryFromProtoPrimitive("paymaster::default")
      val intruder = PartyId.tryFromProtoPrimitive("intruder::default")
      val selfFunding = SelfFunding(Set(paymaster), NonNegativeLong.tryCreate(25L))
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val maxSequencingTime = Some(clock.now.plusSeconds(60).toProtoTimestamp)
      val interfaceId = TrafficCreditRules.interfaceId

      def publishCredit(
          account: String,
          amount: Long,
          by: PartyId = paymaster,
      ): TransactionExercise =
        TransactionExercise(
          interfaceId = Some(
            Identifier(
              interfaceId.packageId,
              interfaceId.qualifiedName.module.dottedName,
              interfaceId.qualifiedName.name.dottedName,
            )
          ),
          choice = TrafficCreditReporter.CHOICE_TrafficCreditReporter_PublishCredit.name,
          choiceArgument = Some(
            Value(
              Value.Sum.Record(
                Record.fromJavaProto(
                  new TrafficCreditReporter_PublishCredit(
                    account,
                    amount,
                    by.toProtoPrimitive,
                    Seq.empty[String].asJava,
                    new Metadata(Map.empty[String, String].asJava),
                  ).toValue.toProtoRecord
                )
              )
            )
          ),
          actingParties = Seq(by.toProtoPrimitive),
        )
      def correlationKey(n: Int) = CorrelationKey(DefaultDamlValues.lfhash(n), s"submission-$n")
      def request(n: Int, cost: Long)(exercises: TransactionExercise*) =
        RegisterSubmissionRequest(
          changeIdHash = correlationKey(n).changeIdHash.toHexString,
          submissionId = correlationKey(n).submissionId,
          account = Some(
            ChargedAccount(
              accountId = "alice",
              trafficCost = cost,
              coveredBy = ChargedAccount.CoveredBy.CheckAvailable(
                AvailableBalanceCheck(exercises)
              ),
              maxSequencingTime = maxSequencingTime,
            )
          ),
          registrationId = UUID.randomUUID().toString,
        )

      def setupAccount(accountId: String, balance: Long) =
        store
          .persistTrafficDelta(
            AccountId.tryCreate(accountId),
            EventId.tryCreate(s"setup-$accountId"),
            EventSource.TeaAPI,
            TrafficDelta.creditBalanceDelta(balance),
            clock.now,
          )
          .valueOrFail("persist")

      def test[A](
          test: => FutureUnlessShutdown[A],
          setup: => FutureUnlessShutdown[Unit] = setupAccount("alice", 10L).void,
      )(assertion: (A, Boolean) => Assertion) = for {
        _ <- setup
        result <- test
        stored <- store.lookupCorrelation(correlationKey(1)).valueOrFail("lookup").map(_.nonEmpty)
      } yield {
        assertion(result, stored)
      }

    }

    class SelfFundedPurchasesEnabledTest extends SelfFundedPurchasesTest {
      val service = newService(store, clock, selfFunding = Some(selfFunding))
    }

    class SelfFundedPurchasesDisabledTest extends SelfFundedPurchasesTest {
      val service = newService(store, clock)
    }

    "Self-funded purchases enabled" should {
      "count the send's own credits" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          // 10 - 30 + 15 + 5 covers the cost, and 10 - 30 stays above -25.
          service.registerSubmission(
            request(1, 30L)(publishCredit("alice", 15L), publishCredit("alice", 5L))
          )
        } { (covered, stored) =>
          covered shouldBe Right(RegisterSubmissionResponse())
          stored shouldBe true
        }
      }

      "not count credits to other accounts" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          service.registerSubmission(request(1, 11L)(publishCredit("bob", 40L)))
        } { (notCounted, stored) =>
          inside(notCounted) { case Left(error: InsufficientBalance.Reject) =>
            (error.accountId, error.balance, error.trafficCost) shouldBe ("alice", 10L, 11L)
          }
          stored shouldBe false
        }
      }

      "not count credits from untrusted paymasters" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          service.registerSubmission(request(1, 11L)(publishCredit("alice", 40L, by = intruder)))
        } { (result, stored) =>
          inside(result) { case Left(error: InsufficientBalance.Reject) =>
            (error.accountId, error.balance, error.trafficCost) shouldBe ("alice", 10L, 11L)
          }
          stored shouldBe false
        }
      }

      "not count credits with malformed choice arguments" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          service.registerSubmission(
            request(1, 11L)(publishCredit("alice", 40L).copy(choiceArgument = None))
          )
        } { (notCounted, stored) =>
          inside(notCounted) { case Left(error: InsufficientBalance.Reject) =>
            (error.accountId, error.balance, error.trafficCost) shouldBe ("alice", 10L, 11L)
          }
          stored shouldBe false
        }
      }

      "reject a request that doesn't cover the cost even if the credit is valid" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          // 10 - 15 + 4 is below 0.
          service.registerSubmission(request(1, 15L)(publishCredit("alice", 4L)))
        } { (notCovered, stored) =>
          inside(notCovered) { case Left(error: InsufficientBalance.RejectWithCredit) =>
            (error.balance, error.trafficCost, error.credited) shouldBe (10L, 15L, 4L)
          }
          stored shouldBe false
        }
      }

      "reject a request that would exceed the max overdraft even if the credit covers the cost" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        test {
          // 10 - 36 is below -25, even though the credit covers the cost.
          service.registerSubmission(request(1, 36L)(publishCredit("alice", 100L)))
        } { (overLimit, stored) =>
          inside(overLimit) { case Left(error: OverdraftLimitExceeded.Reject) =>
            (error.balance, error.trafficCost, error.maxOverdraft) shouldBe (10L, 36L, 25L)
          }
          stored shouldBe false
        }
      }
    }

    "Self-funded purchases disabled" should {
      "not count the send's own credits" in {
        val fixture = new SelfFundedPurchasesDisabledTest
        import fixture.*

        test {
          // Without self-funded purchases, the credit doesn't count.
          service.registerSubmission(request(1, 30L)(publishCredit("alice", 40L)))
        } { (notAllowed, stored) =>
          inside(notAllowed) { case Left(error: InsufficientBalance.Reject) =>
            (error.accountId, error.balance, error.trafficCost) shouldBe ("alice", 10L, 30L)
          }
          stored shouldBe false
        }
      }
    }

    "checkEstimatedCost" should {
      def plainCheck(cost: Long, account: String = "alice") = CheckEstimatedCostRequest(
        account,
        cost,
        CheckEstimatedCostRequest.CoveredBy.AvailableBalance(AvailableBalanceCheck(Seq.empty)),
      )
      def creditCheck(cost: Long)(exercises: TransactionExercise*) =
        plainCheck(cost).withAvailableBalance(AvailableBalanceCheck(exercises))

      class EstimateCheckTest extends SelfFundedPurchasesEnabledTest {
        def checkWithoutReserving(request: CheckEstimatedCostRequest) = {
          def reserved =
            store
              .reservedAmounts(Set(AccountId.tryCreate(request.accountId)), clock.now)
              .valueOrFail("reserved")

          for {
            before <- reserved
            result <- service.checkEstimatedCost(request)
            after <- reserved
          } yield {
            after shouldBe before
            result
          }
        }

        def setupReservedAccount: FutureUnlessShutdown[Unit] = for {
          _ <- setupAccount("alice", 10L)
          result <- service.registerSubmission(request(1, 4L)())
        } yield {
          result shouldBe Right(RegisterSubmissionResponse())
          ()
        }
      }

      "accept an estimated cost covered by the available balance" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          checkWithoutReserving(plainCheck(10L))
        } { (covered, stored) =>
          covered shouldBe Right(CheckEstimatedCostResponse())
          stored shouldBe false
        }
      }

      "reject an estimated cost above the available balance" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          checkWithoutReserving(plainCheck(11L))
        } { (tooHigh, stored) =>
          inside(tooHigh) { case Left(error: InsufficientBalance.EstimateReject) =>
            (error.accountId, error.balance, error.reserved, error.estimatedCost) shouldBe
              ("alice", 10L, 0L, 11L)
          }
          stored shouldBe false
        }
      }

      "treat an unknown account's balance as zero" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          checkWithoutReserving(plainCheck(1L, account = "bob"))
        } { (unknown, stored) =>
          inside(unknown) { case Left(error: InsufficientBalance.EstimateReject) =>
            (error.accountId, error.balance, error.estimatedCost) shouldBe ("bob", 0L, 1L)
          }
          stored shouldBe false
        }
      }

      "count the transaction's own credits when checking an estimated cost" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          // 10 - 30 + 20 covers the cost, and 10 - 30 stays above -25.
          checkWithoutReserving(creditCheck(30L)(publishCredit("alice", 20L)))
        } { (withCredit, stored) =>
          withCredit shouldBe Right(CheckEstimatedCostResponse())
          stored shouldBe false
        }
      }

      "reject an estimated cost that the balance and valid credits don't cover" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          checkWithoutReserving(creditCheck(30L)(publishCredit("alice", 15L)))
        } { (creditShort, stored) =>
          inside(creditShort) { case Left(error: InsufficientBalance.EstimateRejectWithCredit) =>
            (error.balance, error.estimatedCost, error.credited) shouldBe (10L, 30L, 15L)
          }
          stored shouldBe false
        }
      }

      "reject an estimated cost that exceeds the overdraft limit even if credits cover it" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test {
          // 10 - 36 is below -25, even though the credit covers the cost.
          checkWithoutReserving(creditCheck(36L)(publishCredit("alice", 100L)))
        } { (overLimit, stored) =>
          inside(overLimit) { case Left(error: OverdraftLimitExceeded.Reject) =>
            (error.balance, error.trafficCost, error.maxOverdraft) shouldBe (10L, 36L, 25L)
          }
          stored shouldBe false
        }
      }

      "reject an estimated cost covered by the balance but not after existing reservations" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test(
          checkWithoutReserving(plainCheck(7L)),
          setup = setupReservedAccount,
        ) { (reservedAway, stored) =>
          inside(reservedAway) { case Left(error: InsufficientBalance.EstimateReject) =>
            (error.balance, error.reserved, error.estimatedCost) shouldBe (10L, 4L, 7L)
          }
          stored shouldBe true
        }
      }

      "accept an estimated cost covered by the balance after existing reservations" in {
        val fixture = new EstimateCheckTest
        import fixture.*

        test(
          checkWithoutReserving(plainCheck(6L)),
          setup = setupReservedAccount,
        ) { (coveredAfterReservation, stored) =>
          coveredAfterReservation shouldBe Right(CheckEstimatedCostResponse())
          stored shouldBe true
        }
      }

      "not count the send's own credits when self-funded purchases are disabled" in {
        val fixture = new SelfFundedPurchasesDisabledTest
        import fixture.*

        for {
          _ <- setupAccount("alice", 10L)
          result <- service.checkEstimatedCost(creditCheck(30L)(publishCredit("alice", 40L)))
        } yield inside(result) { case Left(error: InsufficientBalance.EstimateReject) =>
          (error.balance, error.estimatedCost) shouldBe (10L, 30L)
        }
      }

      "reject malformed requests" in {
        val service =
          newService(
            new TeaMemoryTrafficStore(loggerFactory),
            new SimClock(loggerFactory = loggerFactory),
          )

        for {
          malformedAccount <- service.checkEstimatedCost(plainCheck(1L, account = "acme//billing"))
          negativeCost <- service.checkEstimatedCost(plainCheck(-1L))
          noBalanceCheck <- service.checkEstimatedCost(
            CheckEstimatedCostRequest("alice", 1L, CheckEstimatedCostRequest.CoveredBy.Empty)
          )
        } yield forEvery(Seq(malformedAccount, negativeCost, noBalanceCheck)) { result =>
          inside(result) { case Left(error) =>
            error.code.id shouldBe ProtoDeserializationFailure.id
          }
        }
      }
    }

    "createRoutingBudget" should {
      "reject a budget above the available balance" in {
        val fixture = new SelfFundedPurchasesDisabledTest
        import fixture.*

        for {
          _ <- setupAccount("alice", 10L)
          result <- service.createRoutingBudget(budget(11L)())
        } yield inside(result) { case Left(error: InsufficientBalance.EstimateReject) =>
          (error.accountId, error.balance, error.reserved, error.estimatedCost) shouldBe
            ("alice", 10L, 0L, 11L)
        }
      }

      "count the routed transaction's own credits" in {
        val fixture = new SelfFundedPurchasesEnabledTest
        import fixture.*

        for {
          _ <- setupAccount("alice", 10L)
          // 10 - 30 + 20 covers the budget, and 10 - 30 stays above -25.
          created <- service.createRoutingBudget(budget(30L)(publishCredit("alice", 20L)))
          reserved <- store
            .reservedAmounts(Set(AccountId.tryCreate("alice")), clock.now)
            .valueOrFail("reserved")
        } yield {
          created shouldBe Right(CreateRoutingBudgetResponse())
          reserved shouldBe Map(AccountId.tryCreate("alice") -> NonNegativeLong.tryCreate(30L))
        }
      }

      "not count the routed transaction's own credits when self-funded purchases are disabled" in {
        val fixture = new SelfFundedPurchasesDisabledTest
        import fixture.*

        for {
          _ <- setupAccount("alice", 10L)
          result <- service.createRoutingBudget(budget(30L)(publishCredit("alice", 40L)))
        } yield inside(result) { case Left(error: InsufficientBalance.EstimateReject) =>
          (error.balance, error.estimatedCost) shouldBe (10L, 30L)
        }
      }

      "reject malformed create and release requests without reserving anything" in {
        val fixture = new SelfFundedPurchasesDisabledTest
        import fixture.*

        for {
          // Alice can afford a budget of 1, so only a rejection leaves nothing reserved.
          _ <- setupAccount("alice", 1L)
          badId <- service.createRoutingBudget(budget(1L, budgetId = "not-a-uuid")())
          emptyAccount <- service.createRoutingBudget(budget(1L, accountId = "")())
          malformedAccount <- service.createRoutingBudget(budget(1L, accountId = "acme//billing")())
          negativeAmount <- service.createRoutingBudget(budget(-1L)())
          noCheck <- service.createRoutingBudget(
            budget(1L)().copy(coveredBy = CreateRoutingBudgetRequest.CoveredBy.Empty)
          )
          badReleaseId <- service.releaseRoutingBudget(ReleaseRoutingBudgetRequest("not-a-uuid"))
          reserved <- store
            .reservedAmounts(Set(AccountId.tryCreate("alice")), clock.now)
            .valueOrFail("reserved")
        } yield {
          forEvery(
            Seq(badId, emptyAccount, malformedAccount, negativeAmount, noCheck, badReleaseId)
          ) { result =>
            inside(result) { case Left(error) =>
              error.code.id shouldBe ProtoDeserializationFailure.id
            }
          }
          reserved shouldBe Map(AccountId.tryCreate("alice") -> NonNegativeLong.zero)
        }
      }
    }

    "reject malformed requests without storing anything" in {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock)
      val key = CorrelationKey(DefaultDamlValues.lfhash(), "submission")
      val malformedAccountId = "acme//billing"
      val maxSequencingTime = Some(clock.now.plusSeconds(60).toProtoTimestamp)
      def charged(accountId: String) =
        ChargedAccount(
          accountId,
          trafficCost = 1L,
          maxSequencingTime = maxSequencingTime,
          coveredBy = ChargedAccount.CoveredBy.Empty,
        )
      val registrationId = UUID.randomUUID().toString

      for {
        badHash <- service.registerSubmission(
          RegisterSubmissionRequest("not-hex", "submission", Some(charged("alice")), registrationId)
        )
        noSubmissionId <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            "",
            Some(charged("alice")),
            registrationId,
          )
        )
        emptyAccount <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(charged("")),
            registrationId,
          )
        )
        malformedAccount <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(charged(malformedAccountId)),
            registrationId,
          )
        )
        noMaxSequencingTime <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(charged("alice").copy(maxSequencingTime = None)),
            registrationId,
          )
        )
        negativeCost <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(charged("alice").copy(trafficCost = -1L)),
            registrationId,
          )
        )
        // Adding the margin would overflow.
        expiryOverflow <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(
              charged("alice")
                .copy(maxSequencingTime = Some(CantonTimestamp.MaxValue.toProtoTimestamp))
            ),
            registrationId,
          )
        )
        badRegistrationId <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(charged("alice")),
            "not-a-uuid",
          )
        )
        badReleaseId <- service.releaseSubmission(
          ReleaseSubmissionRequest(key.changeIdHash.toHexString, key.submissionId, "not-a-uuid")
        )
        badRoutingBudgetId <- service.registerSubmission(
          RegisterSubmissionRequest(
            key.changeIdHash.toHexString,
            key.submissionId,
            Some(
              charged("alice").copy(coveredBy =
                ChargedAccount.CoveredBy.CheckRoutingBudget(FromRoutingBudget("not-a-uuid"))
              )
            ),
            registrationId,
          )
        )
        malformedGet <- service.getAccount(GetAccountRequest(malformedAccountId))
        malformedUpdate <- service.updateAccount(
          UpdateAccountRequest(malformedAccountId, Some(1L), "update")
        )
        malformedNoOpUpdate <- service.updateAccount(
          UpdateAccountRequest(malformedAccountId, None, "update")
        )
        stored <- store.lookupCorrelation(key).valueOrFail("lookup")
        balance <- store
          .getBalance(AccountId(String255.tryCreate(malformedAccountId)))
          .valueOrFail("balance")
      } yield {
        forEvery(
          Seq(
            badHash,
            noSubmissionId,
            emptyAccount,
            malformedAccount,
            noMaxSequencingTime,
            negativeCost,
            expiryOverflow,
            badRegistrationId,
            badReleaseId,
            badRoutingBudgetId,
            malformedGet,
            malformedUpdate,
            malformedNoOpUpdate,
          )
        ) { result =>
          inside(result) { case Left(error) =>
            error.code.id shouldBe ProtoDeserializationFailure.id
          }
        }
        stored shouldBe None
        balance shouldBe None
      }
    }
  }

  "routing budgets" should {
    class RoutingBudgetTest {
      val clock = new SimClock(loggerFactory = loggerFactory)
      val store = new TeaMemoryTrafficStore(loggerFactory)
      val service = newService(store, clock)
      val t0 = clock.now
      val b1 = UUID.randomUUID()
      val b2 = UUID.randomUUID()
      val key = CorrelationKey(DefaultDamlValues.lfhash(), "routed-submission")

      def release(budgetId: UUID) =
        service.releaseRoutingBudget(ReleaseRoutingBudgetRequest(budgetId.toString))
      def aliceAccount() = service.getAccount(GetAccountRequest("alice"))
      def account(reserved: Long) = Right(GetAccountResponse("alice", 100L, reserved))
      val routedSend = RegisterSubmissionRequest(
        changeIdHash = key.changeIdHash.toHexString,
        submissionId = key.submissionId,
        account = Some(
          ChargedAccount(
            "alice",
            trafficCost = 25L,
            // The send's reservation lasts until t0 + 12 minutes.
            maxSequencingTime = Some(t0.plus(Duration.ofMinutes(10)).toProtoTimestamp),
            coveredBy = ChargedAccount.CoveredBy.CheckRoutingBudget(FromRoutingBudget(b1.toString)),
          )
        ),
        registrationId = UUID.randomUUID().toString,
      )

      // Alice has a balance of 100, b1 holds 60 and b2 holds 30.
      def setupBudgets = for {
        _ <- store
          .persistTrafficDelta(
            AccountId.tryCreate("alice"),
            EventId.tryCreate("event"),
            EventSource.TeaAPI,
            TrafficDelta.creditBalanceDelta(100),
            t0,
          )
          .valueOrFail("persist")
        createdB1 <- service.createRoutingBudget(budget(60L, budgetId = b1.toString)())
        createdB2 <- service.createRoutingBudget(budget(30L, budgetId = b2.toString)())
      } yield forEvery(Seq(createdB1, createdB2))(_ shouldBe Right(CreateRoutingBudgetResponse()))

      def setupRoutedSend = for {
        _ <- setupBudgets
        routed <- service.registerSubmission(routedSend)
      } yield routed shouldBe Right(RegisterSubmissionResponse())
    }

    "reserve each budget's amount" in {
      val fixture = new RoutingBudgetTest
      import fixture.*

      for {
        _ <- setupBudgets
        withBudgets <- aliceAccount()
      } yield withBudgets shouldBe account(reserved = 90L)
    }

    "move a routed send's cost out of its budget" in {
      val fixture = new RoutingBudgetTest
      import fixture.*

      for {
        _ <- setupBudgets
        routed <- service.registerSubmission(routedSend)
        afterRouted <- aliceAccount()
      } yield {
        routed shouldBe Right(RegisterSubmissionResponse())
        // The send's 25 moves out of b1 into its own reservation, so the total stays the same.
        afterRouted shouldBe account(reserved = 90L)
      }
    }

    "free a released budget's remaining amount and keep the routed send's reservation" in {
      val fixture = new RoutingBudgetTest
      import fixture.*

      for {
        _ <- setupRoutedSend
        released <- release(b1)
        afterRelease <- aliceAccount()
      } yield {
        released shouldBe Right(ReleaseRoutingBudgetResponse())
        // b1's remaining 35 is freed, and b2's 30 and the send's 25 stay.
        afterRelease shouldBe account(reserved = 55L)
      }
    }

    "accept the release of an unknown budget" in {
      val fixture = new RoutingBudgetTest
      import fixture.*

      for {
        _ <- setupBudgets
        released <- release(UUID.randomUUID())
        afterRelease <- aliceAccount()
      } yield {
        released shouldBe Right(ReleaseRoutingBudgetResponse())
        afterRelease shouldBe account(reserved = 90L)
      }
    }

    "free expired budgets and keep the routed send's reservation" in {
      val fixture = new RoutingBudgetTest
      import fixture.*

      for {
        _ <- setupRoutedSend
        _ = clock.advanceTo(t0.plus(RoutingBudgetLifetime).minusSeconds(1))
        beforeExpiry <- aliceAccount()
        _ = clock.advanceTo(t0.plus(RoutingBudgetLifetime))
        afterExpiry <- aliceAccount()
      } yield {
        beforeExpiry shouldBe account(reserved = 90L)
        afterExpiry shouldBe account(reserved = 25L)
      }
    }
  }

  private def budget(
      amount: Long,
      accountId: String = "alice",
      budgetId: String = UUID.randomUUID().toString,
  )(exercises: TransactionExercise*): CreateRoutingBudgetRequest =
    CreateRoutingBudgetRequest(
      budgetId,
      accountId,
      amount,
      CreateRoutingBudgetRequest.CoveredBy.AvailableBalance(AvailableBalanceCheck(exercises)),
    )

  private def listRequest(
      pageSize: Option[Int] = None,
      pageToken: Option[String] = None,
      accountIdPrefix: Option[String] = None,
  ): ListAccountsRequest = ListAccountsRequest(pageSize, pageToken, accountIdPrefix)
}
