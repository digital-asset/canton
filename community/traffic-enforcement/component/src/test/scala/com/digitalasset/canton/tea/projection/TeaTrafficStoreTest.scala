// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import com.digitalasset.canton.config.CantonRequireTypes.String255
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveLong}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.ledger.participant.state.ChangeId
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.protocol.LfHash
import com.digitalasset.canton.tea.TrafficEnforcementErrors.InsufficientBalance.{
  EstimateReject,
  Reject,
}
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficEnforcementError
import com.digitalasset.canton.tea.projection.ReservationCheck.FromBudget
import com.digitalasset.canton.tea.projection.TrafficDelta.{creditBalanceDelta, debitBalanceDelta}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.{BaseTest, FailOnShutdown, ProtocolVersionChecksAsyncWordSpec}
import com.digitalasset.daml.lf.data.Ref
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.{Assertion, BeforeAndAfterAll}

import java.util.UUID
import scala.language.implicitConversions
import scala.reflect.ClassTag

trait TeaTrafficStoreTest
    extends BeforeAndAfterAll
    with BaseTest
    with ProtocolVersionChecksAsyncWordSpec
    with FailOnShutdown {
  this: AsyncWordSpec =>

  // Test convenience: let plain numeric literals stand in for NonNegativeLong balances.
  private implicit def intToNonNegativeLong(value: Int): NonNegativeLong =
    NonNegativeLong.tryCreate(value.toLong)
  private implicit def longToNonNegativeLong(value: Long): NonNegativeLong =
    NonNegativeLong.tryCreate(value)

  protected val clock = new SimClock(loggerFactory = loggerFactory)

  private def uniqueId = EventId.tryCreate(UUID.randomUUID().toString)

  private val ledgerApi = EventSource.LedgerAPICompletions
  private val teaApi = EventSource.TeaAPI
  protected val alice = AccountId.tryCreate("alice")
  private val butternut = AccountId.tryCreate("butternut")
  private val unknown = AccountId.tryCreate("unknown")

  protected val completionPolicy: CompletionAccountingPolicy = CompletionAccountingPolicy(
    debitRejectedCompletions = true,
    adminParty = Ref.Party.assertFromString("admin"),
  )

  private def changeIdHash(commandId: String): LfHash =
    ChangeId(
      Ref.UserId.assertFromString("user"),
      Ref.CommandId.assertFromString(commandId),
      Set(Ref.Party.assertFromString("alice")),
    ).hash

  private def retryChangeId: ChangeId =
    ChangeId(
      Ref.UserId.assertFromString("user"),
      Ref.CommandId.assertFromString("retry"),
      Set(Ref.Party.assertFromString("alice")),
    )

  protected def reservation(
      hash: LfHash,
      submissionId: String,
      cost: Long,
      insertedAt: CantonTimestamp,
      account: AccountId = alice,
  ): SubmissionCorrelation = SubmissionCorrelation(
    CorrelationKey(hash, submissionId),
    CorrelationAccount.Account(account, SendReservation(cost, insertedAt.plusSeconds(60))),
    insertedAt,
    UUID.randomUUID(),
  )

  protected def assertInsufficient[E <: TrafficEnforcementError: ClassTag](
      result: Either[TrafficEnforcementError, Unit],
      balance: Long,
      reserved: Long,
      cost: Long,
      accountId: AccountId = alice,
  ): Assertion =
    inside(result) { case Left(error) =>
      error shouldBe a[E]
      error.context should contain allOf (
        "account_id" -> accountId.unwrap,
        "balance" -> balance.toString,
        "reserved" -> reserved.toString,
        "traffic_cost" -> cost.toString,
      )
    }

  /** Small syntax helper to cut down on the boilerplate of calling `persistTrafficDelta`. Only the
    * account, delta and timestamp usually matter to a given test, everything else defaults to
    * sensible values that can be overridden when a test cares about them.
    */
  protected implicit class StoreOps(store: TeaTrafficStore) {
    def persist(
        account: AccountId,
        delta: TrafficDelta,
        timestamp: CantonTimestamp,
        eventId: EventId = uniqueId,
        source: EventSource = ledgerApi,
    ): FutureUnlessShutdown[Either[TrafficEnforcementError, Option[AccountState]]] =
      store
        .persistTrafficDelta(account, eventId, source, delta, timestamp)
        .value

    /** Happy path convenience: asserts the persist was not rejected and returns the optional
      * account state.
      */
    def persistOk(
        account: AccountId,
        delta: TrafficDelta,
        timestamp: CantonTimestamp,
        eventId: EventId = uniqueId,
        source: EventSource = ledgerApi,
    ): FutureUnlessShutdown[Option[AccountState]] =
      persist(account, delta, timestamp, eventId, source).map {
        case Right(state) => state
        case Left(err) => fail(s"expected the delta to be accepted, but it was rejected: $err")
      }

    def balance(account: AccountId): FutureUnlessShutdown[Option[AccountState]] =
      store.getBalance(account).value.map {
        case Right(state) => state
        case Left(err) => fail(s"expected the lookup to succeed, but it failed: $err")
      }

    def insertCorrelationOk(correlation: SubmissionCorrelation): FutureUnlessShutdown[Unit] =
      store.registerCorrelation(correlation, ReservationCheck.Unchecked).value.map {
        case Right(()) => ()
        case Left(err) => fail(s"expected the correlation to be inserted, but it failed: $err")
      }

    def register(
        correlation: SubmissionCorrelation,
        check: ReservationCheck = ReservationCheck.CheckAvailable,
    ): FutureUnlessShutdown[Either[TrafficEnforcementError, Unit]] =
      store.registerCorrelation(correlation, check).value

    def registerOk(
        correlation: SubmissionCorrelation,
        check: ReservationCheck = ReservationCheck.CheckAvailable,
    ): FutureUnlessShutdown[Unit] =
      register(correlation, check).map {
        case Right(()) => ()
        case Left(err) => fail(s"expected the correlation to be registered, but it failed: $err")
      }

    def reserved(
        accounts: Set[AccountId],
        now: CantonTimestamp,
    ): FutureUnlessShutdown[Map[AccountId, Long]] =
      store.reservedAmounts(accounts, now).value.map {
        case Right(amounts) => amounts.view.mapValues(_.value).toMap
        case Left(err) => fail(s"expected the reserved amounts, but the lookup failed: $err")
      }

    def balanceAndReservedOk(
        account: AccountId,
        now: CantonTimestamp,
    ): FutureUnlessShutdown[(Long, Long)] =
      store.balanceAndReserved(account, now).value.map {
        case Right((balance, reserved)) => (balance, reserved.value)
        case Left(err) =>
          fail(s"expected the balance and reserved amount, but the lookup failed: $err")
      }

    def createBudget(
        budgetId: UUID,
        account: AccountId,
        amount: Long,
        createdAt: CantonTimestamp,
        check: ReservationCheck.Checked = ReservationCheck.CheckAvailable,
    ): FutureUnlessShutdown[Either[TrafficEnforcementError, Unit]] =
      store
        .createRoutingBudget(
          budgetId,
          account,
          amount,
          check,
          createdAt,
          createdAt.plusSeconds(600),
        )
        .value

    def createBudgetOk(
        budgetId: UUID,
        account: AccountId,
        amount: Long,
        createdAt: CantonTimestamp,
        check: ReservationCheck.Checked = ReservationCheck.CheckAvailable,
    ): FutureUnlessShutdown[Unit] =
      createBudget(budgetId, account, amount, createdAt, check).map {
        case Right(()) => ()
        case Left(err) => fail(s"expected the budget to be created, but it failed: $err")
      }

    def deleteBudgetOk(budgetId: UUID): FutureUnlessShutdown[Unit] =
      store.deleteRoutingBudget(budgetId).value.map {
        case Right(()) => ()
        case Left(err) => fail(s"expected the budget to be deleted, but it failed: $err")
      }

    def deleteAllBudgetsOk(): FutureUnlessShutdown[Int] =
      store.deleteAllRoutingBudgets().value.map {
        case Right(deleted) => deleted
        case Left(err) => fail(s"expected the budgets to be deleted, but it failed: $err")
      }

    def correlation(key: CorrelationKey): FutureUnlessShutdown[Option[SubmissionCorrelation]] =
      store.lookupCorrelation(key).value.map {
        case Right(value) => value
        case Left(err) => fail(s"expected the lookup to succeed, but it failed: $err")
      }

    def listAccounts(
        prefix: Option[String],
        after: Option[AccountId],
        limit: Int,
    ): FutureUnlessShutdown[Seq[AccountId]] =
      store.listBalances(prefix, after, limit).value.map {
        case Right(states) => states.map(_.account)
        case Left(err) => fail(s"expected the listing to succeed, but it failed: $err")
      }

    def pruneOk(beforeInclusive: CantonTimestamp): FutureUnlessShutdown[PruneCounts] =
      store.prune(beforeInclusive).value.map {
        case Right(counts) => counts
        case Left(err) => fail(s"expected the prune to succeed, but it failed: $err")
      }
  }

  private def deltaEvent(
      delta: TrafficDelta,
      timestamp: CantonTimestamp,
      source: EventSource = ledgerApi,
  ): DeltaEvent = DeltaEvent(delta, timestamp, source)

  /** Shared assertion for the dedup tests: alice must have exactly one credit of 10, meaning any
    * duplicate (event_source, event_id) persist was ignored.
    */
  private def assertAliceHasInitialCredit(
      store: TeaTrafficStore,
      timestamp: CantonTimestamp,
  ): FutureUnlessShutdown[Unit] =
    for {
      balance <- store.balance(alice)
      events <- store.getEvents(alice, timestamp)
    } yield {
      balance shouldBe Some(AccountState.credits(alice, 10, timestamp))
      events should contain theSameElementsInOrderAs Seq(
        deltaEvent(creditBalanceDelta(10), timestamp)
      )
      ()
    }

  def teaTrafficStore[S <: TeaTrafficStore](
      mk: () => S,
      applyCompletion: (
          S,
          ProjectionEvent.Completion,
      ) => FutureUnlessShutdown[Option[CompletionDecision]],
  ): Unit = {
    "TeaTrafficStore" should {
      "return empty for unknown account" in {
        val store = mk()
        store.balance(unknown).map(_ shouldBe empty)
      }

      "list balances ordered by account ID, filtered by prefix and paged" in {
        val store = mk()
        val ids = Seq("acme/b", "acme/a", "acme_c", "acmeXd", "bob").map(AccountId.tryCreate)
        for {
          _ <- ids.foldLeft(FutureUnlessShutdown.pure(())) { (previous, id) =>
            previous.flatMap(_ =>
              store.persistOk(id, creditBalanceDelta(1), clock.now).map(_ => ())
            )
          }
          all <- store.listAccounts(None, None, 10)
          acmeSlash <- store.listAccounts(Some("acme/"), None, 10)
          // `_` is not a wildcard, so "acmeXd" must not match
          acmeUnderscore <- store.listAccounts(Some("acme_"), None, 10)
          page1 <- store.listAccounts(None, None, 2)
          page2 <- store.listAccounts(None, page1.lastOption, 2)
          page3 <- store.listAccounts(None, page2.lastOption, 2)
          prefixedPage2 <- store.listAccounts(Some("acme"), Some(AccountId.tryCreate("acme/b")), 10)
          noMatch <- store.listAccounts(Some("zzz"), None, 10)
        } yield {
          val (a, b, x, u, bob) = ("acme/a", "acme/b", "acmeXd", "acme_c", "bob")
          all.map(_.unwrap) shouldBe Seq(a, b, x, u, bob)
          acmeSlash.map(_.unwrap) shouldBe Seq(a, b)
          acmeUnderscore.map(_.unwrap) shouldBe Seq(u)
          page1.map(_.unwrap) shouldBe Seq(a, b)
          page2.map(_.unwrap) shouldBe Seq(x, u)
          page3.map(_.unwrap) shouldBe Seq(bob)
          prefixedPage2.map(_.unwrap) shouldBe Seq(x, u)
          noMatch shouldBe empty
        }
      }

      "return empty events for unknown account" in {
        val store = mk()
        store.getEvents(unknown, clock.now).map(_ shouldBe empty)
      }

      "insert events in the store" in {
        val store = mk()
        val timestamp1 = clock.now
        val timestamp2 = timestamp1.immediateSuccessor
        val timestamp3 = timestamp2.immediateSuccessor
        for {
          afterPersist1 <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          getBalance1 <- store.balance(alice)
          afterPersist2 <- store.persistOk(alice, debitBalanceDelta(5), timestamp2)
          getBalance2 <- store.balance(alice)
          afterPersist3 <- store.persistOk(alice, debitBalanceDelta(3), timestamp3)
          getBalance3 <- store.balance(alice)
        } yield {
          val expected1 = AccountState.credits(alice, 10, timestamp1)
          val expected2 = expected1.copy(totalDebits = 5L, updatedAt = timestamp2)
          val expected3 = expected2.copy(totalDebits = 8L, updatedAt = timestamp3)

          afterPersist1 shouldBe Some(expected1)
          getBalance1 shouldBe Some(expected1)
          afterPersist2 shouldBe Some(expected2)
          getBalance2 shouldBe Some(expected2)
          afterPersist3 shouldBe Some(expected3)
          getBalance3 shouldBe Some(expected3)
        }
      }

      "accumulate credits and debits and expose the balance" in {
        val store = mk()
        val timestamp1 = clock.now
        val timestamp2 = timestamp1.immediateSuccessor
        val timestamp3 = timestamp2.immediateSuccessor
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(100), timestamp1)
          _ <- store.persistOk(alice, debitBalanceDelta(30), timestamp2)
          _ <- store.persistOk(alice, debitBalanceDelta(20), timestamp3)
          finalBalance <- store.balance(alice)
        } yield {
          val state = finalBalance.value
          state.totalCredits.value shouldBe 100L
          state.totalDebits.value shouldBe 50L
          state.balance shouldBe 50L
          state.updatedAt shouldBe timestamp3
        }
      }

      "not overflow the total credit value" in {
        val store = mk()
        for {
          accountFetch <- store.persistOk(alice, creditBalanceDelta(Long.MaxValue), clock.now)
          // Going 1 above Long.MaxValue should be rejected
          rejected <- store.persist(alice, creditBalanceDelta(1L), clock.now)
        } yield {
          accountFetch.value.totalCredits.value shouldBe Long.MaxValue
          val error = rejected.left.value
          error.code.id shouldBe TrafficEnforcementErrors.TrafficUpdateOutOfBound.id
          error.context should contain allOf (
            "account_id" -> alice.toString,
            "traffic_delta" -> "1",
            "delta_type" -> "credit_delta",
          )
        }
      }

      "not overflow the total debit value" in {
        val store = mk()
        for {
          accountFetch <- store.persistOk(alice, debitBalanceDelta(Long.MaxValue), clock.now)
          // Going 1 above Long.MaxValue should be rejected
          rejected <- store.persist(alice, debitBalanceDelta(Long.MaxValue), clock.now)
        } yield {
          accountFetch.value.totalDebits.value shouldBe Long.MaxValue
          val error = rejected.left.value
          error.code.id shouldBe TrafficEnforcementErrors.TrafficUpdateOutOfBound.id
          error.context should contain allOf (
            "account_id" -> alice.toString,
            "traffic_delta" -> Long.MaxValue.toString,
            "delta_type" -> "debit_delta",
          )
        }
      }

      "not allow negative total credit value" in {
        val store = mk()
        for {
          // The totalCredit on the account is 0, going -1 would bring it to negative
          rejected <- store.persist(alice, creditBalanceDelta(-1L), clock.now)
          events <- store.getEvents(alice, CantonTimestamp.MinValue)
        } yield {
          events shouldBe empty
          val error = rejected.left.value
          error.code.id shouldBe TrafficEnforcementErrors.TrafficUpdateOutOfBound.id
          error.context should contain allOf (
            "account_id" -> alice.toString,
            "traffic_delta" -> "-1",
            "delta_type" -> "credit_delta",
          )
        }
      }

      "not allow negative total debit value" in {
        val store = mk()
        for {
          // The totalDebit on the account is 0, going -1 would bring it to negative
          rejected <- store.persist(alice, debitBalanceDelta(-1L), clock.now)
          events <- store.getEvents(alice, CantonTimestamp.MinValue)
        } yield {
          events shouldBe empty
          val error = rejected.left.value
          error.code.id shouldBe TrafficEnforcementErrors.TrafficUpdateOutOfBound.id
          error.context should contain allOf (
            "account_id" -> alice.toString,
            "traffic_delta" -> "-1",
            "delta_type" -> "debit_delta",
          )
        }
      }

      "leave the balance untouched when an update is rejected" in {
        val store = mk()
        val timestamp1 = clock.now
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(Long.MaxValue), timestamp1)
          rejected <- store.persist(alice, creditBalanceDelta(1L), timestamp1.immediateSuccessor)
          getBalance <- store.balance(alice)
        } yield {
          // The rejected update must not have been partially applied
          rejected.isLeft shouldBe true
          getBalance shouldBe Some(AccountState.credits(alice, Long.MaxValue, timestamp1))
        }
      }

      "scope by accounts" in {
        val store = mk()
        val timestamp1 = clock.now
        val timestamp2 = timestamp1.immediateSuccessor
        // Ids stored before the format existed can only be built with the constructor.
        val legacy = AccountId(String255.tryCreate("legacy//account"))
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          _ <- store.persistOk(butternut, debitBalanceDelta(5), timestamp2)
          _ <- store.persistOk(legacy, creditBalanceDelta(7), timestamp1)
          getBalanceAlice <- store.balance(alice)
          getBalanceButternut <- store.balance(butternut)
          getBalanceLegacy <- store.balance(legacy)
          legacyEvents <- store.getEvents(legacy, timestamp1)
        } yield {
          getBalanceAlice shouldBe Some(AccountState.credits(alice, 10, timestamp1))
          getBalanceButternut shouldBe Some(AccountState.debits(butternut, 5, timestamp2))
          getBalanceLegacy shouldBe Some(AccountState.credits(legacy, 7, timestamp1))
          legacyEvents shouldBe Seq(deltaEvent(creditBalanceDelta(7), timestamp1))
        }
      }

      "keep the most recent timestamp for out of order updates" in {
        val store = mk()
        val timestamp1 = clock.now
        val older = timestamp1.immediatePredecessor
        for {
          afterPersist1 <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          getBalance1 <- store.balance(alice)
          // An older event arrives after a newer one
          afterPersist2 <- store.persistOk(alice, debitBalanceDelta(3), older)
          getBalance2 <- store.balance(alice)
        } yield {
          val expected1 = AccountState(alice, totalDebits = 0, totalCredits = 10, timestamp1)
          // Should still be timestamp1 because it's more recent
          val expected2 = AccountState(alice, totalDebits = 3, totalCredits = 10, timestamp1)

          afterPersist1 shouldBe Some(expected1)
          getBalance1 shouldBe Some(expected1)
          afterPersist2 shouldBe Some(expected2)
          getBalance2 shouldBe Some(expected2)
        }
      }

      "advance the timestamp when a newer update arrives" in {
        val store = mk()
        val timestamp1 = clock.now
        val newer = timestamp1.immediateSuccessor
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          _ <- store.persistOk(alice, debitBalanceDelta(3), newer)
          getBalance <- store.balance(alice)
        } yield getBalance shouldBe Some(
          AccountState(alice, totalDebits = 3, totalCredits = 10, newer)
        )
      }

      "support negative balance deltas" in {
        val store = mk()
        val timestamp1 = clock.now
        for {
          _ <- store.persistOk(alice, debitBalanceDelta(10), timestamp1)
          negativeDebit <- store.persistOk(alice, debitBalanceDelta(-5), timestamp1)
          getBalanceDebit <- store.balance(alice)
          _ <- store.persistOk(butternut, creditBalanceDelta(10), timestamp1)
          negativeCredit <- store.persistOk(butternut, creditBalanceDelta(-3), timestamp1)
          getBalanceCredit <- store.balance(butternut)
        } yield {
          val expectedDebit = AccountState.debits(alice, 5, timestamp1)
          negativeDebit shouldBe Some(expectedDebit)
          getBalanceDebit shouldBe Some(expectedDebit)
          getBalanceDebit.value.balance shouldBe -5L

          val expectedCredit = AccountState.credits(butternut, 7, timestamp1)
          negativeCredit shouldBe Some(expectedCredit)
          getBalanceCredit shouldBe Some(expectedCredit)
          getBalanceCredit.value.balance shouldBe 7L
        }
      }

      "retrieve events" in {
        val store = mk()
        val timestamp1 = clock.now
        val timestamp2 = timestamp1.immediateSuccessor
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          events1 <- store.getEvents(alice, timestamp1)
          _ <- store.persistOk(alice, debitBalanceDelta(5), timestamp2)
          events2 <- store.getEvents(alice, timestamp1)
          // Filter by timestamp 2, should drop the first event
          events3 <- store.getEvents(alice, timestamp2)
          // Filter strictly after all events, should be empty
          events4 <- store.getEvents(alice, timestamp2.immediateSuccessor)
        } yield {
          events1 should contain theSameElementsInOrderAs Seq(
            deltaEvent(creditBalanceDelta(10), timestamp1)
          )
          events2 should contain theSameElementsInOrderAs Seq(
            deltaEvent(creditBalanceDelta(10), timestamp1),
            deltaEvent(debitBalanceDelta(5), timestamp2),
          )
          events3 should contain theSameElementsInOrderAs Seq(
            deltaEvent(debitBalanceDelta(5), timestamp2)
          )
          events4 shouldBe empty
        }
      }

      "retrieve events ordered by timestamp" in {
        val store = mk()
        val timestamp1 = clock.now
        // Event 2 has a timestamp older than event 1
        val timestamp2 = timestamp1.immediatePredecessor
        for {
          _ <- store.persistOk(alice, creditBalanceDelta(10), timestamp1)
          _ <- store.persistOk(alice, debitBalanceDelta(5), timestamp2)
          events <- store.getEvents(alice, timestamp2)
        } yield events should contain theSameElementsInOrderAs Seq(
          deltaEvent(debitBalanceDelta(5), timestamp2),
          deltaEvent(creditBalanceDelta(10), timestamp1),
        )
      }

      // Difference with the test below: here the duplicate targets the SAME account, so we check
      // that the second persist is ignored while a different source still goes through.
      "deduplicate on (event_source, event_id)" in {
        val store = mk()
        val timestamp1 = clock.now
        val id1 = EventId.tryCreate("id-1")
        for {
          first <- store.persistOk(
            alice,
            creditBalanceDelta(10),
            timestamp1,
            eventId = id1,
            source = ledgerApi,
          )
          // Same (source, id): must be a no-op
          dedup <- store.persistOk(
            alice,
            creditBalanceDelta(20),
            timestamp1,
            eventId = id1,
            source = ledgerApi,
          )
          _ <- assertAliceHasInitialCredit(store, timestamp1)
          // Unicity is per (event_source, event_id), so a different source should go through
          _ <- store.persistOk(
            alice,
            creditBalanceDelta(20),
            timestamp1,
            eventId = id1,
            source = teaApi,
          )
          events <- store.getEvents(alice, timestamp1)
          getBalance <- store.balance(alice)
        } yield {
          first shouldBe Some(AccountState.credits(alice, 10, timestamp1))
          // A duplicate persist returns the current, unchanged balance
          dedup shouldBe first
          getBalance shouldBe Some(AccountState.credits(alice, 30, timestamp1))
          events should contain theSameElementsInOrderAs
            Seq(deltaEvent(creditBalanceDelta(10), timestamp1)) :+
            deltaEvent(creditBalanceDelta(20), timestamp1, source = teaApi)
        }
      }

      // Difference with the test above: here the duplicate targets a DIFFERENT account, so we check
      // that dedup is global (per (source, id)) and not scoped per account, butternut is untouched.
      "deduplicate the same (event_source, event_id) across accounts" in {
        val store = mk()
        val timestamp1 = clock.now
        val sharedId = EventId.tryCreate("shared-id")
        for {
          first <- store.persistOk(alice, creditBalanceDelta(10), timestamp1, eventId = sharedId)
          // Same (source, id) globally: this is a no-op, butternut is never created
          dedup <- store.persistOk(
            butternut,
            creditBalanceDelta(20),
            timestamp1,
            eventId = sharedId,
          )
          _ <- assertAliceHasInitialCredit(store, timestamp1)
          getBalanceButternut <- store.balance(butternut)
          eventsButternut <- store.getEvents(butternut, timestamp1)
        } yield {
          first shouldBe Some(AccountState.credits(alice, 10, timestamp1))
          // The duplicate returns the (non-existent) balance of the account it targeted
          dedup shouldBe empty
          getBalanceButternut shouldBe empty
          eventsButternut shouldBe empty
        }
      }

      "insert and look up correlations" in {
        val store = mk()
        val hashA = changeIdHash("command-a")
        val hashB = changeIdHash("command-b")
        val keyA1 = CorrelationKey(hashA, "s1")
        val keyA2 = CorrelationKey(hashA, "s2")
        val timestamp = clock.now
        val registrationId = UUID.randomUUID()
        val withAccount = SubmissionCorrelation(
          keyA1,
          CorrelationAccount.Account(alice, SendReservation(0L, timestamp)),
          timestamp,
          registrationId,
        )
        val withoutAccount =
          SubmissionCorrelation(
            keyA2,
            CorrelationAccount.NoAccountSelected,
            timestamp,
            UUID.randomUUID(),
          )

        def assertConflict(result: Either[TrafficEnforcementError, Unit]) = inside(result) {
          case Left(error) =>
            error.code.id shouldBe TrafficEnforcementErrors.CorrelationConflict.id
            error.context should contain allOf (
              "change_id_hash" -> hashA.toHexString,
              "submission_id" -> "s1",
            )
        }

        for {
          _ <- store.insertCorrelationOk(withAccount)
          _ <- store.insertCorrelationOk(withoutAccount)
          foundWithAccount <- store.correlation(keyA1)
          foundWithoutAccount <- store.correlation(keyA2)
          missing <- store.correlation(CorrelationKey(hashB, "s1"))
          // A retry after a lost response repeats the registration id.
          retried <- store
            .registerCorrelation(withAccount, ReservationCheck.Unchecked)
            .value
          sameAccountConflict <- store
            .registerCorrelation(
              withAccount.copy(registrationId = UUID.randomUUID()),
              ReservationCheck.Unchecked,
            )
            .value
          // A duplicate submission has its own registration id.
          otherAccountConflict <- store
            .registerCorrelation(
              withAccount
                .copy(
                  account = CorrelationAccount.Account(butternut, SendReservation(0L, timestamp)),
                  registrationId = UUID.randomUUID(),
                ),
              ReservationCheck.Unchecked,
            )
            .value
          unchanged <- store.correlation(keyA1)
          wrongId <- store.deleteCorrelation(keyA1, UUID.randomUUID()).value
          afterWrongId <- store.correlation(keyA1)
          deleted <- store.deleteCorrelation(keyA1, registrationId).value
          afterDelete <- store.correlation(keyA1)
          deletedAgain <- store.deleteCorrelation(keyA1, registrationId).value
          deletedMissing <- store
            .deleteCorrelation(CorrelationKey(hashB, "s1"), registrationId)
            .value
          otherKey <- store.correlation(keyA2)
        } yield {
          foundWithAccount shouldBe Some(withAccount)
          foundWithoutAccount shouldBe Some(withoutAccount)
          missing shouldBe None
          retried shouldBe Right(())
          assertConflict(sameAccountConflict)
          assertConflict(otherAccountConflict)
          unchanged shouldBe Some(withAccount)
          wrongId shouldBe Right(())
          afterWrongId shouldBe Some(withAccount)
          deleted shouldBe Right(())
          afterDelete shouldBe None
          deletedAgain shouldBe Right(())
          deletedMissing shouldBe Right(())
          otherKey shouldBe Some(withoutAccount)
        }
      }

      "reserve send costs and check that the available balance covers them" in {
        val store = mk()
        val t0 = clock.now
        val expiry = t0.plusSeconds(60)
        val hash = changeIdHash("reserve")
        val first = reservation(hash, "s1", 60L, t0)
        val tooLarge = reservation(hash, "s2", 50L, t0)
        val unchecked = reservation(hash, "s3", 50L, t0)
        val butternutReservation = reservation(hash, "s4", 7L, t0, butternut)
        val marker =
          SubmissionCorrelation(
            CorrelationKey(hash, "s5"),
            CorrelationAccount.NoAccountSelected,
            t0,
            UUID.randomUUID(),
          )
        // Live means expires_at > now, so the reservations above no longer count at their expiry.
        val afterExpiry = reservation(hash, "s6", 90L, insertedAt = expiry)

        for {
          _ <- store.persistOk(alice, creditBalanceDelta(100), t0)
          _ <- store.registerOk(first)
          foundFirst <- store.correlation(first.key)
          // A retry after a lost response finds its own row before the check, so it succeeds
          // although the available 40 no longer covers its cost.
          retriedFirst <- store.register(first)
          short <- store.register(tooLarge)
          shortStored <- store.correlation(tooLarge.key)
          // A taken key returns a conflict whether or not the balance covers the cost.
          shortTakenKey <- store.register(reservation(hash, "s1", 50L, t0))
          takenKey <- store.register(reservation(hash, "s1", 10L, t0))
          _ <- store.registerOk(unchecked, ReservationCheck.Unchecked)
          _ <- store.registerOk(butternutReservation, ReservationCheck.Unchecked)
          _ <- store.registerOk(marker)
          // An account without a balance row has a balance of 0.
          withoutBalanceRow <- store.register(reservation(hash, "s7", 1L, t0, unknown))
          _ <- store.registerOk(reservation(hash, "s8", 0L, t0, unknown))
          reservedAtStart <- store.reserved(Set(alice, butternut, unknown), t0)
          aliceAtStart <- store.balanceAndReservedOk(alice, t0)
          // Butternut has a reservation but no balance row.
          butternutAtStart <- store.balanceAndReservedOk(butternut, t0)
          _ <- store.registerOk(afterExpiry)
          reservedAtExpiry <- store.reserved(Set(alice), expiry)
        } yield {
          foundFirst shouldBe Some(first)
          retriedFirst shouldBe Right(())
          assertInsufficient[Reject](short, balance = 100L, reserved = 60L, cost = 50L)
          shortStored shouldBe None
          forEvery(Seq(shortTakenKey, takenKey)) { result =>
            result.left.value.code.id shouldBe TrafficEnforcementErrors.CorrelationConflict.id
          }
          assertInsufficient[Reject](
            withoutBalanceRow,
            balance = 0L,
            reserved = 0L,
            cost = 1L,
            accountId = unknown,
          )
          reservedAtStart shouldBe Map(alice -> 110L, butternut -> 7L, unknown -> 0L)
          aliceAtStart shouldBe (100L, 110L)
          butternutAtStart shouldBe (0L, 7L)
          reservedAtExpiry shouldBe Map(alice -> 90L)
        }
      }

      "count the send's own credit within the overdraft limit" in {
        val store = mk()
        val t0 = clock.now
        val hash = changeIdHash("credit")
        def withCredit(credited: Long, maxOverdraft: Long) =
          ReservationCheck.CheckAvailableWithCredit(PositiveLong.tryCreate(credited), maxOverdraft)
        val covered = reservation(hash, "s1", 50L, t0)
        val notCovered = reservation(hash, "s2", 50L, t0)
        val overLimit = reservation(hash, "s3", 50L, t0)

        for {
          _ <- store.persistOk(alice, creditBalanceDelta(30), t0)
          _ <- store.registerOk(reservation(hash, "s0", 10L, t0))
          // Available 20: the credit of 40 covers the cost of 50, which leaves -30 within the limit.
          _ <- store.registerOk(covered, withCredit(40L, maxOverdraft = 30L))
          // Available -30: the credit of 50 doesn't cover the cost of 50 beyond the -30.
          short <- store.register(notCovered, withCredit(50L, maxOverdraft = 1000L))
          // Available -30: the credit of 100 covers the cost of 50, but that leaves -80 below -60.
          overdrawn <- store.register(overLimit, withCredit(100L, maxOverdraft = 60L))
          overLimitStored <- store.correlation(overLimit.key)
          // A retry finds its own row before the check, so it succeeds although it is now over the limit.
          retried <- store.register(covered, withCredit(40L, maxOverdraft = 0L))
          reservedAfter <- store.reserved(Set(alice), t0)
        } yield {
          inside(short) {
            case Left(error: TrafficEnforcementErrors.InsufficientBalance.RejectWithCredit) =>
              error.context should contain allOf (
                "account_id" -> alice.unwrap,
                "balance" -> "30",
                "reserved" -> "60",
                "traffic_cost" -> "50",
                "credited" -> "50",
              )
          }
          inside(overdrawn) {
            case Left(error: TrafficEnforcementErrors.OverdraftLimitExceeded.Reject) =>
              error.context should contain allOf (
                "account_id" -> alice.unwrap,
                "balance" -> "30",
                "reserved" -> "60",
                "traffic_cost" -> "50",
                "max_overdraft" -> "60",
              )
          }
          overLimitStored shouldBe None
          retried shouldBe Right(())
          reservedAfter shouldBe Map(alice -> 60L)
        }
      }

      "count the routed transaction's own credit in a routing budget within the overdraft limit" in {
        val store = mk()
        val t0 = clock.now
        def withCredit(credited: Long, maxOverdraft: Long) =
          ReservationCheck.CheckAvailableWithCredit(PositiveLong.tryCreate(credited), maxOverdraft)

        for {
          _ <- store.persistOk(alice, creditBalanceDelta(30), t0)
          // Available 30: the credit of 40 covers the budget of 50, which leaves -20 within the limit.
          _ <- store.createBudgetOk(UUID.randomUUID(), alice, 50L, t0, withCredit(40L, 30L))
          // Available -20: the credit of 10 doesn't cover the budget of 50.
          short <- store.createBudget(UUID.randomUUID(), alice, 50L, t0, withCredit(10L, 1000L))
          // Available -20: the credit of 100 covers the budget of 50, but that leaves -70 below -60.
          overdrawn <- store.createBudget(UUID.randomUUID(), alice, 50L, t0, withCredit(100L, 60L))
          reservedAfter <- store.reserved(Set(alice), t0)
        } yield {
          inside(short) {
            case Left(
                  error: TrafficEnforcementErrors.InsufficientBalance.EstimateRejectWithCredit
                ) =>
              (error.balance, error.reserved, error.estimatedCost, error.credited) shouldBe
                (30L, 50L, 50L, 10L)
          }
          inside(overdrawn) {
            case Left(error: TrafficEnforcementErrors.OverdraftLimitExceeded.Reject) =>
              (error.balance, error.reserved, error.trafficCost, error.maxOverdraft) shouldBe
                (30L, 50L, 50L, 60L)
          }
          reservedAfter shouldBe Map(alice -> 50L)
        }
      }

      "check routing budgets against the available balance and move routed send costs out of them" in {
        val store = mk()
        val t0 = clock.now
        val hash = changeIdHash("budget")
        val b1 = UUID.randomUUID()
        val b2 = UUID.randomUUID()
        val s1 = reservation(hash, "s1", 25L, t0)
        val budgetExpiry = t0.plusSeconds(600)

        for {
          _ <- store.persistOk(alice, creditBalanceDelta(70), t0)
          tooLarge <- store.createBudget(b1, alice, 120L, t0)
          _ <- store.createBudgetOk(b1, alice, 40L, t0)
          _ <- store.createBudgetOk(b2, alice, 10L, t0)
          afterCreate <- store.reserved(Set(alice), t0)
          // Only 20 is left, but a retry of b1's creation succeeds because b1 already exists.
          retriedBudget <- store.createBudget(b1, alice, 40L, t0)
          // b1 and b2 hold 50 of alice's 70 for their routing, so a checked send of 60 doesn't fit.
          checked <- store.register(reservation(hash, "s0", 60L, t0))
          // Neither does a third budget of 30.
          thirdBudget <- store.createBudget(UUID.randomUUID(), alice, 30L, t0)
          // A routed send moves its cost from b1 into its own reservation, so the total stays 50.
          _ <- store.registerOk(s1, FromBudget(b1))
          afterMove <- store.reserved(Set(alice), t0)
          // A duplicate submission with s1's key is rejected and must not move cost from b1 again.
          conflict <- store.register(
            s1.copy(registrationId = UUID.randomUUID()),
            FromBudget(b1),
          )
          afterConflict <- store.reserved(Set(alice), t0)
          // A retry of s1 itself succeeds without moving its cost again.
          retried <- store.register(s1, FromBudget(b1))
          afterRetry <- store.reserved(Set(alice), t0)
          // s2 costs 40, but b2 has only 10 left (e.g. underestimated costs). We accept it anyway
          // without a check, so we don't fail a submission halfway through routing.
          _ <- store.registerOk(reservation(hash, "s2", 40L, t0), FromBudget(b2))
          afterOverflow <- store.reserved(Set(alice), t0)
          _ <- store.deleteBudgetOk(b1)
          afterDelete <- store.reserved(Set(alice), t0)
          // b1 is gone (e.g. expired, or cleared by a restart). We still accept s3 without a check,
          // so we don't fail a submission halfway through routing.
          _ <- store.registerOk(reservation(hash, "s3", 50L, t0), FromBudget(b1))
          afterMissing <- store.reserved(Set(alice), t0)
          atBudgetExpiry <- store.reserved(Set(alice), budgetExpiry)
          deletedAll <- store.deleteAllBudgetsOk()
          afterDeleteAll <- store.reserved(Set(alice), t0)
        } yield {
          assertInsufficient[EstimateReject](tooLarge, balance = 70L, reserved = 0L, cost = 120L)
          afterCreate shouldBe Map(alice -> 50L)
          retriedBudget shouldBe Right(())
          assertInsufficient[Reject](checked, balance = 70L, reserved = 50L, cost = 60L)
          assertInsufficient[EstimateReject](thirdBudget, balance = 70L, reserved = 50L, cost = 30L)
          afterMove shouldBe Map(alice -> 50L)
          conflict.left.value.code.id shouldBe TrafficEnforcementErrors.CorrelationConflict.id
          afterConflict shouldBe Map(alice -> 50L)
          retried shouldBe Right(())
          afterRetry shouldBe Map(alice -> 50L)
          afterOverflow shouldBe Map(alice -> 80L)
          // Deleting b1 releases the 15 it had left.
          afterDelete shouldBe Map(alice -> 65L)
          afterMissing shouldBe Map(alice -> 115L)
          atBudgetExpiry shouldBe Map(alice -> 0L)
          deletedAll shouldBe 1
          afterDeleteAll shouldBe Map(alice -> 115L)
        }
      }

      "allow only as many concurrent checked reservations and routing budgets as the balance can cover" in {
        val store = mk()
        val t0 = clock.now
        val hash = changeIdHash("concurrent")
        val registrations = (1 to 5).toList.map(i => reservation(hash, s"s$i", 10L, t0))

        for {
          _ <- store.persistOk(alice, creditBalanceDelta(30), t0)
          // Start every operation before awaiting any.
          (registerFutures, budgetFutures) = registrations.map { registration =>
            store.register(registration) ->
              store.createBudget(UUID.randomUUID(), alice, 10L, t0)
          }.unzip
          registerResults <- FutureUnlessShutdown.sequence(registerFutures)
          budgetResults <- FutureUnlessShutdown.sequence(budgetFutures)
          stored <- FutureUnlessShutdown.sequence(registrations.map(r => store.correlation(r.key)))
          reservedAfter <- store.reserved(Set(alice), t0)
        } yield {
          val (rejected, succeeded) = (registerResults ++ budgetResults).partition(_.isLeft)
          succeeded should have size 3
          rejected should have size 7
          forAll(rejected) { result =>
            result.left.value.code.id shouldBe TrafficEnforcementErrors.InsufficientBalance.id
          }
          stored.map(_.isDefined) shouldBe registerResults.map(_.isRight)
          reservedAfter shouldBe Map(alice -> 30L)
        }
      }

      "prune events, correlations, uncharged completions and routing budgets" in {
        val store = mk()
        val ts1 = clock.now
        val ts2 = ts1.immediateSuccessor
        val ts3 = ts2.immediateSuccessor
        val ts4 = ts3.immediateSuccessor
        val delta1 = creditBalanceDelta(10)
        val delta2 = debitBalanceDelta(5)
        val delta3 = creditBalanceDelta(20)
        val delta4 = debitBalanceDelta(15)
        val hash = changeIdHash("prune")
        val correlation2 = SubmissionCorrelation(
          CorrelationKey(hash, "s2"),
          CorrelationAccount.Account(alice, SendReservation(0L, ts2)),
          ts2,
          UUID.randomUUID(),
        )
        val correlation3 = correlation2.copy(key = CorrelationKey(hash, "s3"), insertedAt = ts3)
        val correlation4 = correlation2.copy(key = CorrelationKey(hash, "s4"), insertedAt = ts4)

        val unchargedChangeId = ChangeId(
          Ref.UserId.assertFromString("user"),
          Ref.CommandId.assertFromString("uncharged"),
          Set(Ref.Party.assertFromString("alice")),
        )
        def completion(offset: Long, timestamp: CantonTimestamp) = ProjectionEvent.Completion(
          offset,
          timestamp,
          CompletionRecord(unchargedChangeId, s"s$offset", 7L, accepted = true),
        )
        def unchargedRow(offset: Long, timestamp: CantonTimestamp) = UnchargedCompletion(
          offset = offset,
          changeIdHash = unchargedChangeId.hash,
          submissionId = s"s$offset",
          paidTrafficCost = 7L,
          reason = UnchargedReason.MissingCorrelation,
          actAsCategory = ActAsCategory.SingleNonAdminActingParty,
          timestamp = timestamp,
        )

        for {
          _ <- store.persistOk(alice, delta1, ts1)
          _ <- store.persistOk(butternut, delta2, ts2)
          _ <- store.persistOk(alice, delta3, ts3)
          _ <- store.persistOk(butternut, delta4, ts4)
          _ <- store.createBudgetOk(UUID.randomUUID(), alice, 1L, ts3)
          _ <- store.createBudgetOk(UUID.randomUUID(), alice, 1L, ts4)
          _ <- store.insertCorrelationOk(correlation2)
          _ <- store.insertCorrelationOk(correlation3)
          _ <- store.insertCorrelationOk(correlation4)
          _ <- applyCompletion(store, completion(2L, ts2))
          _ <- applyCompletion(store, completion(4L, ts4))
          // A lower offset than the last applied one is skipped and must not insert or overwrite a row.
          _ <- applyCompletion(
            store,
            ProjectionEvent.Completion(
              2L,
              ts2,
              CompletionRecord(unchargedChangeId, "replayed", 9L, accepted = true),
            ),
          )
          aliceEventsBeforePrune <- store.getEvents(alice, CantonTimestamp.MinValue)
          butternutEventsBeforePrune <- store.getEvents(butternut, CantonTimestamp.MinValue)
          unchargedBeforePrune <- store.getUnchargedCompletions(CantonTimestamp.MinValue)
          prunedCount <- store.pruneOk(ts3)
          aliceEventsAfterPrune <- store.getEvents(alice, CantonTimestamp.MinValue)
          butternutEventsAfterPrune <- store.getEvents(butternut, CantonTimestamp.MinValue)
          correlation2AfterPrune <- store.correlation(correlation2.key)
          correlation3AfterPrune <- store.correlation(correlation3.key)
          correlation4AfterPrune <- store.correlation(correlation4.key)
          unchargedAfterPrune <- store.getUnchargedCompletions(CantonTimestamp.MinValue)
          reservedAfterPrune <- store.reserved(Set(alice), ts4)
        } yield {
          aliceEventsBeforePrune should contain theSameElementsInOrderAs Seq(
            deltaEvent(delta1, ts1),
            deltaEvent(delta3, ts3),
          )
          butternutEventsBeforePrune should contain theSameElementsInOrderAs Seq(
            deltaEvent(delta2, ts2),
            deltaEvent(delta4, ts4),
          )
          unchargedBeforePrune shouldBe Seq(unchargedRow(2L, ts2), unchargedRow(4L, ts4))
          prunedCount shouldBe PruneCounts(
            events = 3,
            correlations = 2,
            unchargedCompletions = 1,
            routingBudgets = 1,
          )
          aliceEventsAfterPrune shouldBe empty
          butternutEventsAfterPrune should contain theSameElementsInOrderAs Seq(
            deltaEvent(delta4, ts4)
          )
          correlation2AfterPrune shouldBe None
          correlation3AfterPrune shouldBe None
          correlation4AfterPrune shouldBe Some(correlation4)
          unchargedAfterPrune shouldBe Seq(unchargedRow(4L, ts4))
          reservedAfterPrune shouldBe Map(alice -> 1L)
        }
      }

      Seq("a debit" -> 50L, "a zero cost completion" -> 0L).foreach { case (name, cost) =>
        s"charge a reservation once after $name, even when the completion is replayed" in {
          val store = mk()
          val ts1 = clock.now
          val ts2 = ts1.immediateSuccessor
          val ts3 = ts2.immediateSuccessor
          val expiresAt = ts3.plusSeconds(60)
          val changeId = retryChangeId
          val key = CorrelationKey(changeId.hash, "retry-submission")
          def completion(offset: Long, timestamp: CantonTimestamp, cost: Long) =
            ProjectionEvent.Completion(
              offset,
              timestamp,
              CompletionRecord(changeId, key.submissionId, cost, accepted = true),
            )

          for {
            _ <- store.insertCorrelationOk(
              SubmissionCorrelation(
                key,
                CorrelationAccount.Account(alice, SendReservation(50L, expiresAt)),
                ts1,
                UUID.randomUUID(),
              )
            )
            reservedBefore <- store.reserved(Set(alice), ts3)
            first <- applyCompletion(store, completion(2L, ts2, cost))
            reservedAfterFirst <- store.reserved(Set(alice), ts3)
            _ <- store.insertCorrelationOk(
              SubmissionCorrelation(
                key,
                CorrelationAccount.Account(butternut, SendReservation(30L, expiresAt)),
                ts3,
                UUID.randomUUID(),
              )
            )
            retried <- applyCompletion(store, completion(2L, ts2, cost))
            lower <- applyCompletion(store, completion(1L, ts1, cost))
            reservedAfterReplays <- store.reserved(Set(alice, butternut), ts3)
            later <- applyCompletion(store, completion(4L, ts3.immediateSuccessor, 30L))
            reservedAfterLater <- store.reserved(Set(butternut), ts3)
            uncharged <- store.getUnchargedCompletions(CantonTimestamp.MinValue)
            aliceEvents <- store.getEvents(alice, CantonTimestamp.MinValue)
          } yield {
            reservedBefore shouldBe Map(alice -> 50L)
            if (cost == 0L) {
              first shouldBe Some(CompletionDecision.NoEvent)
              aliceEvents shouldBe empty
            } else {
              first shouldBe Some(
                CompletionDecision.Debit(AccountDelta(alice, debitBalanceDelta(cost)))
              )
              aliceEvents shouldBe Seq(deltaEvent(debitBalanceDelta(cost), ts2))
            }
            reservedAfterFirst shouldBe Map(alice -> 0L)
            retried shouldBe None
            lower shouldBe None
            reservedAfterReplays shouldBe Map(alice -> 0L, butternut -> 30L)
            // The later completion charges butternut, so the retry left its correlation in place.
            later shouldBe Some(
              CompletionDecision.Debit(AccountDelta(butternut, debitBalanceDelta(30L)))
            )
            reservedAfterLater shouldBe Map(butternut -> 0L)
            uncharged shouldBe empty
          }
        }
      }
    }
  }

}
