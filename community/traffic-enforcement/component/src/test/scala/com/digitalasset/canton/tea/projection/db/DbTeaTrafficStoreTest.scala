// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection.db

import com.daml.nameof.NameOf.functionFullName
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.config.{
  DbConfig,
  DbParametersConfig,
  PositiveFiniteDuration,
  ProcessingTimeout,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.{CloseContext, FutureUnlessShutdown}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.platform.config.TrafficEnforcementServerConfig
import com.digitalasset.canton.resource.DbLockedConnectionPool.NoActiveConnectionAvailable
import com.digitalasset.canton.resource.DbStorage
import com.digitalasset.canton.resource.DbStorage.DbAction.All
import com.digitalasset.canton.resource.DbStorage.Profile
import com.digitalasset.canton.store.db.DbStorageSetup.DbBasicConfig
import com.digitalasset.canton.store.db.{DbStorageIdempotency, DbTest, H2Test, PostgresTest}
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficEnforcementError
import com.digitalasset.canton.tea.projection.{
  CorrelationAccount,
  CorrelationKey,
  EventSource,
  ReservationCheck,
  SendReservation,
  SubmissionCorrelation,
  TeaTrafficStoreTest,
  TrafficDelta,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.DelayUtil
import com.digitalasset.canton.util.Thereafter.syntax.*
import com.digitalasset.canton.{BaseTest, DefaultDamlValues}
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

trait DbTeaTrafficStoreTest extends AsyncWordSpec with BaseTest with TeaTrafficStoreTest {
  this: DbTest =>

  private val defaultConfig = TrafficEnforcementServerConfig.Internal()

  private def newStore(
      db: DbStorage = storage,
      databaseQueryTimeout: PositiveFiniteDuration = defaultConfig.databaseQueryTimeout,
      accountLookupTimeout: PositiveFiniteDuration = defaultConfig.accountLookupTimeout,
  ): TeaDbTrafficStore =
    new TeaDbTrafficStore(
      db,
      loggerFactory,
      timeouts,
      databaseQueryTimeout,
      accountLookupTimeout,
    )

  private def timedOutStore(): TeaDbTrafficStore =
    newStore(databaseQueryTimeout = PositiveFiniteDuration.ofMillis(50))

  // H2 has no transaction-scoped statement timeout to fire.
  private def postgresOnly(
      test: => FutureUnlessShutdown[Assertion]
  ): FutureUnlessShutdown[Assertion] =
    storage.profile match {
      case _: Profile.Postgres => test
      case _: Profile.H2 => cancel("statement_timeout enforcement only applies to PostgreSQL")
    }

  override def cleanDb(
      storage: DbStorage
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Unit] = {
    import storage.api.*
    storage.update(
      DBIO.seq(
        sqlu"truncate table par_traffic_enforcement_event",
        sqlu"truncate table par_traffic_enforcement_correlations",
        sqlu"truncate table par_traffic_enforcement_uncharged_completions",
        sqlu"truncate table par_traffic_enforcement_balance",
        sqlu"truncate table par_traffic_enforcement_state",
        sqlu"truncate table par_traffic_enforcement_routing_budgets",
        // Double quotes to force H2 to use lower case table names
        sqlu"""truncate table "pekko_projection_offset_store"""",
        sqlu"""truncate table "pekko_projection_management"""",
      ),
      functionFullName,
    )
  }

  "TeaTrafficStore" should {
    behave like teaTrafficStore(
      () => newStore(),
      (store: TeaDbTrafficStore, event) => {
        import storage.api.*
        storage
          .queryAndUpdate(
            store
              .applyCompletionDBIO(
                event,
                "test",
                EventSource.LedgerAPICompletions,
                completionPolicy,
              )
              .transactionally,
            "apply_completion",
          )
      },
    )

    "keep a correlation that replaced a pruned one with the same key" in {
      val store = newStore()
      val pruned = SubmissionCorrelation(
        CorrelationKey(DefaultDamlValues.lfhash(), "submission"),
        CorrelationAccount
          .Account(alice, SendReservation(NonNegativeLong.zero, CantonTimestamp.Epoch)),
        CantonTimestamp.Epoch,
        UUID.randomUUID(),
      )
      val replacement =
        pruned.copy(
          insertedAt = pruned.insertedAt.plusSeconds(1),
          registrationId = UUID.randomUUID(),
        )

      for {
        _ <- store.insertCorrelationOk(pruned)
        _ <- store.pruneOk(pruned.insertedAt)
        _ <- store.insertCorrelationOk(replacement)
        deleted <- storage.update(
          store.deleteCorrelationDBIO(pruned.key, pruned.registrationId),
          "delete_pruned",
        )
        remaining <- store.correlation(pruned.key)
      } yield {
        deleted shouldBe 0
        remaining shouldBe Some(replacement)
      }
    }

    "read a correlation from before reservations as expired at its insert time" in {
      import storage.api.*
      val store = newStore()
      val key = CorrelationKey(DefaultDamlValues.lfhash(), "submission")
      val insertedAt = CantonTimestamp.Epoch
      val changeIdHash = key.changeIdHash.toHexString
      val old = SubmissionCorrelation(
        key,
        CorrelationAccount.Account(alice, SendReservation(NonNegativeLong.zero, insertedAt)),
        insertedAt,
        UUID.randomUUID(),
      )

      for {
        // Rows written before the migration have no expiry. The raw storage runs the plain insert
        // once, where the idempotency wrapper would rerun it and hit the primary key.
        _ <- storage.underlying.update_(
          sqlu"""insert into par_traffic_enforcement_correlations
                 (change_id_hash, submission_id, account_id, timestamp)
                 values ($changeIdHash, ${key.submissionId}, $alice, $insertedAt)""",
          "insert_old_correlation",
        )
        found <- store.correlation(key)
        registered <- store.register(old)
        _ <- store.deleteCorrelation(key, old.registrationId).value
        afterDelete <- store.correlation(key)
      } yield {
        found.map(_.copy(registrationId = old.registrationId)) shouldBe Some(old)
        // Old rows get a random id from the migration, so a registration conflicts and a release
        // leaves them.
        registered.left.value.code.id shouldBe TrafficEnforcementErrors.CorrelationConflict.id
        afterDelete shouldBe found
      }
    }

    "classify a malformed query as fatal" in {
      import storage.api.*
      val malformedQuery =
        sql"select nonexistent_column from par_traffic_enforcement_balance".as[Long]
      val classified: Future[TrafficEnforcementError] = loggerFactory.suppressWarningsAndErrors {
        storage.query(malformedQuery, "malformed_query").unwrap.transform {
          case Failure(ex) => Success(TeaDbTrafficStore.classifyFailure(ex))
          case Success(_) => Failure(new RuntimeException("expected the malformed query to fail"))
        }
      }
      classified.map(_ shouldBe a[TrafficEnforcementErrors.FatalFailure.Reject])
    }

    "classify a persist failure due to an infrastructure exception as fatal" in {
      import storage.api.*
      val accountId = AccountId.tryCreate("classify-persist-account")
      val trafficDelta = TrafficDelta.creditBalanceDelta(1L)
      val classify = TeaDbTrafficStore.classifyPersistFailure(accountId, trafficDelta)

      val malformedQuery =
        sql"select nonexistent_column from par_traffic_enforcement_balance".as[Long]
      loggerFactory
        .suppressWarningsAndErrors {
          storage
            .query(malformedQuery, "malformed_query")
            .unwrap
            .transform {
              case Failure(ex) => Success(ex)
              case Success(_) =>
                Failure(new RuntimeException("expected the malformed query to fail"))
            }
            // classify constructs the error, which logs it, so it must stay inside the
            // suppressed block.
            .map(classify)
        }
        .map(_ shouldBe a[TrafficEnforcementErrors.FatalFailure.Reject])
    }

    "classify a fired statement_timeout as transient" in postgresOnly {
      import storage.api.*
      val lockAcquired = Promise[Unit]()
      val releaseLock = Promise[Unit]()

      // Run on the raw (non-idempotency-wrapping) storage: the wrapper re-runs every write
      // once more after the first completes, which would re-acquire this lock forever.
      // NOTE: `lockHeld` holds a JDBC connection open until `releaseLock` is fulfilled. The storage
      // configures the connection pool to have at most as many connections as there are threads.
      // We therefore need to ensure that the test runs with at least 2 threads so that the `getBalance`
      // call below does not block forever trying to obtain a connection.
      val lockHeld = storage.underlying.queryAndUpdate(
        (for {
          _ <- sqlu"lock table par_traffic_enforcement_balance in access exclusive mode"
          _ = lockAcquired.success(())
          _ <- DBIO.from(releaseLock.future)
        } yield ()).transactionally,
        "hold_table_lock",
      )

      for {
        _ <- FutureUnlessShutdown.outcomeF(lockAcquired.future)
        // Released here rather than as a later step, so a failed lookup cannot leave the
        // access exclusive lock held and block every remaining case in this suite.
        result <- timedOutStore()
          .getBalance(AccountId.tryCreate("lock-test-account"))
          .value
          .thereafter(_ => releaseLock.trySuccess(()).discard)
        _ <- lockHeld
      } yield result.left.value shouldBe a[TrafficEnforcementErrors.TransientFailure.Reject]
    }

    def storeWithFullPool(
        databaseQueryTimeout: PositiveFiniteDuration = defaultConfig.databaseQueryTimeout,
        accountLookupTimeout: PositiveFiniteDuration = defaultConfig.accountLookupTimeout,
    ): (DbTeaTrafficStoreTest.FullConnectionPoolStorage, TeaDbTrafficStore) = {
      val fullPoolStorage = new DbTeaTrafficStoreTest.FullConnectionPoolStorage(
        storage.underlying,
        timeouts,
        loggerFactory,
      )
      (fullPoolStorage, newStore(fullPoolStorage, databaseQueryTimeout, accountLookupTimeout))
    }
    val fullPoolCorrelation = SubmissionCorrelation(
      CorrelationKey(DefaultDamlValues.lfhash(), "submission"),
      CorrelationAccount
        .Account(alice, SendReservation(NonNegativeLong.zero, CantonTimestamp.Epoch)),
      CantonTimestamp.Epoch,
      UUID.randomUUID(),
    )

    "retry a write while the pool has no free connection" in {
      val (fullPoolStorage, store) = storeWithFullPool()

      fullPoolStorage.failNextAttempts(2)
      for {
        _ <- store.insertCorrelationOk(fullPoolCorrelation)
        stored <- store.correlation(fullPoolCorrelation.key)
      } yield {
        fullPoolStorage.attempts shouldBe 3
        stored shouldBe Some(fullPoolCorrelation)
      }
    }

    "give up with a transient failure when the pool stays full" in {
      // The 1ms query timeout caps every delay after the first 50ms one, so the retries take
      // about 60ms in total.
      val (fullPoolStorage, store) =
        storeWithFullPool(databaseQueryTimeout = PositiveFiniteDuration.ofMillis(1))

      fullPoolStorage.failNextAttempts(Int.MaxValue)
      store.registerCorrelation(fullPoolCorrelation, ReservationCheck.Unchecked).value.map {
        result =>
          result.left.value shouldBe a[TrafficEnforcementErrors.TransientFailure.Reject]
          fullPoolStorage.attempts shouldBe TeaDbTrafficStore.NoActiveConnectionMaxRetries + 1
      }
    }

    "stop retrying in time to answer before the client times out" in {
      // Retries stop 150ms in. Every delay is at least 25ms, so all 10 retries would need 275ms.
      val (fullPoolStorage, store) = storeWithFullPool(
        databaseQueryTimeout = PositiveFiniteDuration.ofMillis(50),
        accountLookupTimeout = PositiveFiniteDuration.ofMillis(300),
      )

      fullPoolStorage.failNextAttempts(Int.MaxValue)
      store.registerCorrelation(fullPoolCorrelation, ReservationCheck.Unchecked).value.map {
        result =>
          result.left.value shouldBe a[TrafficEnforcementErrors.TransientFailure.Reject]
          fullPoolStorage.attempts should be > 1
          fullPoolStorage.attempts should be < TeaDbTrafficStore.NoActiveConnectionMaxRetries + 1
      }
    }

    "cancel a correlation insert that runs past the statement timeout" in postgresOnly {
      import storage.api.*
      val lockAcquired = Promise[Unit]()
      val releaseLock = Promise[Unit]()

      // Same setup as the balance lookup case above.
      val lockHeld = storage.underlying.queryAndUpdate(
        (for {
          _ <- sqlu"lock table par_traffic_enforcement_correlations in access exclusive mode"
          _ = lockAcquired.success(())
          _ <- DBIO.from(releaseLock.future)
        } yield ()).transactionally,
        "hold_table_lock",
      )
      // The check after the lock is released must not run under the 50 ms timeout too: on a
      // loaded machine even this lookup can take longer and be cancelled.
      val verificationStore = newStore()

      for {
        _ <- FutureUnlessShutdown.outcomeF(lockAcquired.future)
        result <- timedOutStore()
          .registerCorrelation(fullPoolCorrelation, ReservationCheck.Unchecked)
          .value
          .thereafter(_ => releaseLock.trySuccess(()).discard)
        _ <- lockHeld
        stored <- verificationStore.correlation(fullPoolCorrelation.key)
      } yield {
        result.left.value shouldBe a[TrafficEnforcementErrors.TransientFailure.Reject]
        stored shouldBe None
      }
    }

    // This one makes sure a registration actually waits on the lock (unlike the shared concurrency test).
    "make a checked registration wait for the balance row lock, up to the statement timeout" in postgresOnly {
      import storage.api.*
      val t0 = CantonTimestamp.Epoch
      val hash = DefaultDamlValues.lfhash()
      val timedOut = reservation(hash, "timed-out", 10L, t0)
      val waiting = reservation(hash, "waiting", 50L, t0)
      // A slow lock holder on a loaded machine must not time out the waiting registration.
      val store = newStore(databaseQueryTimeout = PositiveFiniteDuration.ofSeconds(30))
      val lockAcquired = Promise[Unit]()
      val commit = Promise[Unit]()

      // Commit only once a registration waits for our lock, so it must count our insert.
      // Reading pg_locks because pg_stat_activity keeps its first snapshot for the whole
      // transaction.
      def awaitBlockedSession(attemptsLeft: Int): DBIO[Unit] =
        sql"""select count(*) from pg_locks
              where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))"""
          .as[Long]
          .head
          .flatMap {
            case 0L if attemptsLeft > 0 =>
              DBIO
                .from(DelayUtil.delay(10.millis))
                .andThen(awaitBlockedSession(attemptsLeft - 1))
            case 0L => DBIO.failed(new IllegalStateException("no session waited for the lock"))
            case _ => DBIO.successful(())
          }
      def holdBalanceRowLock() = storage.underlying.queryAndUpdate(
        (for {
          _ <- sql"""select 1 from par_traffic_enforcement_balance
                     where account_id = $alice for update""".as[Int]
          _ = lockAcquired.success(())
          _ <- DBIO.from(commit.future)
          _ <- awaitBlockedSession(attemptsLeft = 500)
          _ <- store.insertCorrelationDBIO(reservation(hash, "competing", 60L, t0))
        } yield ()).transactionally,
        "hold_balance_row_lock",
      )

      for {
        _ <- store.persistOk(alice, TrafficDelta.creditBalanceDelta(100L), t0)
        lockHeld = holdBalanceRowLock()
          // If the holder fails before locking, we go on so that `lockHeld` reports why.
          .thereafter(_ => lockAcquired.trySuccess(()).discard)
        _ <- FutureUnlessShutdown.outcomeF(lockAcquired.future)
        // We let the lock holder go on here, so a failed step can't leave the row lock held.
        timedOutResult <- timedOutStore()
          .register(timedOut)
          .thereafter(_ => commit.trySuccess(()).discard)
        waitingResult <- store.register(waiting)
        _ <- lockHeld
        timedOutStored <- store.correlation(timedOut.key)
      } yield {
        timedOutResult.left.value shouldBe a[TrafficEnforcementErrors.TransientFailure.Reject]
        timedOutStored shouldBe None
        waitingResult.left.value.code.id shouldBe TrafficEnforcementErrors.InsufficientBalance.id
      }
    }
  }
}

object DbTeaTrafficStoreTest {

  /** Fails writes with `NoActiveConnectionAvailable` before they reach the underlying storage, for
    * the requested number of attempts.
    */
  final class FullConnectionPoolStorage(
      underlying: DbStorage,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
  )(implicit ec: ExecutionContext)
      extends DbStorageIdempotency(underlying, timeouts, loggerFactory) {
    private val remainingFailures = new AtomicInteger(0)
    private val attemptCount = new AtomicInteger(0)

    def failNextAttempts(count: Int): Unit = remainingFailures.set(count)
    def attempts: Int = attemptCount.get()

    override protected[canton] def runWrite[A](
        action: All[A],
        operationName: String,
        maxRetries: Int,
    )(implicit traceContext: TraceContext, closeContext: CloseContext): FutureUnlessShutdown[A] = {
      attemptCount.incrementAndGet().discard
      if (remainingFailures.getAndUpdate(n => math.max(n - 1, 0)) > 0)
        FutureUnlessShutdown.failed(NoActiveConnectionAvailable())
      else super.runWrite(action, operationName, maxRetries)
    }
  }
}

class DbTeaTrafficStorePostgresTest extends DbTeaTrafficStoreTest with PostgresTest {
  override def mkDbConfig(basicConfig: DbBasicConfig): DbConfig.Postgres = {
    // Ensure that the DB has at least 2 connections (see NOTE above)
    val nbThreads = Threading.detectNumberOfThreads(NamedLogging.noopNoTracingLogger)
    val nbConnections = nbThreads.max(PositiveInt.two)

    val defaultDbConfig = super.mkDbConfig(basicConfig)
    defaultDbConfig.copy(parameters = DbParametersConfig(maxConnections = Some(nbConnections)))
  }
}

class DbTeaTrafficStoreH2Test extends DbTeaTrafficStoreTest with H2Test
