// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection.db

import cats.data.EitherT
import cats.syntax.applicativeError.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.config.{PositiveFiniteDuration, ProcessingTimeout}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, TracedLogger}
import com.digitalasset.canton.resource.DbStorage.Profile
import com.digitalasset.canton.resource.{
  DbExceptionRetryPolicy,
  DbLockedConnectionPool,
  DbStorage,
  DbStore,
}
import com.digitalasset.canton.store.db.DbDeserializationException
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficEnforcementError
import com.digitalasset.canton.tea.projection.*
import com.digitalasset.canton.tea.projection.db.TeaDbTrafficStore.{
  BudgetOutcome,
  RegisterOutcome,
  TrafficUpdateOutOfBoundException,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.retry
import com.digitalasset.canton.util.retry.{ErrorKind, ExceptionRetryPolicy}
import com.digitalasset.nonempty.NonEmpty
import org.postgresql.util.PSQLState
import org.slf4j.event.Level
import slick.jdbc.GetResult

import java.sql.SQLException
import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.{Deadline, DurationInt}
import scala.util.control.NoStackTrace
import scala.util.{Failure, Success}

/** Store for DB operations on traffic persistence.
  */
class TeaDbTrafficStore(
    override val storage: DbStorage,
    override val loggerFactory: NamedLoggerFactory,
    override val timeouts: ProcessingTimeout,
    databaseQueryTimeout: PositiveFiniteDuration,
    accountLookupTimeout: PositiveFiniteDuration,
)(implicit ec: ExecutionContext)
    extends DbStore
    with TeaTrafficStore {
  import storage.api.*

  override def registerCorrelation(correlation: SubmissionCorrelation, check: ReservationCheck)(
      implicit traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] = {
    val action = (check, correlation.account) match {
      // A submission without reassignments: its single send checks the available balance itself.
      case (
            checked: ReservationCheck.Checked,
            CorrelationAccount.Account(accountId, reservation),
          ) =>
        checkedInsertCorrelationDBIO(
          correlation,
          checked,
          accountId,
          reservation.cost,
        ).transactionally
      // A routed send: the budget already passed the check for the whole submission.
      case (
            ReservationCheck.FromBudget(budgetId),
            CorrelationAccount.Account(accountId, reservation),
          ) =>
        budgetInsertCorrelationDBIO(
          correlation,
          budgetId,
          accountId,
          reservation.cost,
        ).transactionally
      case _ => insertCorrelationOutcomeDBIO(correlation).transactionally
    }
    // The participant retries the whole call with the same registration id instead.
    singleAttemptUpdate(withStatementTimeout(action), "insert_correlation")
      .subflatMap[TrafficEnforcementError, Unit] {
        case RegisterOutcome.Registered => Right(())
        case RegisterOutcome.Conflict => Left(correlation.key.conflictError)
        case RegisterOutcome.Refused(accountId, refusal) => Left(refusal.toError(accountId))
      }
  }

  private def insertCorrelationOutcomeDBIO(correlation: SubmissionCorrelation) =
    insertCorrelationDBIO(correlation).flatMap(outcomeAfterInsertDBIO(correlation, _))

  private def outcomeAfterInsertDBIO(correlation: SubmissionCorrelation, insertedRows: Int) =
    if (insertedRows == 1) DBIO.successful[RegisterOutcome](RegisterOutcome.Registered)
    else outcomeWithoutInsertDBIO(correlation)

  /** Returns success if the submission's row has our registration id, because then an earlier
    * attempt of this call wrote it. Otherwise returns a conflict.
    */
  private def outcomeWithoutInsertDBIO(correlation: SubmissionCorrelation) = {
    val changeIdHash = correlation.key.changeIdHash.toHexString
    sql"""select 1 from par_traffic_enforcement_correlations
          where change_id_hash = $changeIdHash and submission_id = ${correlation.key.submissionId}
            and registration_id = ${correlation.registrationId}"""
      .as[Int]
      .headOption
      .map(ownRow => if (ownRow.isDefined) RegisterOutcome.Registered else RegisterOutcome.Conflict)
  }

  /** Looks up the submission's existing row: `None` if there is none, success if it has our
    * registration id, and a conflict otherwise.
    */
  private def existingRowOutcomeDBIO(correlation: SubmissionCorrelation) = {
    val changeIdHash = correlation.key.changeIdHash.toHexString
    sql"""select registration_id from par_traffic_enforcement_correlations
          where change_id_hash = $changeIdHash and submission_id = ${correlation.key.submissionId}"""
      .as[UUID]
      .headOption
      .map(_.map { storedId =>
        if (storedId == correlation.registrationId) RegisterOutcome.Registered
        else RegisterOutcome.Conflict
      })
  }

  /** We lock the balance row so checked registrations for the same account run one at a time. A
    * taken key returns a conflict, or success for a retry, before the check. Otherwise we insert
    * only if [[ReservationCheck.refusal]] finds no reason to refuse.
    */
  private def checkedInsertCorrelationDBIO(
      correlation: SubmissionCorrelation,
      check: ReservationCheck.Checked,
      accountId: AccountId,
      cost: NonNegativeLong,
  ) =
    for {
      balance <- lockBalanceDBIO(accountId)
      existing <- existingRowOutcomeDBIO(correlation)
      outcome <- existing match {
        case Some(existingOutcome) => DBIO.successful[RegisterOutcome](existingOutcome)
        case None =>
          liveReservedDBIO(accountId, correlation.insertedAt).flatMap { reserved =>
            ReservationCheck.refusal(check, balance, reserved, cost) match {
              case Some(refusal) =>
                DBIO.successful[RegisterOutcome](
                  RegisterOutcome.Refused(accountId, refusal)
                )
              case None => insertCorrelationOutcomeDBIO(correlation)
            }
          }
      }
    } yield outcome

  /** Moves the cost out of the budget only if the insert added a row, so a retry with the same
    * registration id doesn't move it twice.
    */
  private def budgetInsertCorrelationDBIO(
      correlation: SubmissionCorrelation,
      budgetId: UUID,
      accountId: AccountId,
      cost: NonNegativeLong,
  ) = {
    val now = correlation.insertedAt
    for {
      _ <- lockBalanceDBIO(accountId)
      insertedRows <- insertCorrelationDBIO(correlation)
      _ <-
        if (insertedRows == 1)
          sqlu"""update par_traffic_enforcement_routing_budgets
                  set remaining = remaining - least(remaining, ${cost.value})
                  where budget_id = $budgetId and account_id = $accountId and expires_at > $now"""
        else DBIO.successful(0)
      outcome <- outcomeAfterInsertDBIO(correlation, insertedRows)
    } yield outcome
  }

  /** Locks the balance row and returns the balance, which is 0 without a row. */
  private def lockBalanceDBIO(accountId: AccountId) =
    sql"""select total_credits, total_debits from par_traffic_enforcement_balance
          where account_id = $accountId for update"""
      .as[(Long, Long)]
      .headOption
      .map(_.fold(0L) { case (credits, debits) => credits - debits })

  // A separate statement after the lock, so it sees the reservations and budgets that concurrent
  // writers committed while we waited.
  private def liveReservedDBIO(accountId: AccountId, now: CantonTimestamp) = {
    import DbStorage.Implicits.BuilderChain.*
    (sql"select " ++ liveReservedSql(accountId, now)).as[Long].head
  }

  private def liveReservedSql(accountId: AccountId, now: CantonTimestamp) =
    sql"""(select coalesce(sum(reserved_cost), 0) from par_traffic_enforcement_correlations
            where account_id = $accountId and expires_at > $now)
          + (select coalesce(sum(remaining), 0) from par_traffic_enforcement_routing_budgets
            where account_id = $accountId and expires_at > $now)"""

  override def createRoutingBudget(
      budgetId: UUID,
      accountId: AccountId,
      amount: NonNegativeLong,
      check: ReservationCheck.Checked,
      createdAt: CantonTimestamp,
      expiresAt: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] = {
    val action = for {
      balance <- lockBalanceDBIO(accountId)
      // A retry must not count the budget that an earlier attempt created.
      existing <- routingBudgetExistsDBIO(budgetId, accountId)
      outcome <-
        if (existing) DBIO.successful[BudgetOutcome](BudgetOutcome.Created)
        else
          liveReservedDBIO(accountId, createdAt).flatMap { reserved =>
            ReservationCheck.refusal(check, balance, reserved, amount) match {
              case Some(refusal) =>
                DBIO.successful[BudgetOutcome](BudgetOutcome.Refused(refusal))
              case None =>
                insertRoutingBudgetDBIO(budgetId, accountId, amount, createdAt, expiresAt)
                  .map[BudgetOutcome](_ => BudgetOutcome.Created)
            }
          }
    } yield outcome
    singleAttemptUpdate(withStatementTimeout(action.transactionally), "create_routing_budget")
      .subflatMap[TrafficEnforcementError, Unit] {
        case BudgetOutcome.Created => Right(())
        case BudgetOutcome.Refused(refusal) => Left(refusal.toEstimateError(accountId))
      }
  }

  private def routingBudgetExistsDBIO(budgetId: UUID, accountId: AccountId) =
    sql"""select 1 from par_traffic_enforcement_routing_budgets
          where budget_id = $budgetId and account_id = $accountId"""
      .as[Int]
      .headOption
      .map(_.isDefined)

  private def insertRoutingBudgetDBIO(
      budgetId: UUID,
      accountId: AccountId,
      amount: NonNegativeLong,
      createdAt: CantonTimestamp,
      expiresAt: CantonTimestamp,
  ) =
    storage.profile match {
      case _: Profile.Postgres =>
        sqlu"""insert into par_traffic_enforcement_routing_budgets
               (budget_id, account_id, remaining, created_at, expires_at)
               values ($budgetId, $accountId, ${amount.value}, $createdAt, $expiresAt)
               on conflict (budget_id) do nothing"""
      case _: Profile.H2 =>
        sqlu"""merge into par_traffic_enforcement_routing_budgets t
               using (values ($budgetId, $accountId, ${amount.value}, $createdAt, $expiresAt))
                 as v(budget_id, account_id, remaining, created_at, expires_at)
               on t.budget_id = v.budget_id
               when not matched then
                 insert (budget_id, account_id, remaining, created_at, expires_at)
                 values (v.budget_id, v.account_id, v.remaining, v.created_at, v.expires_at)"""
    }

  override def deleteRoutingBudget(budgetId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    singleAttemptUpdate(
      withStatementTimeout(
        sqlu"delete from par_traffic_enforcement_routing_budgets where budget_id = $budgetId"
      ),
      "delete_routing_budget",
    ).map(_ => ())

  override def deleteAllRoutingBudgets()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Int] =
    singleAttemptUpdate(
      sqlu"delete from par_traffic_enforcement_routing_budgets",
      "delete_all_routing_budgets",
    )

  private[db] def insertCorrelationDBIO(correlation: SubmissionCorrelation) = {
    val changeIdHash = correlation.key.changeIdHash.toHexString
    val submissionId = correlation.key.submissionId
    val insertedAt = correlation.insertedAt
    val registrationId = correlation.registrationId
    val (accountId, reservedCost, expiresAt) = correlation.account match {
      case CorrelationAccount.Account(id, reservation) =>
        (Some(id), reservation.cost.value, Some(reservation.expiresAt))
      case CorrelationAccount.NoAccountSelected => (None, 0L, None)
    }
    storage.profile match {
      case _: Profile.Postgres =>
        sqlu"""insert into par_traffic_enforcement_correlations
               (change_id_hash, submission_id, account_id, timestamp, reserved_cost, expires_at, registration_id)
               values ($changeIdHash, $submissionId, $accountId, $insertedAt, $reservedCost, $expiresAt, $registrationId)
               on conflict (change_id_hash, submission_id) do nothing"""
      case _: Profile.H2 =>
        sqlu"""merge into par_traffic_enforcement_correlations t
               using (values ($changeIdHash, $submissionId, $accountId, $insertedAt, $reservedCost, $expiresAt, $registrationId))
                 as v(change_id_hash, submission_id, account_id, timestamp, reserved_cost, expires_at, registration_id)
               on t.change_id_hash = v.change_id_hash and t.submission_id = v.submission_id
               when not matched then
                 insert (change_id_hash, submission_id, account_id, timestamp, reserved_cost, expires_at, registration_id)
                 values (v.change_id_hash, v.submission_id, v.account_id, v.timestamp, v.reserved_cost, v.expires_at, v.registration_id)"""
    }
  }

  override def reservedAmounts(accounts: Set[AccountId], now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Map[AccountId, NonNegativeLong]] =
    NonEmpty.from(accounts.map(_.unwrap)) match {
      case None => EitherT.rightT(Map.empty)
      case Some(accountIds) =>
        import DbStorage.Implicits.BuilderChain.*
        val inAccounts = DbStorage.toInClause("account_id", accountIds)
        // One statement, so a commit that moves an amount between the tables can't fall between
        // two reads.
        val query =
          (sql"""select account_id, sum(amount) from (
                   select account_id, reserved_cost as amount from par_traffic_enforcement_correlations
                   where expires_at > $now and """ ++ inAccounts ++ sql"""
                   union all
                   select account_id, remaining from par_traffic_enforcement_routing_budgets
                   where expires_at > $now and """ ++ inAccounts ++ sql"""
                 ) live group by account_id""")
            .as[(AccountId, NonNegativeLong)]
            .map(_.toMap)
        storage
          .queryWithStatementTimeout(
            query,
            databaseQueryTimeout,
            "reserved_amounts",
            maxRetries = 0,
          )
          .map(sums =>
            accounts
              .map(account => account -> sums.getOrElse(account, NonNegativeLong.zero))
              .toMap
          )
          .attemptT
          .leftMap(TeaDbTrafficStore.classifyFailure)
    }

  override def balanceAndReserved(accountId: AccountId, now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, (Long, NonNegativeLong)] = {
    import DbStorage.Implicits.BuilderChain.*
    val query =
      (sql"""select
              (select total_credits - total_debits from par_traffic_enforcement_balance
                where account_id = $accountId),
              """ ++ liveReservedSql(accountId, now))
        .as[(Option[Long], NonNegativeLong)]
        .head
    storage
      .queryWithStatementTimeout(
        query,
        databaseQueryTimeout,
        "balance_and_reserved",
        maxRetries = 0,
      )
      .map { case (balance, reserved) => (balance.getOrElse(0L), reserved) }
      .attemptT
      .leftMap(TeaDbTrafficStore.classifyFailure)
  }

  override def lookupCorrelation(key: CorrelationKey)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[SubmissionCorrelation]] =
    storage
      .queryWithStatementTimeout(
        lookupCorrelationDBIO(key),
        databaseQueryTimeout,
        "lookup_correlation",
        maxRetries = 0,
      )
      .attemptT
      .leftMap(TeaDbTrafficStore.classifyFailure)

  private def lookupCorrelationDBIO(key: CorrelationKey) = {
    val changeIdHash = key.changeIdHash.toHexString
    sql"""select account_id, timestamp, reserved_cost, expires_at, registration_id
          from par_traffic_enforcement_correlations
          where change_id_hash = $changeIdHash and submission_id = ${key.submissionId}"""
      .as[
        (
            Option[AccountId],
            CantonTimestamp,
            NonNegativeLong,
            Option[CantonTimestamp],
            UUID,
        )
      ]
      .map(_.headOption.map {
        case (accountId, insertedAt, reservedCost, expiresAt, registrationId) =>
          // Rows from before reservations have no expiry, so we read them as expired at insert.
          val reservation = SendReservation(reservedCost, expiresAt.getOrElse(insertedAt))
          SubmissionCorrelation(
            key,
            CorrelationAccount.fromOption(accountId, reservation),
            insertedAt,
            registrationId,
          )
      })
  }

  override def deleteCorrelation(key: CorrelationKey, registrationId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    singleAttemptUpdate(
      withStatementTimeout(deleteCorrelationDBIO(key, registrationId)),
      "delete_correlation",
    ).map(_ => ())

  // Match the registration id so we don't delete a retry's row with the same key.
  private[db] def deleteCorrelationDBIO(key: CorrelationKey, registrationId: UUID) = {
    val changeIdHash = key.changeIdHash.toHexString
    sqlu"""delete from par_traffic_enforcement_correlations
            where change_id_hash = $changeIdHash and submission_id = ${key.submissionId}
              and registration_id = $registrationId"""
  }

  /** Returns `None` without writing if the completion is at or below the stored last applied
    * offset. Not transactional on its own, so the projection calls it in the transaction that
    * stores the offset.
    *
    * We need the offset check because the projection might replay an already charged completion
    * after a restart if the projection offset wasn't saved yet. The original correlation is gone,
    * so if the client retried the command in the meantime, the replay could use the retry's
    * correlation instead. That would leave the retry's completion uncharged, giving us both a
    * charged and an uncharged result even though the command was charged correctly.
    */
  private[db] def applyCompletionDBIO(
      event: ProjectionEvent.Completion,
      projectionId: String,
      eventSource: EventSource,
      policy: CompletionAccountingPolicy,
  )(implicit
      traceContext: TraceContext
  ): DBIOAction[Option[CompletionDecision], NoStream, Effect.Write & Effect.Read] = {
    val stateKey = TeaDbTrafficStore.LastCompletionOffsetKey
    for {
      lastApplied <- readStateDBIO(stateKey)(_.toLongOption)
      result <-
        if (lastApplied.exists(_ >= event.offset)) DBIO.successful(None)
        else
          for {
            correlation <- lookupCorrelationDBIO(event.record.correlationKey)
            decision = CompletionAccounting.decide(event, correlation, policy)
            _ <- decision match {
              case CompletionDecision.Debit(delta) =>
                persistProjectedDeltaDBIO(
                  delta,
                  event.debitEventId(projectionId),
                  eventSource,
                  event.timestamp,
                )
              case CompletionDecision.RecordUncharged(completion) =>
                insertUnchargedDBIO(completion).map(_ => ())
              case CompletionDecision.NoEvent => DBIO.unit
            }
            _ <- DBIO.sequenceOption(
              correlation
                .filter(CompletionAccounting.removesCorrelation(event, _))
                .map(c => deleteCorrelationDBIO(c.key, c.registrationId))
            )
            _ <- upsertStateDBIO(stateKey, event.offset.toString)
          } yield Some(decision)
    } yield result
  }

  private def readStateDBIO[A](name: String)(
      parse: String => Option[A]
  ): DBIOAction[Option[A], NoStream, Effect.Read] =
    sql"select state_value from par_traffic_enforcement_state where name = $name"
      .as[String](GetResult(_.nextString()))
      .headOption
      .flatMap {
        case None => DBIO.successful(None)
        case Some(value) =>
          parse(value) match {
            case Some(parsed) => DBIO.successful(Some(parsed))
            case None =>
              DBIO.failed(
                new DbDeserializationException(
                  s"Invalid value '$value' for traffic enforcement state '$name'"
                )
              )
          }
      }

  private def upsertStateDBIO(name: String, value: String) =
    storage.profile match {
      case _: Profile.Postgres =>
        sqlu"""insert into par_traffic_enforcement_state (name, state_value)
               values ($name, $value)
               on conflict (name) do update set state_value = excluded.state_value"""
      case _: Profile.H2 =>
        sqlu"""merge into par_traffic_enforcement_state t
               using (values ($name, $value)) as v(name, state_value)
               on t.name = v.name
               when matched then
                 update set state_value = v.state_value
               when not matched then
                 insert (name, state_value) values (v.name, v.state_value)"""
    }

  private def insertUnchargedDBIO(completion: UnchargedCompletion) = {
    val changeIdHash = completion.changeIdHash.toHexString
    storage.profile match {
      case _: Profile.Postgres =>
        sqlu"""insert into par_traffic_enforcement_uncharged_completions
               (completion_offset, change_id_hash, submission_id, paid_traffic_cost, reason, act_as_category, timestamp)
               values (${completion.offset}, $changeIdHash, ${completion.submissionId}, ${completion.paidTrafficCost},
                 ${completion.reason}, ${completion.actAsCategory}, ${completion.timestamp})
               on conflict (completion_offset) do nothing"""
      case _: Profile.H2 =>
        sqlu"""merge into par_traffic_enforcement_uncharged_completions t
               using (values (${completion.offset}, $changeIdHash, ${completion.submissionId}, ${completion.paidTrafficCost},
                 ${completion.reason}, ${completion.actAsCategory}, ${completion.timestamp}))
                 as v(completion_offset, change_id_hash, submission_id, paid_traffic_cost, reason, act_as_category, timestamp)
               on t.completion_offset = v.completion_offset
               when not matched then
                 insert (completion_offset, change_id_hash, submission_id, paid_traffic_cost, reason, act_as_category, timestamp)
                 values (v.completion_offset, v.change_id_hash, v.submission_id, v.paid_traffic_cost, v.reason, v.act_as_category, v.timestamp)"""
    }
  }

  override def getUnchargedCompletions(fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[UnchargedCompletion]] =
    storage.query(
      sql"""select completion_offset, change_id_hash, submission_id, paid_traffic_cost, reason, act_as_category, timestamp
            from par_traffic_enforcement_uncharged_completions
            where timestamp >= $fromInclusive order by completion_offset"""
        .as[UnchargedCompletion],
      "get_uncharged_completions",
    )

  override def persistTrafficDelta(
      accountId: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]] = {
    val classify = TeaDbTrafficStore.classifyPersistFailure(accountId, trafficDelta)
    storage
      .queryAndUpdate(
        persistDeltaDBIO(
          accountId,
          eventId,
          eventSource,
          trafficDelta,
          timestamp = timestamp,
        ).transactionally,
        "persist traffic delta",
        // Single attempt per call: the RPC client retries within its own deadline, reusing the
        // same deduplication id.
        maxRetries = 0,
      )
      .attemptT
      .leftMap(classify)
  }

  private def insertEventDBIO(
      accountId: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  ): DBIOAction[Option[Long], NoStream, Effect.Write & Effect.Read] =
    storage.profile match {
      case _: Profile.Postgres =>
        for {
          insertedRows <- sql"""insert into par_traffic_enforcement_event
                 (account_id, event_id, event_source, event_type, amount, timestamp) values ($accountId, $eventId, $eventSource, ${trafficDelta.eventType}, ${trafficDelta.value}, $timestamp)
                 on conflict (event_source, event_id) do nothing
                 returning sequence_nb""".as[Long]
          singleEvent <- insertedRows.toList match {
            case Nil => DBIO.successful(None)
            case singleton :: Nil => DBIO.successful(Some(singleton))
            case moreThanOne =>
              DBIO.failed(
                new RuntimeException(s"Inserted $moreThanOne row in the traffic event table")
              )
          }
        } yield singleEvent
      // H2 doesn't handle on conflict do nothing so use the merge into syntax and then fetch the event to retrieve
      // the generated sequencer_nb
      case _: Profile.H2 =>
        for {
          insertedRows <- sqlu"""
            merge into par_traffic_enforcement_event t
            using (values ($accountId, $eventId, $eventSource, ${trafficDelta.eventType}, ${trafficDelta.value}, $timestamp)) as v(account_id, event_id, event_source, event_type, amount, timestamp)
            on t.event_source = v.event_source and t.event_id = v.event_id
            when not matched then
              insert (event_id, event_source, event_type, account_id, amount, timestamp)
              values (v.event_id, v.event_source, v.event_type, v.account_id, v.amount, v.timestamp)
            when matched and 1 = 0 then -- This ensures it NEVER updates existing rows
              update set t.event_id = v.event_id
          """
          event <-
            if (insertedRows == 0) DBIO.successful(None)
            else if (insertedRows == 1) {
              sql"""
                    select sequence_nb
                    from par_traffic_enforcement_event
                    where event_source = $eventSource and event_id = $eventId
                  """.as[Long].map(_.headOption)
            } else
              DBIO.failed(
                new RuntimeException("Inserted more than one row in the traffic event table")
              )
        } yield event
    }

  private def updateBalanceDBIO(
      accountId: AccountId,
      trafficDelta: TrafficDelta,
      sequenceNb: Long,
      timestamp: CantonTimestamp,
  ) = {
    val (debitUpdate, creditUpdate) = trafficDelta.debitAndCreditDeltas

    // Read the resulting totals as raw Longs: after applying the delta they may transiently be
    // negative, which we must detect and reject rather than let the NonNegativeLong conversion throw.
    val updatedBalance = storage.profile match {
      // We update the balance by trying an insert
      // then on conflict we update the total debit / credit values by adding the inserted delta with the existing one.
      // Timestamp is updated as greatest of existing + inserted
      case _: Profile.Postgres =>
        sql"""insert into par_traffic_enforcement_balance
               (account_id, event_sequence_nb, total_debits, total_credits, updated_at) values($accountId, $sequenceNb, $debitUpdate, $creditUpdate, $timestamp)
               on conflict (account_id) do update set
                  event_sequence_nb = excluded.event_sequence_nb,
                  total_debits = par_traffic_enforcement_balance.total_debits + excluded.total_debits,
                  total_credits = par_traffic_enforcement_balance.total_credits + excluded.total_credits,
                  updated_at = greatest(excluded.updated_at, par_traffic_enforcement_balance.updated_at)
               returning account_id, total_debits, total_credits, updated_at"""
          .as[(AccountId, Long, Long, CantonTimestamp)]
          .map(_.headOption)
      case _: Profile.H2 =>
        for {
          _ <- sqlu"""
              merge into par_traffic_enforcement_balance t
              using (values ($accountId, $sequenceNb, $debitUpdate, $creditUpdate, $timestamp)) as v(account_id, event_sequence_nb, debit_amt, credit_amt, updated_at)
              on t.account_id = v.account_id
              when matched then
                update set
                  event_sequence_nb = v.event_sequence_nb,
                  total_debits = t.total_debits + v.debit_amt,
                  total_credits = t.total_credits + v.credit_amt,
                  updated_at = greatest(v.updated_at, t.updated_at)
              when not matched then
                insert (account_id, event_sequence_nb, total_debits, total_credits, updated_at)
                values (v.account_id, v.event_sequence_nb, v.debit_amt, v.credit_amt, v.updated_at)
      """
          balance <- getRawBalanceDBIO(accountId)
        } yield balance
    }

    // Reject the update if applying the delta would drive either running total below zero.
    // Failing here rolls back the enclosing transaction (including the inserted event).
    updatedBalance.flatMap {
      case Some((account, totalDebits, totalCredits, updatedAt)) =>
        (NonNegativeLong.create(totalDebits), NonNegativeLong.create(totalCredits)) match {
          case (Right(debits), Right(credits)) =>
            DBIO.successful(Some(AccountState(account, debits, credits, updatedAt)))
          case _ =>
            DBIO.failed(new TrafficUpdateOutOfBoundException)
        }
      case None => DBIO.successful(None)
    }
  }

  private[db] def persistDeltaDBIO(
      accountId: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  ): DBIOAction[Option[AccountState], NoStream, Effect.Write & Effect.Read] =
    for {
      // Start by inserting the event in the event table
      // Deduplicate using the event id, this will tell us whether we need to update the balance table
      insertedEvent <- insertEventDBIO(
        accountId,
        eventId,
        eventSource,
        trafficDelta,
        timestamp,
      )
      balanceUpdate <-
        // If the event was inserted (not a duplicate), update the balance table
        insertedEvent match {
          case Some(sequenceNb) =>
            updateBalanceDBIO(
              accountId,
              trafficDelta,
              sequenceNb,
              timestamp,
            )
          case None => getBalanceDBIO(accountId)
        }
    } yield balanceUpdate

  /** The projection's write, which classifies failures the same way as `persistTrafficDelta`. */
  private[db] def persistProjectedDeltaDBIO(
      accountDelta: AccountDelta,
      eventId: EventId,
      eventSource: EventSource,
      timestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): DBIOAction[Unit, NoStream, Effect.Write & Effect.Read] = {
    val classify =
      TeaDbTrafficStore.classifyPersistFailure(accountDelta.account, accountDelta.delta)
    persistDeltaDBIO(
      accountDelta.account,
      eventId,
      eventSource,
      accountDelta.delta,
      timestamp,
    ).asTry
      .flatMap {
        case Success(_) => DBIO.unit
        // TODO(#35342): decide the failure policy for a rejected delta. Failing stalls the
        //  projection, skipping the event drops the delta and needs a different transaction shape,
        //  since the event row inserted above has to roll back while the offset bump commits.
        case Failure(ex) => DBIO.failed(classify(ex).asGrpcError)
      }
  }

  override def getBalance(accountId: AccountId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]] =
    getBalanceAttempt(accountId).attemptT.leftMap(TeaDbTrafficStore.classifyFailure)

  /** Only one attempt per call (`maxRetries = 0`); retries are left to the RPC client, not the
    * store.
    */
  private def getBalanceAttempt(
      accountId: AccountId
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Option[AccountState]] =
    storage.queryWithStatementTimeout(
      getBalanceDBIO(accountId),
      databaseQueryTimeout,
      "get_traffic_balance",
      maxRetries = 0,
    )

  private def getBalanceDBIO(accountId: AccountId) =
    sql"select account_id, total_debits, total_credits, updated_at from par_traffic_enforcement_balance where account_id = $accountId"
      .as[AccountState]
      .map(_.headOption)

  override def listBalances(
      accountIdPrefix: Option[String],
      afterExclusive: Option[AccountId],
      limit: Int,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Seq[AccountState]] = {
    val after = afterExclusive.fold("")(_.unwrap)
    val pattern = TeaDbTrafficStore.likePrefixPattern(accountIdPrefix.getOrElse(""))

    val query = sql"""select account_id, total_debits, total_credits, updated_at
              from par_traffic_enforcement_balance
              where account_id like $pattern escape '!' and account_id > $after
              order by account_id limit $limit"""

    storage
      .queryWithStatementTimeout(
        query.as[AccountState].map(states => states: Seq[AccountState]),
        databaseQueryTimeout,
        "list_traffic_balances",
        maxRetries = 0,
      )
      .attemptT
      .leftMap(TeaDbTrafficStore.classifyFailure)
  }

  /** Reads the balance totals as raw Longs so a transiently negative running total can be detected
    * instead of failing the NonNegativeLong conversion.
    */
  private def getRawBalanceDBIO(accountId: AccountId) =
    sql"select account_id, total_debits, total_credits, updated_at from par_traffic_enforcement_balance where account_id = $accountId"
      .as[(AccountId, Long, Long, CantonTimestamp)]
      .map(_.headOption)

  override def prune(beforeInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, PruneCounts] = {
    val prune = for {
      events <- sqlu"delete from par_traffic_enforcement_event where timestamp <= $beforeInclusive"
      correlations <-
        sqlu"delete from par_traffic_enforcement_correlations where timestamp <= $beforeInclusive"
      unchargedCompletions <-
        sqlu"delete from par_traffic_enforcement_uncharged_completions where timestamp <= $beforeInclusive"
      routingBudgets <-
        sqlu"delete from par_traffic_enforcement_routing_budgets where created_at <= $beforeInclusive"
    } yield PruneCounts(
      events = events,
      correlations = correlations,
      unchargedCompletions = unchargedCompletions,
      routingBudgets = routingBudgets,
    )

    singleAttemptUpdate(prune.transactionally, "prune")
  }

  /** Sends the statement once; the caller retries, like the other request-path operations.
    *
    * We only retry when the HA write pool has no free connection. That fails before any SQL is
    * sent, so the retry can't duplicate a write, as long as the action is a single statement or
    * runs `.transactionally`.
    */
  private def singleAttemptUpdate[A](
      action: DBIOAction[A, NoStream, Effect.All],
      operationName: String,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, A] = {
    implicit val success: retry.Success[A] = retry.Success.always
    // Leave time for one more delay and one more attempt, which can run several statements.
    val stopRetryingAt =
      Deadline.now + accountLookupTimeout.underlying - databaseQueryTimeout.underlying * 3
    retry
      .Backoff(
        logger,
        this,
        maxRetries = TeaDbTrafficStore.NoActiveConnectionMaxRetries,
        initialDelay = 50.milliseconds,
        maxDelay = databaseQueryTimeout.duration,
        operationName = operationName,
      )
      .unlessShutdown(
        storage.queryAndUpdate(action, operationName, maxRetries = 0),
        new TeaDbTrafficStore.NoActiveConnectionRetryPolicy(stopRetryingAt),
      )
      .attemptT
      .leftMap(TeaDbTrafficStore.classifyFailure)
  }

  /** PostgreSQL only; H2 has no transaction-scoped equivalent. */
  private def withStatementTimeout[A](
      action: DBIOAction[A, NoStream, Effect.All]
  ): DBIOAction[A, NoStream, Effect.All] =
    storage.profile match {
      case _: Profile.Postgres =>
        val millis = Math.max(1L, databaseQueryTimeout.underlying.toMillis)
        sql"select set_config('statement_timeout', ${millis.toString}, true)"
          .as[String](GetResult(_.nextString()))
          .andThen(action)
          .transactionally
      case _: Profile.H2 => action
    }

  override def getEvents(accountId: AccountId, fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[DeltaEvent]] =
    storage.query(
      sql"select amount, timestamp, event_type, event_source from par_traffic_enforcement_event where account_id = $accountId and timestamp >= $fromInclusive order by timestamp"
        .as[DeltaEvent],
      "get_events",
    )
}

object TeaDbTrafficStore {

  private val LastCompletionOffsetKey: String = "debit_projection.last_completion_offset"

  private sealed trait RegisterOutcome extends Product with Serializable
  private object RegisterOutcome {
    case object Registered extends RegisterOutcome
    case object Conflict extends RegisterOutcome
    final case class Refused(
        accountId: AccountId,
        refusal: ReservationCheck.Refusal,
    ) extends RegisterOutcome
  }

  private sealed trait BudgetOutcome
  private object BudgetOutcome {
    case object Created extends BudgetOutcome
    final case class Refused(refusal: ReservationCheck.Refusal) extends BudgetOutcome
  }

  private[db] val NoActiveConnectionMaxRetries: Int = 10

  /** LIKE pattern matching IDs that start with `prefix`. Escapes the LIKE wildcards (`%`, `_`) and
    * the escape character itself (`!`), so the query must use `escape '!'`.
    */
  private[db] def likePrefixPattern(prefix: String): String =
    prefix.flatMap {
      case c @ ('!' | '%' | '_') => s"!$c"
      case c => c.toString
    } + "%"

  /** Retries only a write that the HA pool rejected before handing out a connection, and only until
    * `stopRetryingAt`.
    */
  private final class NoActiveConnectionRetryPolicy(stopRetryingAt: Deadline)
      extends ExceptionRetryPolicy {
    override protected def determineExceptionErrorKind(
        exception: Throwable,
        logger: TracedLogger,
    )(implicit tc: TraceContext): ErrorKind = exception match {
      case _: DbLockedConnectionPool.NoActiveConnectionAvailable if stopRetryingAt.hasTimeLeft() =>
        ErrorKind.TransientErrorKind()
      case _ => ErrorKind.FatalErrorKind
    }

    // classifyFailure reports the final error, so the retry loop only logs at DEBUG.
    override def retryLogLevel(e: Throwable): Option[Level] = Some(Level.DEBUG)
  }

  // Rolls back the transaction; `rejection` below converts it to a TrafficUpdateOutOfBound error.
  private[db] final class TrafficUpdateOutOfBoundException
      extends RuntimeException
      with NoStackTrace

  /** The delta cannot be applied: a negative running total detected in Scala, or a numeric overflow
    * reported differently by H2 and Postgres.
    */
  private[db] def rejection(accountId: AccountId, trafficDelta: TrafficDelta)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): PartialFunction[Throwable, TrafficEnforcementError] = {
    case ex if isOutOfBound(ex) =>
      TrafficEnforcementErrors.TrafficUpdateOutOfBound
        .Reject(accountId.toString, trafficDelta.value, trafficDelta.eventType.toString)
  }

  private def isOutOfBound(ex: Throwable): Boolean = ex match {
    case _: TrafficUpdateOutOfBoundException => true
    // Both H2 and Postgres report a bigint overflow as the SQL standard numeric_value_out_of_range.
    case sqlEx: SQLException => sqlEx.getSQLState == PSQLState.NUMERIC_VALUE_OUT_OF_RANGE.getState
    case _ => false
  }

  private[db] def classifyPersistFailure(accountId: AccountId, trafficDelta: TrafficDelta)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): Throwable => TrafficEnforcementError = {
    val reject = rejection(accountId, trafficDelta)
    ex => reject.applyOrElse(ex, classifyFailure(_: Throwable))
  }

  /** `query_canceled` is how PostgreSQL reports our own `statement_timeout` firing, which the
    * generic policy would otherwise call fatal.
    */
  private[db] def classifyFailure(exception: Throwable)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): TrafficEnforcementError =
    exception match {
      case sqlEx: SQLException if sqlEx.getSQLState == PSQLState.QUERY_CANCELED.getState =>
        TrafficEnforcementErrors.TransientFailure.Reject(exception)
      case _ =>
        DbExceptionRetryPolicy.determineExceptionErrorKind(
          exception,
          errorLoggingContext.logger,
        )(errorLoggingContext.traceContext) match {
          case _: ErrorKind.TransientErrorKind =>
            TrafficEnforcementErrors.TransientFailure.Reject(exception)
          case _ =>
            TrafficEnforcementErrors.FatalFailure.Reject(exception)
        }
    }
}
