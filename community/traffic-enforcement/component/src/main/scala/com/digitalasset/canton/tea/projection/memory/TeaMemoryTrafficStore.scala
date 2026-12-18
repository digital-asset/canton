// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection.memory

import cats.data.EitherT
import cats.implicits.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficEnforcementError
import com.digitalasset.canton.tea.projection.*
import com.digitalasset.canton.tea.projection.memory.TeaMemoryTrafficStore.{
  BalanceKey,
  EventKey,
  RoutingBudget,
  TrafficUpdateOutOfBoundException,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.Mutex

import java.util.UUID
import scala.collection.immutable.VectorMap
import scala.concurrent.{ExecutionContext, Future}

object TeaMemoryTrafficStore {
  private final case class EventKey(eventSource: EventSource, eventId: EventId)
  private final case class BalanceKey(accountId: AccountId)
  private final case class RoutingBudget(
      accountId: AccountId,
      remaining: Long,
      createdAt: CantonTimestamp,
      expiresAt: CantonTimestamp,
  )

  /** Internal signal raised when applying a delta would drive a running total below zero. It is
    * caught and mapped to a
    * [[com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficUpdateOutOfBound]] error.
    */
  private final class TrafficUpdateOutOfBoundException
      extends RuntimeException
      with scala.util.control.NoStackTrace

  /** Classifies the failures that mean "this delta cannot be applied", mirroring
    * [[com.digitalasset.canton.tea.projection.db.TeaDbTrafficStore.rejection]] for the DB backends.
    */
  private[memory] def rejection(accountId: AccountId, trafficDelta: TrafficDelta)(implicit
      errorLoggingContext: ErrorLoggingContext
  ): PartialFunction[Throwable, TrafficEnforcementError] = {
    case _: ArithmeticException | _: TrafficUpdateOutOfBoundException =>
      TrafficEnforcementErrors.TrafficUpdateOutOfBound
        .Reject(accountId.toString, trafficDelta.value, trafficDelta.eventType.toString)
  }
}

class TeaMemoryTrafficStore(override val loggerFactory: NamedLoggerFactory)(implicit
    ec: ExecutionContext
) extends TeaTrafficStore
    with NamedLogging {

  private val lock = new Mutex()
  private val balances =
    scala.collection.mutable.SortedMap.empty[BalanceKey, AccountState](Ordering.by(_.accountId))
  // Mapping Account -> Map[EventKey -> Event]
  // use a VectorMap to maintain insertion order
  private val events =
    scala.collection.mutable.Map.empty[AccountId, VectorMap[EventKey, DeltaEvent]]
  // Deduplication is global on (event_source, event_id), independent of the account, so we track
  // the set of keys seen across all accounts.
  private val seenKeys = scala.collection.mutable.Set.empty[EventKey]
  private val correlations =
    scala.collection.mutable.Map.empty[CorrelationKey, SubmissionCorrelation]
  private val uncharged = scala.collection.mutable.Map.empty[Long, UnchargedCompletion]
  private val budgets = scala.collection.mutable.Map.empty[UUID, RoutingBudget]
  // A memory projection replays completions from the start after a restart.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private var lastAppliedCompletionOffset: Option[Long] = None

  override def registerCorrelation(correlation: SubmissionCorrelation, check: ReservationCheck)(
      implicit traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    EitherT.fromEither[FutureUnlessShutdown](lock.exclusive {
      val stored = correlations.get(correlation.key)
      if (stored.exists(_.registrationId == correlation.registrationId)) Right(())
      else if (stored.isDefined) Left(correlation.key.conflictError)
      else {
        val refused = (check, correlation.account) match {
          case (
                checked: ReservationCheck.Checked,
                CorrelationAccount.Account(accountId, reservation),
              ) =>
            val balance = balanceLocked(accountId)
            val reserved = reservedLocked(accountId, correlation.insertedAt)
            ReservationCheck
              .refusal(
                check = checked,
                balance = balance,
                reserved = reserved,
                cost = reservation.cost,
              )
              .map(_.toError(accountId))
          case _ => None
        }
        refused match {
          case Some(error) => Left(error)
          case None =>
            correlations.update(correlation.key, correlation)
            (check, correlation.account) match {
              case (
                    ReservationCheck.FromBudget(budgetId),
                    CorrelationAccount.Account(accountId, reservation),
                  ) =>
                budgets
                  .get(budgetId)
                  .filter(budget =>
                    budget.accountId == accountId && budget.expiresAt > correlation.insertedAt
                  )
                  .foreach { budget =>
                    val moved = budget.remaining.min(reservation.cost.value)
                    budgets.update(budgetId, budget.copy(remaining = budget.remaining - moved))
                  }
              case _ => ()
            }
            Right(())
        }
      }
    })

  private def balanceLocked(accountId: AccountId): Long =
    balances.get(BalanceKey(accountId)).fold(0L)(_.balance)

  override def createRoutingBudget(
      budgetId: UUID,
      accountId: AccountId,
      amount: NonNegativeLong,
      check: ReservationCheck.Checked,
      createdAt: CantonTimestamp,
      expiresAt: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    EitherT.fromEither[FutureUnlessShutdown](lock.exclusive {
      if (budgets.get(budgetId).exists(_.accountId == accountId)) Right(())
      else
        ReservationCheck.refusal(
          check,
          balanceLocked(accountId),
          reservedLocked(accountId, createdAt),
          amount,
        ) match {
          case Some(refusal) => Left(refusal.toEstimateError(accountId))
          case None =>
            budgets
              .getOrElseUpdate(
                budgetId,
                RoutingBudget(accountId, amount.value, createdAt, expiresAt),
              )
              .discard
            Right(())
        }
    })

  override def deleteRoutingBudget(budgetId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    EitherT.rightT(lock.exclusive(budgets.remove(budgetId).discard))

  override def deleteAllRoutingBudgets()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Int] =
    EitherT.rightT(lock.exclusive {
      val deleted = budgets.size
      budgets.clear()
      deleted
    })

  override def reservedAmounts(accounts: Set[AccountId], now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Map[AccountId, NonNegativeLong]] =
    EitherT.rightT(lock.exclusive {
      accounts
        .map(account => account -> NonNegativeLong.tryCreate(reservedLocked(account, now)))
        .toMap
    })

  override def balanceAndReserved(accountId: AccountId, now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, (Long, NonNegativeLong)] =
    EitherT.rightT(lock.exclusive {
      (
        balanceLocked(accountId),
        NonNegativeLong.tryCreate(reservedLocked(accountId, now)),
      )
    })

  private def reservedLocked(accountId: AccountId, now: CantonTimestamp): Long = {
    val reservations = correlations.valuesIterator
      .map(_.account)
      .collect {
        case CorrelationAccount.Account(`accountId`, reservation) if reservation.expiresAt > now =>
          reservation.cost.value
      }
    val budgetAmounts = budgets.valuesIterator.collect {
      case budget if budget.accountId == accountId && budget.expiresAt > now =>
        budget.remaining
    }
    (reservations ++ budgetAmounts).sum
  }

  override def lookupCorrelation(key: CorrelationKey)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[SubmissionCorrelation]] =
    EitherT.rightT(lock.exclusive(correlations.get(key)))

  override def deleteCorrelation(key: CorrelationKey, registrationId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit] =
    EitherT.rightT(lock.exclusive {
      if (correlations.get(key).exists(_.registrationId == registrationId))
        correlations.remove(key).discard
    })

  override def getBalance(accountId: AccountId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]] =
    EitherT.rightT(lock.exclusive(balances.get(BalanceKey(accountId))))

  override def listBalances(
      accountIdPrefix: Option[String],
      afterExclusive: Option[AccountId],
      limit: Int,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Seq[AccountState]] =
    EitherT.rightT(lock.exclusive {
      balances.view
        .filter { case (BalanceKey(accountId), _) =>
          accountIdPrefix.forall(accountId.unwrap.startsWith) &&
          afterExclusive.forall(after => accountId.unwrap > after.unwrap)
        }
        .values
        .take(limit)
        .toSeq
    })

  override def persistTrafficDelta(
      accountId: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]] =
    EitherT(
      persistDeltaInternal(
        accountId,
        eventId,
        eventSource,
        trafficDelta,
        timestamp = timestamp,
      )
        .map(Either.right[TrafficEnforcementError, Option[AccountState]])
        .recover { case ex =>
          // The in-memory map can't have transient failures, so anything that's not a business rejection is fatal.
          Left(
            TeaMemoryTrafficStore
              .rejection(accountId, trafficDelta)
              .applyOrElse(ex, (t: Throwable) => TrafficEnforcementErrors.FatalFailure.Reject(t))
          )
        }
    ).mapK(FutureUnlessShutdown.outcomeK)

  private[memory] def persistDeltaInternal(
      account: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  ): Future[Option[AccountState]] = Future {
    lock.exclusive {
      persistDeltaLocked(account, eventId, eventSource, trafficDelta, timestamp)
    }
  }

  private[tea] def applyCompletion(
      event: ProjectionEvent.Completion,
      projectionId: String,
      eventSource: EventSource,
      policy: CompletionAccountingPolicy,
  )(implicit traceContext: TraceContext): Future[Option[CompletionDecision]] = Future {
    lock.exclusive {
      if (lastAppliedCompletionOffset.exists(_ >= event.offset)) None
      else {
        val correlation = correlations.get(event.record.correlationKey)
        val decision = CompletionAccounting.decide(event, correlation, policy)
        decision match {
          case CompletionDecision.Debit(delta) =>
            val reject = TeaMemoryTrafficStore.rejection(delta.account, delta.delta)
            try
              persistDeltaLocked(
                delta.account,
                event.debitEventId(projectionId),
                eventSource,
                delta.delta,
                event.timestamp,
              ).discard
            catch reject.andThen(err => throw err.asGrpcError)
          case CompletionDecision.RecordUncharged(completion) =>
            uncharged.getOrElseUpdate(completion.offset, completion).discard
          case CompletionDecision.NoEvent => ()
        }
        correlation
          .filter(CompletionAccounting.removesCorrelation(event, _))
          .foreach(c => correlations.remove(c.key).discard)
        lastAppliedCompletionOffset = Some(event.offset)
        Some(decision)
      }
    }
  }

  private def persistDeltaLocked(
      account: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  ): Option[AccountState] = {
    val deltaEvent = DeltaEvent(trafficDelta, timestamp, eventSource)
    val key = EventKey(deltaEvent.eventSource, eventId)
    val balanceKey = BalanceKey(account)

    // Deduplication is global on (event_source, event_id): if the key was already seen for any
    // account, this is a duplicate and must be a no-op.
    val eventPersisted = !seenKeys.contains(key)

    if (eventPersisted) {
      val (debitUpdate, creditUpdate) = trafficDelta.debitAndCreditDeltas

      // Compute the resulting totals as raw Longs: they may transiently be negative (or overflow),
      // which we detect and reject rather than let the NonNegativeLong conversion throw.
      val (newTotalDebits, newTotalCredits, newUpdatedAt) = balances.get(balanceKey) match {
        case None =>
          (debitUpdate, creditUpdate, deltaEvent.timestamp)
        case Some(state) =>
          (
            Math.addExact(state.totalDebits.value, debitUpdate),
            Math.addExact(state.totalCredits.value, creditUpdate),
            deltaEvent.timestamp.max(state.updatedAt),
          )
      }

      // Reject the update if applying the delta would drive either running total below zero.
      // Validate before mutating so the in-memory state is left untouched on failure.
      val newState =
        (NonNegativeLong.create(newTotalDebits), NonNegativeLong.create(newTotalCredits)) match {
          case (Right(debits), Right(credits)) =>
            AccountState(account, debits, credits, newUpdatedAt)
          case _ =>
            throw new TrafficUpdateOutOfBoundException
        }

      seenKeys.add(key).discard
      events
        .updateWith(account) {
          case None => Some(VectorMap(key -> deltaEvent))
          case Some(existingEvents) => Some(existingEvents.updated(key, deltaEvent))
        }
        .discard
      balances.update(balanceKey, newState)
      Some(newState)
    } else {
      balances.get(balanceKey)
    }
  }

  override def prune(beforeInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, PruneCounts] =
    EitherT {
      val prunedCounts = lock.exclusive {
        val prunedEvents = events.foldLeft(0) { case (count, (accountId, accountEvents)) =>
          val (toPrune, toKeep) = accountEvents.partition { case (_, event) =>
            event.timestamp <= beforeInclusive
          }
          events.update(accountId, toKeep)
          count + toPrune.size
        }
        val correlationsBefore = correlations.size
        correlations.filterInPlace { case (_, correlation) =>
          correlation.insertedAt > beforeInclusive
        }.discard
        val unchargedBefore = uncharged.size
        uncharged.filterInPlace { case (_, completion) =>
          completion.timestamp > beforeInclusive
        }.discard
        val budgetsBefore = budgets.size
        budgets.filterInPlace { case (_, budget) => budget.createdAt > beforeInclusive }.discard
        PruneCounts(
          events = prunedEvents,
          correlations = correlationsBefore - correlations.size,
          unchargedCompletions = unchargedBefore - uncharged.size,
          routingBudgets = budgetsBefore - budgets.size,
        )
      }
      FutureUnlessShutdown.pure[Either[TrafficEnforcementError, PruneCounts]](Right(prunedCounts))
    }

  override def getEvents(accountId: AccountId, fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[DeltaEvent]] = FutureUnlessShutdown.pure {
    events
      .get(accountId)
      .toList
      .flatMap(_.values)
      .sortBy(_.timestamp)
      .dropWhile(_.timestamp.isBefore(fromInclusive))
  }

  override def getUnchargedCompletions(fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[UnchargedCompletion]] = FutureUnlessShutdown.pure {
    lock.exclusive {
      uncharged.values.filter(_.timestamp >= fromInclusive).toSeq.sortBy(_.offset)
    }
  }
}
