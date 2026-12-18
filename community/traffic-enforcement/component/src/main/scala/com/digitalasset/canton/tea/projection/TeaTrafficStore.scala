// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import cats.data.EitherT
import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveLong}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.tea.TrafficEnforcementErrors.{
  InsufficientBalance,
  TrafficEnforcementError,
}
import com.digitalasset.canton.tea.projection.ReservationCheck.Refusal.{
  Insufficient,
  InsufficientWithCredit,
  OverdraftLimitExceeded,
}
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}
import com.digitalasset.canton.tracing.TraceContext

import java.util.UUID

final case class PruneCounts(
    events: Int,
    correlations: Int,
    unchargedCompletions: Int,
    routingBudgets: Int,
)

sealed trait ReservationCheck extends Product with Serializable

object ReservationCheck {
  case object Unchecked extends ReservationCheck

  sealed trait Checked extends ReservationCheck

  /** Checks the cost against the available balance atomically with the insert. */
  case object CheckAvailable extends Checked

  /** Like [[CheckAvailable]], but also counts `credited`. The available balance minus the cost must
    * also stay at or above `-maxOverdraft`.
    */
  final case class CheckAvailableWithCredit(credited: PositiveLong, maxOverdraft: NonNegativeLong)
      extends Checked

  final case class FromBudget(budgetId: UUID) extends ReservationCheck

  /** A refused reservation, retaining the inputs used to decide it. */
  final case class Refusal(
      balance: Long,
      reserved: Long,
      cost: NonNegativeLong,
      reason: Refusal.Reason,
  ) {
    def toError(accountId: AccountId)(implicit
        loggingContext: ErrorLoggingContext
    ): TrafficEnforcementError = reason match {
      case Insufficient =>
        InsufficientBalance.Reject(
          accountId = accountId.unwrap,
          balance = balance,
          reserved = reserved,
          trafficCost = cost.value,
        )
      case InsufficientWithCredit(credited) =>
        InsufficientBalance.RejectWithCredit(
          accountId = accountId.unwrap,
          balance = balance,
          reserved = reserved,
          trafficCost = cost.value,
          credited = credited.value,
        )
      case OverdraftLimitExceeded(maxOverdraft) =>
        TrafficEnforcementErrors.OverdraftLimitExceeded.Reject(
          accountId = accountId.unwrap,
          balance = balance,
          reserved = reserved,
          trafficCost = cost.value,
          maxOverdraft = maxOverdraft.value,
        )
    }

    /** Like [[toError]], but for a refused check of an estimated cost. */
    def toEstimateError(accountId: AccountId)(implicit
        loggingContext: ErrorLoggingContext
    ): TrafficEnforcementError = reason match {
      case Insufficient =>
        InsufficientBalance.EstimateReject(accountId.unwrap, balance, reserved, cost.value)
      case InsufficientWithCredit(credited) =>
        InsufficientBalance.EstimateRejectWithCredit(
          accountId = accountId.unwrap,
          balance = balance,
          reserved = reserved,
          estimatedCost = cost.value,
          credited = credited.value,
        )
      case OverdraftLimitExceeded(_) => toError(accountId)
    }
  }

  object Refusal {

    sealed trait Reason extends Product with Serializable

    /** The available balance does not cover the cost. */
    case object Insufficient extends Reason

    /** The available balance, together with what the send credits, does not cover the cost. */
    final case class InsufficientWithCredit(credited: PositiveLong) extends Reason

    /** The credit covers the cost, but the available balance minus the cost is below the limit. */
    final case class OverdraftLimitExceeded(maxOverdraft: NonNegativeLong) extends Reason
  }

  /** Decides a checked reservation of `cost` on an account with `balance` and `reserved` in live
    * reservations and budgets. Computes in `BigInt`, so large credits don't overflow.
    */
  def refusal(
      check: Checked,
      balance: Long,
      reserved: Long,
      cost: NonNegativeLong,
  ): Option[Refusal] = {
    val afterCost = BigInt(balance) - BigInt(reserved) - BigInt(cost.value)
    val reason: Option[Refusal.Reason] = check match {
      case CheckAvailable =>
        Option.when(afterCost < 0)(Refusal.Insufficient)
      case CheckAvailableWithCredit(credited, maxOverdraft) =>
        if (afterCost + BigInt(credited.value) < 0)
          Some(Refusal.InsufficientWithCredit(credited))
        else
          Option.when(afterCost < -BigInt(maxOverdraft.value))(
            Refusal.OverdraftLimitExceeded(maxOverdraft)
          )
    }
    reason.map(Refusal(balance, reserved, cost, _))
  }
}

/** Persistence store for the TEA. Provides methods to update and retrieve traffic for accounts.
  */
trait TeaTrafficStore {

  /** Return the current balance for an account and traffic type
    * @param accountId
    *   account to retrieve
    * @return
    *   optional account state
    */
  def getBalance(accountId: AccountId)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]]

  /** Insert a new event into the event table, and updates the corresponding credit account state.
    * The new total credit will be existing + delta. The total debit stays unchanged. Delta may be a
    * negative value. This means the total credit value may be negative.
    *
    * Note: the account state returned may have a timestamp higher than this timestamp. That's
    * because events can arrive out of order from different sources from different clocks. To avoid
    * the account state timestamp moving back and forth, its timestamp is always kept to the most
    * recent event that updated it.
    *
    * @param accountId
    *   account to update
    * @param timestamp
    *   timestamp of the update. There's no guarantee that the timestamp is strictly higher than
    *   previous entries.
    * @param eventId
    *   eventId uniquely identifying this update
    * @param eventSource
    *   source of the event
    * @return
    *   a `Left` if the delta would push the running total negative or overflow it, otherwise a
    *   `Right` with an optional account state: `None` means the (event_source, event_id) pair was
    *   already seen.
    */
  def persistTrafficDelta(
      accountId: AccountId,
      eventId: EventId,
      eventSource: EventSource,
      trafficDelta: TrafficDelta,
      timestamp: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[AccountState]]

  /** Inserts the correlation, or returns `CorrelationConflict` if the key is already taken, leaving
    * the existing row unchanged. If the existing row has the same registration id, we return
    * success without writing, checking or moving anything, so callers can retry.
    *
    * With `CheckAvailable`, we return `InsufficientBalance` if the account's balance minus its
    * unexpired reservations and budgets doesn't cover the reservation cost. A taken key still
    * returns `CorrelationConflict`, because that send is already registered. Expiry is checked
    * relative to `correlation.insertedAt`, which callers should set to the current time.
    * Correlations without an account skip the balance check.
    *
    * With `CheckAvailableWithCredit`, the credit counts towards the cost, and we return
    * `OverdraftLimitExceeded` if the credit covers the cost but the available balance minus the
    * cost is below `-maxOverdraft`. See [[ReservationCheck.refusal]].
    *
    * With `FromBudget`, we skip the check and move cost out of the budget, if the budget is live
    * and belongs to the correlation's account.
    */
  def registerCorrelation(correlation: SubmissionCorrelation, check: ReservationCheck)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit]

  /** Checks `amount` the same way [[registerCorrelation]] checks a send's cost, but returns
    * estimate errors using [[ReservationCheck.Refusal.toEstimateError]]. A retry with the same
    * budget id and account succeeds without checking again.
    */
  def createRoutingBudget(
      budgetId: UUID,
      accountId: AccountId,
      amount: NonNegativeLong,
      check: ReservationCheck.Checked,
      createdAt: CantonTimestamp,
      expiresAt: CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit]

  /** Releases what's left of the budget. */
  def deleteRoutingBudget(budgetId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit]

  /** Returns the number of budgets deleted. */
  def deleteAllRoutingBudgets()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Int]

  /** Sums the reservations and budgets with `expires_at > now` per account, returning 0 for
    * accounts without any.
    */
  def reservedAmounts(accounts: Set[AccountId], now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Map[AccountId, NonNegativeLong]]

  /** Returns the balance (0 without a balance row) and the reserved sum of `reservedAmounts`, both
    * from one read, so a commit between two reads can't make them inconsistent.
    */
  def balanceAndReserved(accountId: AccountId, now: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, (Long, NonNegativeLong)]

  def lookupCorrelation(key: CorrelationKey)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Option[SubmissionCorrelation]]

  /** Deletes only the row with this registration id, so we never delete a retry's row. */
  def deleteCorrelation(key: CorrelationKey, registrationId: UUID)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Unit]

  /** Prune events, correlations, uncharged completions and routing budgets at the given timestamp
    * in one transaction. This is used to keep the tables from growing indefinitely. This does not
    * affect the account balance.
    *
    * @param beforeInclusive
    *   timestamp to prune before (inclusive)
    * @return
    *   the number of rows pruned per table
    */
  def prune(
      beforeInclusive: CantonTimestamp
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, PruneCounts]

  // Note: only used internally for testing, need to add pagination and / or streaming when exposed
  /** Return events, ordered by timestamp, for an account from the given timestamp forward
    * (inclusive). Note that this might NOT be the order in which events were applied to the
    * balance, as there's no single clock all the event timestamps come from.
    *
    * @param accountId
    *   account to update
    * @param fromInclusive
    *   timestamp to retrieve events from (inclusive)
    * @return
    *   events since fromInclusive for accountId
    */
  def getEvents(accountId: AccountId, fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[DeltaEvent]]

  // Note: only used internally for testing
  /** Return uncharged completions with a timestamp from the given one forward (inclusive), ordered
    * by offset.
    */
  def getUnchargedCompletions(fromInclusive: CantonTimestamp)(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Seq[UnchargedCompletion]]

  /** List accounts and their details ordered by account ID.
    *
    * @param accountIdPrefix
    *   only accounts whose ID starts with this prefix are returned, wildcard if None
    * @param afterExclusive
    *   only accounts with an ID strictly greater (lexicographically) than this one are returned
    * @param limit
    *   maximum number of accounts to return
    */
  def listBalances(
      accountIdPrefix: Option[String],
      afterExclusive: Option[AccountId],
      limit: Int,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, TrafficEnforcementError, Seq[AccountState]]
}
