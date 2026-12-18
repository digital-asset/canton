// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import com.digitalasset.canton.LfPartyId

final case class CompletionAccountingPolicy(
    debitRejectedCompletions: Boolean,
    adminParty: LfPartyId,
)

sealed trait CompletionDecision extends Product with Serializable

object CompletionDecision {
  final case class Debit(delta: AccountDelta) extends CompletionDecision
  final case class RecordUncharged(completion: UnchargedCompletion) extends CompletionDecision
  case object NoEvent extends CompletionDecision
}

object CompletionAccounting {

  /** Decides how to account for a completion using its stored correlation. */
  def decide(
      event: ProjectionEvent.Completion,
      correlation: Option[SubmissionCorrelation],
      policy: CompletionAccountingPolicy,
  ): CompletionDecision = {
    val record = event.record
    def uncharged(reason: UnchargedReason) = CompletionDecision.RecordUncharged(
      UnchargedCompletion(
        offset = event.offset,
        changeIdHash = record.correlationKey.changeIdHash,
        submissionId = record.submissionId,
        paidTrafficCost = record.paidTrafficCost,
        reason = reason,
        actAsCategory = record.actAsCategory(policy.adminParty),
        timestamp = event.timestamp,
      )
    )

    if (record.paidTrafficCost.value == 0L) CompletionDecision.NoEvent
    else
      correlation.map(_.account) match {
        case None => uncharged(UnchargedReason.MissingCorrelation)
        case Some(CorrelationAccount.NoAccountSelected) =>
          uncharged(UnchargedReason.NoAccountSelected)
        case Some(CorrelationAccount.Account(accountId, _))
            if record.accepted || policy.debitRejectedCompletions =>
          CompletionDecision.Debit(
            AccountDelta(accountId, TrafficDelta.debitBalanceDelta(record.paidTrafficCost.value))
          )
        case Some(CorrelationAccount.Account(_, _)) =>
          uncharged(UnchargedReason.RejectedCompletionChargingDisabled)
      }
  }

  /** Whether the projection deletes the correlation found for this completion.
    *
    * The participant releases undelivered sends right away so projection lag doesn't hold the
    * user's balance. A client can then retry with the same change id and submission id before the
    * projection reads the zero-cost rejection. The lookup finds the retry's row, and deleting it
    * would leave the retry uncharged.
    *
    * We keep the row if the completion costs 0 and its record time is before the row's max
    * sequencing time. This holds for a retry, but not for the original send's timeout rejection. If
    * the release fails, the row blocks the submission id until pruning.
    *
    * No-account markers have no max sequencing time, so a stale rejection can delete a retry's
    * marker. This only turns a skipped completion into a missing correlation.
    */
  def removesCorrelation(
      event: ProjectionEvent.Completion,
      correlation: SubmissionCorrelation,
  ): Boolean =
    event.record.paidTrafficCost.value > 0L || (correlation.account match {
      case CorrelationAccount.Account(_, reservation) =>
        // An overflow is past every representable expiry.
        event.timestamp.safeAdd(SendReservation.margin).forall(_ >= reservation.expiresAt)
      case CorrelationAccount.NoAccountSelected => true
    })
}
