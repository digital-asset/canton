// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea.projection

import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.protocol.LfHash
import com.digitalasset.canton.tea.TrafficEnforcementErrors.TrafficEnforcementError
import com.digitalasset.canton.tea.{AccountId, TrafficEnforcementErrors}

import java.time.Duration
import java.util.UUID

final case class CorrelationKey(changeIdHash: LfHash, submissionId: String) {
  def conflictError(implicit loggingContext: ErrorLoggingContext): TrafficEnforcementError =
    TrafficEnforcementErrors.CorrelationConflict.Reject(changeIdHash.toHexString, submissionId)
}

sealed trait CorrelationAccount {
  def toOption: Option[AccountId]
}

object CorrelationAccount {
  final case class Account(accountId: AccountId, reservation: SendReservation)
      extends CorrelationAccount {
    override def toOption: Option[AccountId] = Some(accountId)
  }

  case object NoAccountSelected extends CorrelationAccount {
    override def toOption: Option[AccountId] = None
  }

  def fromOption(accountId: Option[AccountId], reservation: SendReservation): CorrelationAccount =
    accountId.fold[CorrelationAccount](NoAccountSelected)(Account(_, reservation))
}

final case class SendReservation(cost: NonNegativeLong, expiresAt: CantonTimestamp)

object SendReservation {
  // The margin covers the time from sequencing to the verdict (up to a minute with default
  // timeouts), clock skew, and the lag until TEA ingests the completion. If that takes longer, we
  // still debit the send, because we keep its correlation until pruning.
  val margin: Duration = Duration.ofMinutes(2)

  def forSend(
      cost: NonNegativeLong,
      maxSequencingTime: CantonTimestamp,
  ): Either[String, SendReservation] =
    maxSequencingTime.safeAdd(margin).map(SendReservation(cost, _))
}

final case class SubmissionCorrelation(
    key: CorrelationKey,
    account: CorrelationAccount,
    insertedAt: CantonTimestamp,
    registrationId: UUID,
)
