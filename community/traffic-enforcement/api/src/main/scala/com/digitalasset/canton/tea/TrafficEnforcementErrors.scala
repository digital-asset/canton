// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.tea

import com.digitalasset.base.error.{
  DamlErrorWithDefiniteAnswer,
  ErrorCategory,
  ErrorCode,
  Explanation,
  Resolution,
  RpcError,
}
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.error.CantonError
import com.digitalasset.canton.error.CantonErrorGroups.ParticipantErrorGroup.TrafficEnforcementErrorGroup
import com.digitalasset.canton.logging.ErrorLoggingContext

object TrafficEnforcementErrors extends TrafficEnforcementErrorGroup {

  sealed trait TrafficEnforcementError extends RpcError

  @Explanation(
    "This error occurs if a Ledger API command submission cannot debit from the given local traffic account," +
      " because the account's balance minus the traffic reserved by its submissions in flight doesn't cover the cost."
  )
  @Resolution(
    "Inspect the error details, adapt your Ledger API submission or contact the participant operator for adjusting your account details." +
      " The error metadata contains `account_id`, `balance`, `reserved` and `traffic_cost`, and `credited` if the" +
      " submission credits traffic to its own account."
  )
  object InsufficientBalance
      extends ErrorCode(
        id = "TRAFFIC_ACCOUNT_VALIDATION_FAILED",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(accountId: String, balance: Long, reserved: Long, trafficCost: Long)(
        implicit loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Traffic cost $trafficCost exceeds the available balance " +
            s"${balance - reserved} of account '$accountId' " +
            s"(balance $balance minus $reserved reserved)",
          extraContext = Map(
            "account_id" -> accountId,
            "balance" -> balance,
            "reserved" -> reserved,
            "traffic_cost" -> trafficCost,
          ),
        )
        with TrafficEnforcementError

    /** Like [[Reject]], for a submission whose own transaction credits `credited` to the account,
      * which counted towards the cost but did not cover it.
      */
    final case class RejectWithCredit(
        accountId: String,
        balance: Long,
        reserved: Long,
        trafficCost: Long,
        credited: Long,
    )(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Traffic cost $trafficCost exceeds the available balance " +
            s"${balance - reserved} of account '$accountId' plus the $credited " +
            s"traffic the submission credits to it (balance $balance minus $reserved reserved)",
          extraContext = Map(
            "account_id" -> accountId,
            "balance" -> balance,
            "reserved" -> reserved,
            "traffic_cost" -> trafficCost,
            "credited" -> credited,
          ),
        )
        with TrafficEnforcementError

    final case class EstimateReject(
        accountId: String,
        balance: Long,
        reserved: Long,
        estimatedCost: Long,
    )(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Estimated traffic cost $estimatedCost exceeds the available balance " +
            s"${balance - reserved} of account '$accountId' " +
            s"(balance $balance minus $reserved reserved)",
          extraContext = Map(
            "account_id" -> accountId,
            "balance" -> balance,
            "reserved" -> reserved,
            "traffic_cost" -> estimatedCost,
          ),
        )
        with TrafficEnforcementError

    /** Like [[RejectWithCredit]], but for an estimated cost. */
    final case class EstimateRejectWithCredit(
        accountId: String,
        balance: Long,
        reserved: Long,
        estimatedCost: Long,
        credited: Long,
    )(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Estimated traffic cost $estimatedCost exceeds the available balance " +
            s"${balance - reserved} of account '$accountId' plus the $credited " +
            s"traffic the submission credits to it (balance $balance minus $reserved reserved)",
          extraContext = Map(
            "account_id" -> accountId,
            "balance" -> balance,
            "reserved" -> reserved,
            "traffic_cost" -> estimatedCost,
            "credited" -> credited,
          ),
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "This error occurs if a Ledger API command submission credits enough traffic to its own account" +
      " to cover its traffic cost, but the account's available balance minus the cost would be below" +
      " the configured overdraft limit."
  )
  @Resolution(
    "Raise the account's balance with a top-up paid for by another account, or, if self-funded " +
      "purchases keep hitting the limit, the operator can raise " +
      "traffic-accounting.traffic-enforcement-server.top-up.self-funded-purchases.max-overdraft." +
      " The error metadata contains `account_id`, `balance`, `reserved`, `traffic_cost` and `max_overdraft`."
  )
  object OverdraftLimitExceeded
      extends ErrorCode(
        id = "TRAFFIC_ACCOUNT_OVERDRAFT_LIMIT_EXCEEDED",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(
        accountId: String,
        balance: Long,
        reserved: Long,
        trafficCost: Long,
        maxOverdraft: Long,
    )(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Traffic cost $trafficCost would take the available balance " +
            s"${balance - reserved} of account '$accountId' to " +
            s"${balance - reserved - trafficCost}, below the overdraft limit of " +
            s"${-maxOverdraft} (balance $balance minus $reserved reserved)",
          extraContext = Map(
            "account_id" -> accountId,
            "balance" -> balance,
            "reserved" -> reserved,
            "traffic_cost" -> trafficCost,
            "max_overdraft" -> maxOverdraft,
          ),
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "This error occurs if a Ledger API command submission has more than one actAs party and no" +
      " account_id, and the participant is configured to reject such submissions under traffic" +
      " enforcement."
  )
  @Resolution(
    "Set account_id on the command to choose the traffic account to charge, or submit it with a" +
      " single actAs party."
  )
  object MultiPartySubmissionRejected
      extends ErrorCode(
        id = "TRAFFIC_MULTI_PARTY_SUBMISSION_REJECTED",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(override val cause: String)(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(cause = cause)
        with TrafficEnforcementError
  }

  @Explanation(
    "The participant operator hasn't allowed the selected traffic account to submit to the" +
      " synchronizer needed for the transaction or reassignment."
  )
  @Resolution(
    "Use an account that is allowed to submit to the synchronizer, or ask the participant operator" +
      " to change the account's synchronizer permissions. The error metadata contains `account_id`" +
      " and `synchronizer_id`."
  )
  object AccountSynchronizerPermissionDenied
      extends ErrorCode(
        id = "TRAFFIC_ACCOUNT_SYNCHRONIZER_PERMISSION_DENIED",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(accountId: String, synchronizerId: String)(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause = s"Account '$accountId' may not submit to synchronizer $synchronizerId",
          extraContext = Map("account_id" -> accountId, "synchronizer_id" -> synchronizerId),
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "The selected traffic account isn't allowed to use a synchronizer, and the participant couldn't" +
      " read that synchronizer's topology to check whether traffic control is enabled there. The" +
      " participant only allows such a submission when traffic control is off, so it rejected the" +
      " submission."
  )
  @Resolution(
    "Contact the participant operator. The participant log contains the cause."
  )
  object TrafficControlLookupFailed
      extends ErrorCode(
        id = "TRAFFIC_CONTROL_LOOKUP_FAILED",
        ErrorCategory.SystemInternalAssumptionViolated,
      ) {
    final case class Reject(synchronizerId: String, reason: String, failure: Option[Throwable])(
        implicit loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause =
            s"Couldn't check whether traffic control is enabled on synchronizer $synchronizerId: $reason",
          throwableO = failure,
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "Before sending a submission that needs reassignments, the participant estimates the traffic cost" +
      " of the whole submission to check the account's balance. This error occurs if that estimate failed."
  )
  @Resolution(
    "Check the reason in the error message. Resubmit once the cause is fixed, for example after the" +
      " participant reconnects to the synchronizer. Contact the participant operator if it keeps" +
      " failing."
  )
  object CostEstimationFailed
      extends ErrorCode(
        id = "TRAFFIC_COST_ESTIMATION_FAILED",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(reason: String)(implicit
        loggingContext: ErrorLoggingContext
    ) extends DamlErrorWithDefiniteAnswer(
          cause =
            s"The participant couldn't estimate the traffic cost of the submission and its reassignments: $reason"
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "This error indicates that a traffic delta could not be applied, as it would overflow the current credit balance."
  )
  @Resolution(
    "Use a lower (absolute) delta value." +
      " The error metadata contains `account_id`, `traffic_delta` and `delta_type`."
  )
  object TrafficUpdateOutOfBound
      extends ErrorCode(
        id = "TRAFFIC_UPDATE_OUT_OF_BOUND",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    // Primitives because their types live in the TEA module, which this module doesn't depend on.
    final case class Reject(accountId: String, trafficDelta: Long, deltaType: String)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause =
            s"The traffic delta $trafficDelta ($deltaType) cannot be applied to the current balance of $accountId without a running total going out of bounds."
        )
        with TrafficEnforcementError {
      override def context: Map[String, String] = Map(
        "account_id" -> accountId,
        "traffic_delta" -> trafficDelta.toString,
        "delta_type" -> deltaType,
      )
    }
  }

  @Explanation(
    "This error indicates that a credit was published on the ledger through PublishCredit, but" +
      " its traffic was not credited because its arguments or acting parties do not match what" +
      " TEA expects."
  )
  @Resolution(
    "Check that the TEA version matches the deployed traffic credit Daml model and verify the credit's" +
      " validity before crediting the affected account through the TEA API. The error metadata" +
      " contains `update_id` and `offset`."
  )
  object TopUpNotCredited
      extends ErrorCode(
        id = "TRAFFIC_TOP_UP_NOT_CREDITED",
        ErrorCategory.SystemInternalAssumptionViolated,
      ) {
    final case class Reject(updateId: String, offset: Long, reason: String)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause =
            s"Top-up in transaction $updateId at offset $offset is committed on the ledger but will not be credited: $reason"
        )
        with TrafficEnforcementError {
      override def context: Map[String, String] = Map(
        "update_id" -> updateId,
        "offset" -> offset.toString,
      )
    }
  }

  @Explanation(
    "An earlier submission with the same change id and submission id is still waiting for its completion."
  )
  @Resolution(
    "Retry shortly, use a new command id for a new command, or contact the participant operator" +
      " if the problem continues. The error metadata contains `change_id_hash` and `submission_id`."
  )
  object CorrelationConflict
      extends ErrorCode(
        id = "TRAFFIC_CORRELATION_CONFLICT",
        ErrorCategory.ContentionOnSharedResources,
      ) {
    final case class Reject(changeIdHash: String, submissionId: String)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause =
            "An earlier submission with the same change id and submission id is still waiting for its completion." +
              " Retry shortly, use a new command id for a new command, or contact the participant operator if the problem continues."
        )
        with TrafficEnforcementError {
      override def context: Map[String, String] = Map(
        "change_id_hash" -> changeIdHash,
        "submission_id" -> submissionId,
      )
    }
  }

  @Explanation(
    "This error occurs if a prune request's cutoff is within the minimum pruning window, the same limit" +
      " as ledger pruning: the participant's `init.ledger-api.max-deduplication-duration`."
  )
  @Resolution(
    "Prune at or before `safe_before_or_at`. The retention is the participant's" +
      " `init.ledger-api.max-deduplication-duration`." +
      " The error metadata contains `before_or_at`, `safe_before_or_at` and `minimum_retention`."
  )
  object UnsafeToPrune
      extends ErrorCode(
        id = "TRAFFIC_UNSAFE_TO_PRUNE",
        ErrorCategory.InvalidGivenCurrentSystemStateOther,
      ) {
    final case class Reject(
        beforeOrAt: CantonTimestamp,
        safeBeforeOrAt: CantonTimestamp,
        minimumRetention: NonNegativeFiniteDuration,
    )(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause =
            s"Cannot prune at $beforeOrAt, the participant's max deduplication duration of $minimumRetention only allows pruning at or before $safeBeforeOrAt."
        )
        with TrafficEnforcementError {
      override def context: Map[String, String] = Map(
        "before_or_at" -> beforeOrAt.toString,
        "safe_before_or_at" -> safeBeforeOrAt.toString,
        "minimum_retention" -> minimumRetention.toString,
      )
    }
  }

  @Explanation(
    "This error occurs if a traffic account operation failed for a reason expected to be transient," +
      " such as a database timeout, and the request can be retried."
  )
  @Resolution(
    "Retry the request. When retrying an account update, reuse the deduplication id of the original" +
      " request, otherwise the update may be applied a second time. If the problem persists, contact" +
      " the participant operator."
  )
  object TransientFailure
      extends ErrorCode(
        id = "TRAFFIC_TRANSIENT_FAILURE",
        ErrorCategory.TransientServerFailure,
      ) {
    // throwable is attached for the server-side log only; it is never serialized into the gRPC status.
    final case class Reject(throwable: Throwable)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause = "The traffic account operation failed due to a transient failure.",
          throwableO = Some(throwable),
        )
        with TrafficEnforcementError
  }

  @Explanation(
    "This error occurs if a traffic account operation failed for a reason that is not expected to" +
      " resolve on retry."
  )
  @Resolution(
    "Resolution will require operator intervention, and potentially vendor support."
  )
  object FatalFailure
      extends ErrorCode(
        id = "TRAFFIC_FATAL_FAILURE",
        ErrorCategory.SystemInternalAssumptionViolated,
      ) {
    // throwable is attached for the server-side log only; it is never serialized into the gRPC status.
    final case class Reject(throwable: Throwable)(implicit
        val loggingContext: ErrorLoggingContext
    ) extends CantonError.Impl(
          cause = "The traffic account operation failed due to an internal error.",
          throwableO = Some(throwable),
        )
        with TrafficEnforcementError
  }

  /** Ids of every error in this module, so the participant can tell if the failure came from TEA or
    * maybe an intermediary. `lazy` to avoid a circular init deadlock.
    */
  lazy val allErrorIds: Set[String] = Set(
    InsufficientBalance.id,
    MultiPartySubmissionRejected.id,
    AccountSynchronizerPermissionDenied.id,
    TrafficControlLookupFailed.id,
    CostEstimationFailed.id,
    TrafficUpdateOutOfBound.id,
    TopUpNotCredited.id,
    CorrelationConflict.id,
    UnsafeToPrune.id,
    TransientFailure.id,
    FatalFailure.id,
    OverdraftLimitExceeded.id,
  )
}
