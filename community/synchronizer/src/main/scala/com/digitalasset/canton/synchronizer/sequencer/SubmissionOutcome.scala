// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer

import cats.implicits.showInterpolator
import cats.syntax.eq.*
import com.digitalasset.base.error.ErrorCategory
import com.digitalasset.base.error.ErrorCategory.UnredactedSecurityAlert
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.sequencing.protocol.{
  AggregationId,
  Batch,
  ClosedEnvelope,
  MemberRecipient,
  MemberRecipientOrBroadcast,
  SequencerDeliverError,
  SubmissionRequest,
}
import com.digitalasset.canton.sequencing.traffic.TrafficReceipt
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EqInstances.eqErrorCategory
import com.google.rpc.status.Status

sealed trait SubmissionOutcome {
  def updateTrafficReceipt(trafficReceiptO: Option[TrafficReceipt]): SubmissionOutcome
}
sealed trait DeliverableSubmissionOutcome extends SubmissionOutcome {
  def submission: SubmissionRequest

  def sequencingTime: CantonTimestamp

  def recipients: Set[MemberRecipientOrBroadcast]

  def submissionTraceContext: TraceContext

  def trafficReceiptO: Option[TrafficReceipt]

  override def updateTrafficReceipt(
      trafficReceiptO: Option[TrafficReceipt]
  ): DeliverableSubmissionOutcome

  /** Contains the computed inflight aggregation update result
    *
    * If this submission contained an aggregation rule, then we return here:
    *   - the aggregation id
    *   - the updated inflight aggregation with this request included
    *   - the update applied separately (so it can be stored in a batch update)
    */
  def inFlightAggregation: Option[(AggregationId, InFlightAggregation, InFlightAggregationUpdate)]
}

object SubmissionOutcome {

  /** The submission was successfully sequenced and should be delivered to the specified members.
    * @param submission
    *   The original submission request.
    * @param sequencingTime
    *   The time at which the submission was sequenced.
    * @param recipients
    *   The members to which the submission should be delivered, only needed before group addressing
    *   in DBS is finished.
    * @param batch
    *   The batch of envelopes to be delivered (may include aggregated signatures, prefer this to
    *   submissionRequest.batch).
    */
  final case class Deliver(
      override val submission: SubmissionRequest,
      override val sequencingTime: CantonTimestamp,
      override val recipients: Set[MemberRecipientOrBroadcast],
      batch: Batch[ClosedEnvelope],
      override val submissionTraceContext: TraceContext,
      override val trafficReceiptO: Option[TrafficReceipt],
      override val inFlightAggregation: Option[
        (AggregationId, InFlightAggregation, InFlightAggregationUpdate)
      ],
  ) extends DeliverableSubmissionOutcome {
    override def updateTrafficReceipt(
        trafficReceiptO: Option[TrafficReceipt]
    ): DeliverableSubmissionOutcome = copy(trafficReceiptO = trafficReceiptO)
  }

  /** Receipt, is sent to the sender of an aggregate submission still awaiting more votes. No
    * messages are sent to the recipients.
    * @param submission
    *   The original submission request.
    * @param sequencingTime
    *   The time at which the submission was sequenced.
    * @param submissionTraceContext
    *   The trace context of the submission.
    * @param trafficReceiptO
    *   The traffic receipt, `None` if traffic control is disabled or if the sender is not rate
    *   limited (e.g. Sequencer).
    */
  final case class DeliverReceipt(
      override val submission: SubmissionRequest,
      override val sequencingTime: CantonTimestamp,
      override val submissionTraceContext: TraceContext,
      override val trafficReceiptO: Option[TrafficReceipt],
      override val inFlightAggregation: Option[
        (AggregationId, InFlightAggregation, InFlightAggregationUpdate)
      ],
  ) extends DeliverableSubmissionOutcome {
    override def recipients: Set[MemberRecipientOrBroadcast] =
      Set(MemberRecipient(submission.sender))

    override def updateTrafficReceipt(
        trafficReceiptO: Option[TrafficReceipt]
    ): DeliverableSubmissionOutcome = copy(trafficReceiptO = trafficReceiptO)
  }

  /** The submission was fully discarded, no error is delivered to sender, no messages are sent to
    * the members.
    *
    * Use discard only when no rejection can safely be delivered. Discarded requests are not paid
    * for and therefore pose a risk of DoS attacks. Therefore, they are only used for edge cases but
    * normally, filtered out by the submitting sequencer.
    */
  case object Discard extends SubmissionOutcome {
    override def updateTrafficReceipt(trafficReceiptO: Option[TrafficReceipt]): SubmissionOutcome =
      this
  }

  /** The submission was rejected and an error should be delivered to the sender.
    *
    * @param submission
    *   The original submission request.
    * @param sequencingTime
    *   The time at which the submission was sequenced.
    * @param error
    *   The error status to be delivered to the sender.
    * @param submissionTraceContext
    *   The trace context of the submission.
    * @param trafficReceiptO
    *   The traffic receipt, `None` if traffic control is disabled or if the sender is not rate
    *   limited (e.g. Sequencer).
    */
  final case class Reject(
      override val submission: SubmissionRequest,
      override val sequencingTime: CantonTimestamp,
      error: Status,
      override val submissionTraceContext: TraceContext,
      override val trafficReceiptO: Option[TrafficReceipt],
  ) extends DeliverableSubmissionOutcome {
    override def recipients: Set[MemberRecipientOrBroadcast] =
      Set(MemberRecipient(submission.sender))

    override def updateTrafficReceipt(
        trafficReceiptO: Option[TrafficReceipt]
    ): DeliverableSubmissionOutcome = copy(trafficReceiptO = trafficReceiptO)

    override def inFlightAggregation
        : Option[(AggregationId, InFlightAggregation, InFlightAggregationUpdate)] = None
  }

  object Reject {
    def logAndCreate(
        submission: SubmissionRequest,
        sequencingTime: CantonTimestamp,
        sequencerError: SequencerDeliverError,
        context: Option[String] = None,
        reportError: Boolean = true,
    )(implicit
        loggingContext: ErrorLoggingContext
    ): Reject = {
      if (reportError) {
        def message =
          show"Rejecting submission request ${submission.messageId} from ${submission.sender} with error ${sequencerError.code
              .toMsg(sequencerError.cause, correlationId = None, limit = None)}" + context
            .map(s => s" due to $s")
            .getOrElse("")
        if (
          sequencerError.code.category === ErrorCategory.SecurityAlert || sequencerError.code.category === UnredactedSecurityAlert
        )
          loggingContext.warn(message)
        else loggingContext.debug(message)
      }
      new Reject(
        submission,
        sequencingTime,
        sequencerError.rpcStatusWithoutLoggingContext(),
        loggingContext.traceContext,
        trafficReceiptO = None,
      )
    }
  }

  def prettyString(outcome: SubmissionOutcome): String = outcome match {
    case _: Deliver => "Deliver"
    case _: DeliverReceipt => "DeliverReceipt"
    case Discard => "Discard"
    case reject: Reject => s"Reject(${reject.error.message})"
  }

}
