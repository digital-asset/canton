// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.metrics

import com.daml.metrics.api.MetricHandle.Gauge.CloseableGauge
import com.daml.metrics.api.MetricHandle.{LabeledMetricsFactory, Meter}
import com.daml.metrics.api.{MetricInfo, MetricName, MetricQualification, MetricsContext}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.synchronizer.metrics.SequencerChannelMetrics.{
  CallSlotState,
  ClosedReason,
  RejectionReason,
}

/** Metrics of the sequencer channel pool.
  *
  * The pool's state is exported through a gauge that reads it only when the metrics are collected,
  * so that tracking it costs nothing on the channel paths.
  */
class SequencerChannelMetrics private[synchronizer] (
    parent: MetricName,
    metricsFactory: LabeledMetricsFactory,
) {
  private implicit val mc: MetricsContext = MetricsContext.Empty

  private val prefix: MetricName = parent :+ "channels"

  val closed: Meter = metricsFactory.meter(
    MetricInfo(
      prefix :+ "closed",
      summary = "Number of sequencer channels removed from the pool",
      description =
        """This metric counts the sequencer channels that the pool has removed since the start of this
          |process. Each channel is counted once, labeled with the reason that removed it:
          |- members-left: the members ended the channel, because a member completed, cancelled or
          |  failed its call, or the first member left before the second joined,
          |- channel-ttl-expired: the channel TTL expired,
          |- token-expired: the token of one of the members expired,
          |- member-disconnected: a member was disconnected, e.g. because its permissions were
          |  revoked, or all members were, because the sequencer became unhealthy,
          |- pool-closed: the pool was closing.
          |Only channels for which the first member sent the channel metadata are counted; pending
          |calls are not, see rejected-calls for those.""",
      qualification = MetricQualification.Traffic,
      labelsWithDescription = Map(
        "reason" -> ClosedReason.all
          .map(_.label)
          .mkString("Why the channel was removed: ", ", ", ".")
      ),
    )
  )

  private def closedContext(reason: ClosedReason): MetricsContext =
    mc.withExtraLabels("reason" -> reason.label)

  private[synchronizer] def markClosed(reason: ClosedReason): Unit =
    closed.mark()(closedContext(reason))

  val rejectedCalls: Meter = metricsFactory.meter(
    MetricInfo(
      prefix :+ "rejected-calls",
      summary = "Number of sequencer channel calls rejected by the pool",
      description = """This metric counts the calls to the sequencer channel service that the pool has
          |rejected, or closed before they became part of a channel, since the start of this
          |process. Each call is counted at most once, labeled with the reason that ended it:
          |- pool-capacity-exhausted: the pool had no free call slot, or the call would have opened
          |  a channel while the pool already held max-active-sequencer-channels channels,
          |- member-channels-exhausted: the member had reached its limit on the channels it can
          |  open (max-active-sequencer-channels-per-member) or on the calls it can hold
          |  (twice that),
          |- permission-denied: the member's token had expired or been revoked, or the member in the
          |  channel metadata did not match the authenticated member,
          |- invalid-request: the first message was not valid channel metadata, or the metadata did not
          |  match the existing channel,
          |- metadata-timeout: the member did not send the channel metadata in time,
          |- pending-connection-closed: the pool closed the call before its metadata was processed,
          |  e.g. because the member was disconnected,
          |- pool-closed: the pool was closing.""",
      qualification = MetricQualification.Errors,
      labelsWithDescription = Map(
        "reason" -> RejectionReason.all
          .map(_.label)
          .mkString("Why the call was rejected: ", ", ", ".")
      ),
    )
  )

  private def rejectedContext(reason: RejectionReason): MetricsContext =
    mc.withExtraLabels("reason" -> reason.label)

  private[synchronizer] def markRejected(reason: RejectionReason): Unit =
    rejectedCalls.mark()(rejectedContext(reason))

  private val callSlotsInfo: MetricInfo = MetricInfo(
    prefix :+ "call-slots",
    summary = "Number of call slots of the sequencer channel pool, by state",
    description = """The pool has 2 * max-active-sequencer-channels call slots, so the states sum
        |up to that. Every call to the sequencer channel service holds one slot until gRPC has
        |ended it. The state says what holds the slot:
        |- free: no call; new calls are rejected when no slot is free,
        |- pending: a call whose member has not sent the channel metadata yet,
        |- waiting: the call of a channel whose second member has not connected yet (one per
        |  channel),
        |- active: a call of a channel to which both members have connected (two per channel),
        |- ending: a call that the sequencer has closed, but that gRPC has not ended yet, because
        |  its member has not yet received the rest of the call or cancelled it. Drops back to 0
        |  quickly while members keep reading; a value that stays above 0 means that members keep
        |  calls open after the sequencer closed them, which uses up the free slots.""",
    qualification = MetricQualification.Saturation,
    labelsWithDescription = Map(
      "state" -> CallSlotState.all
        .map(_.label)
        .mkString("What holds the slots: ", ", ", ".")
    ),
  )

  /** Registers the gauge of the pool's call slots, one series per state. The supplier is called
    * once per state right away, and then whenever the metrics are collected, so it must be cheap
    * and safe to call from any thread.
    *
    * @return
    *   unregisters the gauge; to be closed when the pool closes
    */
  private[synchronizer] def registerCallSlotsGauge(
      numOfCallSlots: CallSlotState => Long
  ): AutoCloseable = {
    val gauges: Seq[CloseableGauge] = CallSlotState.all.map { state =>
      metricsFactory.closeableGaugeWithSupplier(callSlotsInfo, () => numOfCallSlots(state))(
        mc.withExtraLabels("state" -> state.label)
      )
    }
    new AutoCloseable {
      override def close(): Unit = gauges.foreach(_.close())
    }
  }

  // The metrics documentation generation requires all metrics to be registered in the factory.
  // However, the pool gauge is registered by the pool during normal operation. Therefore,
  // we use this environment variable approach to guard against instantiation in production; but
  // register the gauge for the documentation generation, once, as the generator lists every
  // registration.
  if (sys.env.contains("GENERATE_METRICS_FOR_DOCS")) {
    metricsFactory.closeableGaugeWithSupplier(callSlotsInfo, () => 0L).discard
  }
}

object SequencerChannelMetrics {

  /** Why the pool removed a channel; the `reason` label of the closed meter. */
  sealed abstract class ClosedReason(val label: String) extends Product with Serializable

  object ClosedReason {
    case object MembersLeft extends ClosedReason("members-left")
    case object ChannelTtlExpired extends ClosedReason("channel-ttl-expired")
    case object TokenExpired extends ClosedReason("token-expired")
    case object MemberDisconnected extends ClosedReason("member-disconnected")
    case object PoolClosed extends ClosedReason("pool-closed")

    val all: Seq[ClosedReason] =
      Seq(MembersLeft, ChannelTtlExpired, TokenExpired, MemberDisconnected, PoolClosed)
  }

  /** Why the pool rejected a call; the `reason` label of the rejected-calls meter. */
  sealed abstract class RejectionReason(val label: String) extends Product with Serializable

  object RejectionReason {
    case object PoolCapacityExhausted extends RejectionReason("pool-capacity-exhausted")
    case object MemberChannelsExhausted extends RejectionReason("member-channels-exhausted")
    case object PermissionDenied extends RejectionReason("permission-denied")
    case object InvalidRequest extends RejectionReason("invalid-request")
    case object MetadataTimeout extends RejectionReason("metadata-timeout")
    case object PendingConnectionClosed extends RejectionReason("pending-connection-closed")
    case object PoolClosed extends RejectionReason("pool-closed")

    val all: Seq[RejectionReason] = Seq(
      PoolCapacityExhausted,
      MemberChannelsExhausted,
      PermissionDenied,
      InvalidRequest,
      MetadataTimeout,
      PendingConnectionClosed,
      PoolClosed,
    )
  }

  /** What holds a call slot of the pool; the `state` label of the call-slots gauge. */
  sealed abstract class CallSlotState(val label: String) extends Product with Serializable

  object CallSlotState {
    case object Free extends CallSlotState("free")
    case object Pending extends CallSlotState("pending")
    case object Waiting extends CallSlotState("waiting")
    case object Active extends CallSlotState("active")
    case object Ending extends CallSlotState("ending")

    val all: Seq[CallSlotState] = Seq(Free, Pending, Waiting, Active, Ending)
  }
}
