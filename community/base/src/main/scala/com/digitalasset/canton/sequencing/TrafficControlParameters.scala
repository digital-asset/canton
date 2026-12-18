// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing

import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeLong,
  NonNegativeNumeric,
  PositiveInt,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.v30 as protoV30
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.time
import com.digitalasset.canton.time.PositiveFiniteDuration
import com.digitalasset.canton.validation.ProtoUnvalidatedDuration
import com.digitalasset.canton.version.ProtocolVersionValidation

import java.util.concurrent.TimeUnit

/** Traffic control configuration values - stored as dynamic synchronizer parameters
  *
  * @param maxBaseTrafficAmount
  *   maximum amount of bytes per maxBaseTrafficAccumulationDuration acquired as "free" traffic per
  *   member
  * @param readVsWriteScalingFactor
  *   multiplier used to compute cost of an event. In per ten-mil (1 / 10 000). Defaults to 200
  *   (=2%). A multiplier of 2% means the base cost will be increased by 2% to produce the effective
  *   cost.
  * @param maxBaseTrafficAccumulationDuration
  *   maximum amount of time the base rate traffic will accumulate before being capped The minimum
  *   granularity is one microsecond. Values below will be rounded up to one microsecond.
  * @param setBalanceRequestSubmissionWindowSize
  *   time window used to compute the max sequencing time set for balance update requests The max
  *   sequencing time chosen will be the upper bound of the time window at which the request is
  *   submitted
  * @param freeConfirmationResponses
  *   If set to true, confirmation responses are free. Otherwise, confirmation responses are charged
  *   for.
  */
final case class TrafficControlParameters(
    maxBaseTrafficAmount: NonNegativeLong = TrafficControlParameters.DefaultBaseTrafficAmount,
    readVsWriteScalingFactor: PositiveInt =
      TrafficControlParameters.DefaultReadVsWriteScalingFactor,
    maxBaseTrafficAccumulationDuration: PositiveFiniteDuration =
      TrafficControlParameters.DefaultMaxBaseTrafficAccumulationDuration,
    setBalanceRequestSubmissionWindowSize: PositiveFiniteDuration =
      TrafficControlParameters.DefaultSetBalanceRequestSubmissionWindowSize,
    enforceRateLimiting: Boolean = TrafficControlParameters.DefaultEnforceRateLimiting,
    baseEventCost: NonNegativeLong = TrafficControlParameters.DefaultBaseEventCost,
    freeConfirmationResponses: Boolean = TrafficControlParameters.DefaultFreeConfirmationResponses,
) extends PrettyPrintingFromCompanion {

  /** Base rate acquired in bytes per micro seconds
    */
  lazy val baseRate: NonNegativeNumeric[Double] = {
    val durationInMicros =
      Math.max(TimeUnit.MICROSECONDS.convert(maxBaseTrafficAccumulationDuration.duration), 1L)
    NonNegativeNumeric.tryCreate(
      maxBaseTrafficAmount.value.toDouble / durationInMicros.toDouble
    )
  }

  def toProtoV30: protoV30.TrafficControlParameters = protoV30.TrafficControlParameters(
    maxBaseTrafficAmount.value,
    Some(maxBaseTrafficAccumulationDuration.toProtoPrimitive),
    readVsWriteScalingFactor.value,
    Some(setBalanceRequestSubmissionWindowSize.toProtoPrimitive),
    enforceRateLimiting,
    Option.when(baseEventCost.value =!= 0)(baseEventCost.value),
    freeConfirmationResponses,
  )

  override def prettyCompanion: PrettyPrintingCompanion[TrafficControlParameters] =
    TrafficControlParameters
}

object TrafficControlParameters extends PrettyPrintingCompanion[TrafficControlParameters] {
  override protected val pretty: Pretty[TrafficControlParameters] = prettyOfClass(
    param("max base traffic amount", _.maxBaseTrafficAmount),
    param("read vs write scaling factor", _.readVsWriteScalingFactor),
    param("max base traffic accumulation duration", _.maxBaseTrafficAccumulationDuration),
    param("set balance request submission window size", _.setBalanceRequestSubmissionWindowSize),
    param("enforce rate limiting", _.enforceRateLimiting),
    param("base event cost", _.baseEventCost),
    param("free confirmation responses", _.freeConfirmationResponses),
  )

  // Default is computed such that 10 txs of 20KB can be sequenced during the max traffic accumulation window
  val DefaultBaseTrafficAmount: NonNegativeLong = NonNegativeLong.tryCreate(10 * 20 * 1024)
  val DefaultReadVsWriteScalingFactor: PositiveInt =
    PositiveInt.tryCreate(200)
  val DefaultMaxBaseTrafficAccumulationDuration: PositiveFiniteDuration =
    time.PositiveFiniteDuration.tryOfMinutes(10L)
  // The `DefaultSetBalanceRequestSubmissionWindowSize` defines the default window used to compute
  // the max sequencing time (i.e. 125% of this parameter) for set balance requests. If this value exceeds or
  // equals what can be safely covered by a session signing key (i.e., `keyValidityDuration` - `cutOffDuration`, ),
  // we will fall back to using the long-term key. This does not break correctness, but
  // it will require additional KMS calls and may impact performance. The closer this parameter is to
  // `keyValidityDuration`, the fewer opportunities we have to reuse a session signing key, as it leaves
  // a smaller margin in the future for the validity period of a newly created session signing key.
  val DefaultSetBalanceRequestSubmissionWindowSize: time.PositiveFiniteDuration =
    time.PositiveFiniteDuration.tryOfMinutes(2L)
  val DefaultEnforceRateLimiting: Boolean = true
  val DefaultBaseEventCost: NonNegativeLong = NonNegativeLong.zero
  val DefaultFreeConfirmationResponses: Boolean = false

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      proto: protoV30.TrafficControlParameters,
  ): ParsingResult[TrafficControlParameters] =
    for {
      maxBaseTrafficAmount <- ProtoConverter.parseNonNegativeLong(
        "max_base_traffic_amount",
        proto.maxBaseTrafficAmount,
      )
      fieldName = "max_base_traffic_accumulation_duration"
      maxBaseTrafficAccumulationDuration <- ProtoConverter
        .parseRequired[PositiveFiniteDuration, ProtoUnvalidatedDuration](
          PositiveFiniteDuration.fromProtoPrimitive(pvv, fieldName, _),
          fieldName,
          proto.maxBaseTrafficAccumulationDuration,
        )
      fieldName = "set_balance_request_submission_window_size"
      setBalanceRequestSubmissionWindowSize <- ProtoConverter
        .parseRequired[time.PositiveFiniteDuration, ProtoUnvalidatedDuration](
          time.PositiveFiniteDuration.fromProtoPrimitive(pvv, fieldName, _),
          fieldName,
          proto.setBalanceRequestSubmissionWindowSize,
        )
      scalingFactor <- ProtoConverter.parsePositiveInt(
        "read_vs_write_scaling_factor",
        proto.readVsWriteScalingFactor,
      )
      baseEventCost <- ProtoConverter.parseNonNegativeLong(
        "base_event_cost",
        proto.baseEventCost.getOrElse(0L),
      )
      freeConfirmationResponses = proto.freeConfirmationResponses
    } yield TrafficControlParameters(
      maxBaseTrafficAmount,
      scalingFactor,
      maxBaseTrafficAccumulationDuration,
      setBalanceRequestSubmissionWindowSize,
      proto.enforceRateLimiting,
      baseEventCost,
      freeConfirmationResponses,
    )
}
