// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.config

import com.digitalasset.canton.config
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.{PositiveDouble, PositiveInt}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.synchronizer.block.AsyncWriterParameters
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerChannelConfig.{
  defaultMaxActiveSequencerChannels,
  defaultMaxActiveSequencerChannelsPerMember,
  defaultMaxMetadataWaitingTime,
  defaultSequencerChannelTtl,
}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import io.scalaland.chimney.dsl.*
import pureconfig.error.CannotConvert
import pureconfig.{ConfigReader, ConfigWriter}

import scala.concurrent.duration.DurationInt

/** Async block sequencer writer control parameters
  *
  * @param trafficBatchSize
  *   the maximum number of traffic events to batch in a single write
  * @param aggregationBatchSize
  *   the maximum number of inflight aggregations to batch in a single write
  * @param blockInfoBatchSize
  *   the maximum number of block info updates to batch in a single write
  */
final case class AsyncWriterConfig(
    trafficBatchSize: PositiveInt = PositiveInt.tryCreate(1000),
    aggregationBatchSize: PositiveInt = PositiveInt.tryCreate(1000),
    blockInfoBatchSize: PositiveInt = PositiveInt.tryCreate(1000),
) {
  def toParameters: AsyncWriterParameters = this.transformInto[AsyncWriterParameters]
}

/** Various parameters for non-standard sequencer settings
  *
  * @param devVersionSupport
  *   if true, then support for the dev protocol version is enabled and the dev database schemas are
  *   applied, which does not provide data continuity guarantees and must not be used in production
  *   used for production.
  * @param alphaVersionSupport
  *   if true, then support for alpha protocol versions will be turned on.
  * @param dontWarnOnDeprecatedPV
  *   if true, then this sequencer will not emit a warning when configured to use protocol version
  *   2.0.0.
  * @param maxConfirmationRequestsBurstFactor
  *   how forgiving the rate limit is in case of bursts (so rate limit starts after observing an
  *   initial burst of factor * max_rate commands)
  * @param sequencerChannelSupport
  *   configures sequencer channel support
  * @param asyncWriter
  *   controls the async writer
  * @param producePostOrderingTopologyTicks
  *   temporary flag to enable topology ticks produced post-ordering by sequencers (feature in
  *   development)
  * @param lsuRepair
  *   Config values that are used in disaster recovery scenarios after LSU. Those values SHOULD be
  *   set only in very specific cases and MUST be synchronized across sequencers.
  * @param delayRequestsBeforeLsuTrafficInit
  *   Configures behavior of sendAsync requests until the traffic is initialized during LSU: If
  *   true, the sequencer will delay processing of the requests. If false, the sequencer will
  *   synchronously reject the requests with an error.
  * @param disableSubmissionChecksForTesting
  *   If true, disable checks on the write path of the sequencer in order to allow testing the same
  *   checks on the post-processing path (malicious sequencer node tests). Only to be used for
  *   testing purposes.
  * @param disableReleaseVersionHandshakeCheck
  *   If true, then we won't check whether the client binaries are really supported during
  *   handshake. This is normally only useful for unstable protocol versions to avoid accidental
  *   ledger forks.
  * @param minimumClientBinaryVersion
  *   Minimum client release version per protocol version. Clients below the configured minimum are
  *   rejected during connect and authentication handshakes. Ignored when
  *   disableReleaseVersionHandshakeCheck is enabled.
  * @param enablePrevalidation
  *   If true (as of 3.6), we will use pre-validation to move the signature validation into a
  *   separate parallel stage instead of the sequential step.
  * @param enableAsyncSequencerLogging
  *   If true, then we will use the async logging with outcomes (but potentially out of order log
  *   messages)
  */
final case class SequencerNodeParameterConfig(
    override val devVersionSupport: Boolean = false,
    override val alphaVersionSupport: Boolean = false,
    override val betaVersionSupport: Boolean = false,
    override val dontWarnOnDeprecatedPV: Boolean = false,
    maxConfirmationRequestsBurstFactor: PositiveDouble = PositiveDouble.tryCreate(0.5),
    override val batching: SequencerBatchingConfig = SequencerBatchingConfig(),
    override val caching: SequencerCachingConfigs = SequencerCachingConfigs(),
    override val watchdog: Option[WatchdogConfig] = None,
    sequencerChannelSupport: Option[SequencerChannelConfig] = Some(SequencerChannelConfig()),
    asyncWriter: AsyncWriterConfig = AsyncWriterConfig(),
    timeAdvancingTopology: TimeAdvancingTopologyConfig = TimeAdvancingTopologyConfig(),
    lsuRepair: LsuRepair = LsuRepair(),
    lsu: SequencerLsuConfig = SequencerLsuConfig(),
    delayRequestsBeforeLsuTrafficInit: Boolean = false,
    disableSubmissionChecksForTesting: Boolean = false,
    disableReleaseVersionHandshakeCheck: Boolean = false,
    minimumClientBinaryVersion: Map[ProtocolVersion, ReleaseVersion] = Map.empty,
    enablePrevalidation: Boolean = true,
    enableAsyncSequencerLogging: Boolean = true,
) extends ProtocolConfig
    with LocalNodeParametersConfig

object SequencerNodeParameterConfig {
  implicit val minimumClientBinaryVersionReader
      : ConfigReader[Map[ProtocolVersion, ReleaseVersion]] = {
    implicit val releaseVersionReader: ConfigReader[ReleaseVersion] =
      ConfigReader.fromString(str =>
        ReleaseVersion.create(str).left.map(CannotConvert(str, "ReleaseVersion", _))
      )
    pureconfig.configurable.genericMapReader(str =>
      ProtocolVersion.create(str).left.map(ProtocolVersion.InvalidProtocolVersion.apply)
    )
  }

  implicit val minimumClientBinaryVersionWriter
      : ConfigWriter[Map[ProtocolVersion, ReleaseVersion]] = {
    implicit val releaseVersionWriter: ConfigWriter[ReleaseVersion] =
      ConfigWriter.toString(_.toProtoPrimitive)
    pureconfig.configurable.genericMapWriter(_.toProtoPrimitiveS)
  }
}

/** @param lsuSequencingBoundsOverride
  *   Override the LSU sequencing bounds computed from the topology store. Should be used ONLY in a
  *   disaster recovery scenario (roll forward) and the value MUST be identical across sequencer
  *   nodes. Together with ignorePsidCheck on LSU successor initialization, permits initializing
  *   from a topology snapshot without an LSU announcement.
  * @param globalMaxSequencingTimeExclusive
  *   Allows to specify an upper bound on the sequencing times: any message with sequencing time
  *   strictly greater to this value will not be delivered. Important notes:
  *   - SHOULD be set only in disaster recovery scenarios.
  *   - MUST be the same value in all sequencers of a synchronizer.
  */
final case class LsuRepair(
    lsuSequencingBoundsOverride: Option[LsuSequencingBoundsOverride] = None,
    globalMaxSequencingTimeExclusive: Option[CantonTimestamp] = None,
)

/** Config for LSU.
  *
  * @param contactSuccessorRetry
  *   Config for the retries of the contact of the successor
  */
final case class SequencerLsuConfig(
    contactSuccessorRetry: ExponentialBackoffConfig = ExponentialBackoffConfig(
      initialDelay = config.NonNegativeFiniteDuration.ofSeconds(15),
      maxDelay = config.NonNegativeDuration.ofMinutes(1),
      maxRetries = Int.MaxValue,
    )
)

/** Used to override values usually derived from the LSU announcement. MUST be used only for roll
  * forward in DR scenarios.
  *
  * @param lowerBoundSequencingTimeExclusive
  *   Defined as the highest effective time of the topology store on the broken synchronizer.
  * @param upgradeTime
  *   The value should be chosen as follows:
  *   - At least lowerBoundSequencingTimeExclusive
  *   - At least the latest sequencing time on the broken synchronizer
  *   - At least the latest effective time of the latest non-rejected topology transaction on the
  *     broken synchronizer.
  *   - Not too far in the future, as it acts as a strict lower bound on the new synchronizer.
  */
final case class LsuSequencingBoundsOverride(
    lowerBoundSequencingTimeExclusive: CantonTimestamp,
    upgradeTime: CantonTimestamp,
)

/** Sequencer channel support configuration.
  *
  * A sequencer channel relays messages between two members through this sequencer. Members are gRPC
  * clients, so the sequencer cannot call them: each of the two members makes its own
  * `ConnectToSequencerChannel` call, and the sequencer forwards what one sends to the other's call.
  * So a channel uses two calls, one per member.
  *
  * A call counts from when it arrives until gRPC has ended it, which can be after its channel is
  * closed. A call has no TCP connection or thread of its own; it uses memory for the messages in
  * transit: up to the synchronizer's maximum request size plus one HTTP/2 flow control window (at
  * most 8 MiB with gRPC's defaults). So the limits below bound the memory that sequencer channels
  * use, to about 380 MiB with the defaults.
  *
  * @param maxActiveSequencerChannels
  *   The maximum number of sequencer channels, whether waiting for their second member or not.
  *   Their calls are limited to twice this number, including those of closed channels, so every
  *   channel can get its second member.
  * @param maxActiveSequencerChannelsPerMember
  *   The maximum number of sequencer channels that one member may open at a time, counted by its
  *   calls: a channel to itself counts twice. Calls that join a channel another member opened to it
  *   do not count, so a member at its limit can still join such channels. All calls of a member are
  *   limited to twice this number. Must be strictly below `maxActiveSequencerChannels`, so that one
  *   member always leaves room for a channel between two other members; lower values spread the
  *   capacity over more members.
  * @param sequencerChannelTtl
  *   The maximum lifetime of an individual sequencer channel, after which it is automatically
  *   closed. Measured from when the first member connects.
  * @param maxMetadataWaitingTime
  *   The maximum time a channel may stay pending before it sends its channel metadata. After this
  *   timeout it is automatically closed.
  */
final case class SequencerChannelConfig(
    maxActiveSequencerChannels: config.RequireTypes.PositiveInt = defaultMaxActiveSequencerChannels,
    maxActiveSequencerChannelsPerMember: config.RequireTypes.PositiveInt =
      defaultMaxActiveSequencerChannelsPerMember,
    sequencerChannelTtl: config.PositiveFiniteDuration = defaultSequencerChannelTtl,
    maxMetadataWaitingTime: config.PositiveFiniteDuration = defaultMaxMetadataWaitingTime,
)

object SequencerChannelConfig {
  lazy val defaultMaxActiveSequencerChannels: PositiveInt =
    config.RequireTypes.PositiveInt.tryCreate(10)

  lazy val defaultMaxActiveSequencerChannelsPerMember: PositiveInt =
    config.RequireTypes.PositiveInt.tryCreate(4)

  lazy val defaultSequencerChannelTtl = config.PositiveFiniteDuration(10.minutes)
  lazy val defaultMaxMetadataWaitingTime = config.PositiveFiniteDuration(2.minutes)
}
