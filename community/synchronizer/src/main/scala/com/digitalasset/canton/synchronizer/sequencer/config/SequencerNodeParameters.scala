// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.config

import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveDouble, PositiveInt}
import com.digitalasset.canton.config.{ActiveRequestLimitsConfig, ProcessingTimeout}
import com.digitalasset.canton.environment.{
  CantonNodeParameters,
  HasGeneralCantonNodeParameters,
  HasProtocolCantonNodeParameters,
}
import com.digitalasset.canton.synchronizer.block.AsyncWriterParameters
import com.digitalasset.canton.synchronizer.sequencer.time.DisasterRecoverySequencingTimeUpperBound
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}

trait SequencerParameters {
  def maxConfirmationRequestsBurstFactor: PositiveDouble
  def processingTimeouts: ProcessingTimeout
  def maxSubscriptionsPerMember: PositiveInt
  def disableSubmissionChecksForTesting: Boolean
}

/** Parameters for a SequencerNode. We "merge" parameters that are valid for all nodes (i.e.
  * canton.parameters) and the node specific parameters together into this class.
  *
  * @param general
  *   the node parameters required by the base class
  * @param protocol
  *   related parameters which are configured differently (not all nodes have the same set of
  *   parameters)
  * @param maxConfirmationRequestsBurstFactor
  *   How many confirmation requests can be sent in a burst before the rate limit kicks in.
  * @param asyncWriter
  *   Whether the sequencer writes are async or sync
  * @param timeAdvancingTopology
  *   How the sequencer should send time advancing broadcasts after topology transactions
  * @param sequencerChannelSupport
  *   Configures sequencer channels.
  * @param requestLimits
  *   optional stream limit for the number of active requests or streams
  * @param maxAuthTokensPerMember
  *   maximum number of auth tokens and nonces per member
  * @param maxSubscriptionsPerMember
  *   maximum number of subscriptions per member
  *
  * @param drSequencingTimeUpperBound
  *   Allows to specify an upper bound on the sequencing times: any message with sequencing time
  *   strictly greater to this value will not be delivered. Important notes:
  *   - SHOULD be set only in disaster recovery scenarios.
  *   - MUST be the same value in all sequencers of a synchronizer
  * @param disableSubmissionChecksForTesting
  *   Whether to disable submission checks for testing purposes. This should only be used in tests.
  * @param disableReleaseVersionHandshakeCheck
  *   If set to true, then the sequencer will skip checking that the client binary aligns 100% with
  *   the server binary when the server is running an unstable protocol version.
  * @param minimumClientBinaryVersion
  *   Minimum client release version per protocol version, unless release version checks are
  *   disabled.
  * @param enablePrevalidation
  *   if true then we will prevalidate signatures in a separate stage before processing
  * @param enableAsyncSequencerLogging
  *   if true then we will log the events after processing, but with outcomes
  */
final case class SequencerNodeParameters(
    general: CantonNodeParameters.General,
    protocol: CantonNodeParameters.Protocol,
    maxConfirmationRequestsBurstFactor: PositiveDouble,
    asyncWriter: AsyncWriterParameters,
    timeAdvancingTopology: TimeAdvancingTopologyConfig,
    sequencerChannelSupport: Option[SequencerChannelConfig] = Some(SequencerChannelConfig()),
    sequencerApiLimits: Map[String, NonNegativeInt] = Map.empty,
    warnOnUndefinedLimits: Boolean = true,
    requestLimits: Option[ActiveRequestLimitsConfig] = None,
    maxAuthTokensPerMember: PositiveInt = PositiveInt.tryCreate(25),
    maxSubscriptionsPerMember: PositiveInt = PositiveInt.tryCreate(5),
    drSequencingTimeUpperBound: Option[DisasterRecoverySequencingTimeUpperBound] = None,
    delayRequestsBeforeLsuTrafficInit: Boolean,
    disableSubmissionChecksForTesting: Boolean = false,
    lsuConfig: SequencerLsuConfig,
    disableReleaseVersionHandshakeCheck: Boolean = false,
    minimumClientBinaryVersion: Map[ProtocolVersion, ReleaseVersion] = Map.empty,
    enablePrevalidation: Boolean = true, // can be removed in 3.7
    enableAsyncSequencerLogging: Boolean = false,
    override val batchingConfig: SequencerBatchingConfig = SequencerBatchingConfig(),
    override val cachingConfigs: SequencerCachingConfigs = SequencerCachingConfigs(),
) extends CantonNodeParameters
    with HasGeneralCantonNodeParameters
    with HasProtocolCantonNodeParameters
    with SequencerParameters
