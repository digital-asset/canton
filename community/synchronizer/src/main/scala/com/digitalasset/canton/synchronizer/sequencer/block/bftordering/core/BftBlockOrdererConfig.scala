// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core

import com.daml.jwt.JwtTimestampLeeway
import com.daml.tls.{TlsClientConfig, TlsServerConfig}
import com.digitalasset.canton.config
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeInt,
  NonNegativeLong,
  Port,
  PositiveInt,
}
import com.digitalasset.canton.networking.grpc.{CantonServerBuilder, ClientChannelParams}
import com.digitalasset.canton.sequencing.authentication.AuthenticationTokenManagerConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.BftBlockOrderingP2PSendDelayConfig.DelayByRecipients
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochLength
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.BlacklistLeaderSelectionPolicyConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.SequencingParameters.{
  DefaultLeaderSelectionPolicyConfig,
  DefaultMaxBatchesPerProposal,
  DefaultMaxRequestsInBatch,
  DefaultPbftViewChangeTimeout,
  DefaultPbftViewChangeTimeoutStep,
  DefaultPbftViewChangeTimeoutUpperBound,
  DefaultSegmentLength,
  DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.{
  FiniteDurationDistribution,
  Probability,
}
import com.digitalasset.canton.util.{BytesUnit, retry}
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext

import java.io.File
import java.util.concurrent.ThreadLocalRandom
import scala.concurrent.duration.*
import scala.util.Random

/** Configuration class for the BFT Block Orderer.
  *
  * @param viewChangeTimeoutOverride
  *   Optionally, the base duration to use for view change timeouts for ISS segments. If specified,
  *   this value will be used instead of the pbftViewChangeTimeout set in the network-wide
  *   SequencingParameters topology transaction. Note that this value is not persisted (in-memory
  *   only), and must be set back to None to return using the SequencingParameters value.
  * @param maxMempoolQueueSize
  *   The maximum number of pending requests that will be held in the in-memory mempool. Once this
  *   queue size is reached, subsequent requests are rejected with a mempool overloaded error.
  * @param maxMempoolQueueBytes
  *   The maximum total payload size, in bytes, of the pending requests held in the in-memory
  *   mempool. Requests that would exceed it are rejected with a mempool overloaded error. Should be
  *   at least the synchronizer's maximum request size.
  * @param minRequestsInBatch
  *   When the mempool does not create and send a batch due to other factors (see
  *   [[maxBatchCreationInterval]]), this is the number of requests that the mempool will wait for
  *   before shipping a batch to the availability module.
  * @param maxBatchCreationInterval
  *   The maximum amount of time the mempool will wait for incoming requests before creating and
  *   sending a batch to the availability module.
  * @param availabilityNumberOfAttemptsOfDownloadingOutputFetchBeforeWarning
  *   The number of consecutive failed attempts to retrieve data for an ordered batch before the
  *   ordering node emits a warning to the logs
  * @param availabilityMaxNonOrderedBatchesPerNode
  *   The maximum number of unordered batches that the availability module will accept from each
  *   peer. The purpose of this limit is to prevent malicious peers from consuming memory and
  *   storage by flooding new batches to correct nodes.
  * @param availabilityDisseminationPatience
  *   The amount of time that the availability module waits for a dissemination acknowledgement from
  *   a peer before re-sending the batch. If `None`, re-sending is disabled.
  * @param availabilityMinProposalCreationDelay
  *   The minimum delay between consecutive proposal creations in the availability module. This
  *   prevents the node from creating proposals too frequently.
  * @param availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch
  *   The minimum time that must elapse before another node can re-request the same batch from this
  *   node.
  * @param consensusQueueMaxSize
  *   The maximum size per consensus-related queue.
  * @param consensusQueuePerNodeQuota
  *   The maximum number of messages per node stored in consensus-related queues (quotas are
  *   maintained separately per queue).
  * @param consensusBlockCompletionTimeout
  *   The maximum time that nodes will wait for each leader to order the next expected block in the
  *   corresponding index. After each block in a segment is ordered (and at the start of each
  *   epoch), this timeout is reset for that corresponding segment. If the timeout is reached for a
  *   given segment, the node will vote for a View Change.
  * @param consensusEmptyBlockCreationTimeout
  *   The time after which a leader will create an empty block if there is no regular block
  *   available to propose, in order to ensure that: (i) View Changes are avoided, and (ii) BFT time
  *   advances at a regular frequency. Note that due to (i), it is recommended that this
  *   consensusEmptyBlockCreationTimeout be substantially less than the
  *   consensusBlockCompletionTimeout to account for latency, retransmissions, etc.
  * @param consensusNewEpochTopologyWarnTimeout
  *   The time that nodes will wait at the start of a new epoch for the topology to be activated. If
  *   the timeout is reached, the node will create a warning log to indicate the reason for delay in
  *   progress was the topology activation, but the node will continue to wait for the topology to
  *   be activated.
  * @param consensusEnableLogEndOfEpochProgress
  *   If `true`, logs are emitted to track progress at the end of each epoch with the status of
  *   segments from all leaders.
  * @param consensusEnableFlushingSegment
  *   If `true`, when this node detects that a strong quorum of segments are completed while the one
  *   it leads is in progress, it will flush the segment and complete all slots in parallel to avoid
  *   making other nodes wait for the epoch to complete. This is a performance optimization that can
  *   be disabled if issues arise with the flushing logic.
  * @param consensusFlushingMinBlocks
  *   The minimum number of blocks that must be missing to complete in a segment before the node
  *   will be able to decide to flush the segment and complete all slots in parallel if it detects
  *   that a strong quorum of segments are completed while the one it leads is in progress. If fewer
  *   blocks than this are missing, the node will complete them normally one at a time.
  * @param consensusWindowSizeForRetransmissionOfCommitCertificates
  *   The maximum number of commit certificates that will be sent in a single retransmission message
  * @param consensusWindowSizeForStateTransferOfCommitCertificates
  *   The maximum number of commit certificates that will be sent in a single block transfer (state
  *   transfer) response message. Only applies to protocol versions that support carrying multiple
  *   commit certificates per response (i.e., >= 37).
  * @param consensusExtraAllowedRetransmissionRequestsPerSecond
  *   The maximum number of retransmission requests that will be allowed per second per node, in
  *   addition to the always allowed 1 every 3 seconds. Because nodes request missing pre-prepares
  *   via retransmission requests once a quorum of prepare is reached, the number of requests may
  *   increase under certain network conditions.
  * @param delayedInitQueueMaxSize
  *   The maximum size of the delayed init queue. This queue is used by modules to save incoming
  *   events in memory while the module is still initializing. Once startup is complete, the module
  *   processes all events from the delayed init queue first before continuing to read newly
  *   received events.
  * @param epochStateTransferFutureEpochQueueMaxSize
  *   The maximum size of future epoch queue.
  * @param epochStateTransferFutureEpochQueuePerNodeQuota
  *   The maximum number of messages per node stored in future epoch queue
  * @param epochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota
  *   The maximum total size of messages per node stored in future epoch queue. This is used to
  *   limit the memory usage of the future epoch queue.
  * @param epochStateTransferHowManyFutureEpochsToDownloadInParallel
  *   The amount of epochs to speculatively download in parallel during State Transfer. Can be 0 to
  *   turn off speculative downloading
  * @param epochStateTransferTimeoutForFutureEpoch
  *   A timeout for how long we will wait if we already potentially have all blocks due to
  *   speculatively downloaded an epoch before we make a new network request. This timeout should be
  *   quite short since it is only accounting for local processing.
  * @param epochStateTransferRetryTimeout
  *   The state transfer retry timeout covering periods from requesting blocks from a single epoch
  *   up to receiving all the corresponding batches.
  * @param outputFetchTimeout
  *   The baseline timeout that a node's availability module will wait while fetching batch data
  *   from a peer before giving up and trying a different peer. Timeouts for subsequent fetch
  *   attempts are increased via exponential backoff and random jitter between 0 and the computed
  *   value. The unit is important, as the exponential is computed on the non-converted value.
  * @param outputFetchMinimumDelay
  *   The minimum delay between consecutive output fetch attempts. This prevents a node from
  *   overwhelming peers with rapid successive fetch requests, for example if the jitter returns
  *   very low values.
  * @param outputFetchTimeoutCap
  *   The maximum jittered duration that a node's availability module will wait while fetching batch
  *   data from a peer. The minimum delay is added to the jittered delay.
  * @param outputFetchHowManyRecipients
  *   The number of recipients that a batch will be attempted to be fetched from in parallel.
  * @param outputEnqueueMaxRetries
  *   The maximum number of retry attempts when enqueuing ordered output blocks for delivery to the
  *   sequencer core.
  * @param outputEnqueueMaxRetryDelay
  *   The maximum delay between retry attempts when enqueuing ordered output blocks for delivery to
  *   the sequencer core.
  * @param outputSizeOfChunkOfEpochsToLoadAtStart
  *   The number of epochs to load per chunk when restoring output state from the database on
  *   startup. Larger values may speed up startup but consume more memory.
  * @param outputFetchServedRequestsCleanupEvery
  *   The number of output fetch requests between cleanup runs of the served-requests map.
  * @param blockingDbReadTimeout
  *   The maximum time allowed for block reads to restore state from the database after restarts.
  *   Currently, if the timeout is reached during any of the blocking reads on startup, the node
  *   shuts down and must restart to try again.
  * @param sendBlacklistTtl
  *   The time-to-live for blacklisting randomly chosen peers that have failed to respond to a
  *   request as part of a workflow (e.g., batches fetching or a state transfer session). After this
  *   time has elapsed, the peer is removed from the blacklist and can be re-contacted.
  * @param initialNetwork
  *   Optionally, the set of peers for which the local node has connections with on startup. If set
  *   to [[scala.None]], the peer starts up with no preexisting peers.
  * @param standalone
  *   Optionally, a startup mode in which the BFT ordering node runs as a "standalone" service,
  *   allowing the BFT layer to bypass the sequencer to directly receive requests from and serve
  *   reads to clients. This mode is useful for performance and scale testing of the CantonBFT
  *   ordering component in isolation. If set to [[scala.None]] (default), the BFT layer behaves as
  *   normal with the co-located Sequencer component. It can only be enabled with
  *   "canton.parameters.non-standard-config = yes".
  * @param storage
  *   Optionally, a dedicated storage solution for the BFT ordering layer, separate from the
  *   co-located sequencer. If set to [[scala.None]], the BFT layer shares the same storage as the
  *   sequencer.
  * @param enablePerformanceMetrics
  *   If `true`, the BFT layer emits metrics to track real-time and historical performance.
  * @param batchAggregator
  *   Configuration file to use for the BatchAggregator, which converts frequent individual requests
  *   to the storage layer with batches of requests in order to reduce the impact on the connection
  *   pool. Example config settings include: `maximumInFlight` and `maximumBatchSize`.
  * @param dedicatedExecutionContextDivisor
  *   Optionally, a dedicated execution context for the BFT orderer. When set, the BFT orderer
  *   creates an independent execution context, separate from the colocated sequencer, using
  *   `Threading.detectNumberOfThreads` / `dedicatedExecutionContextDivisor`. This is potentially
  *   useful in deployments with heavy execution context contention between the sequencer and BFT
  *   ordering layer. If set to the default [[scala.None]], the BFT orderer shares the same
  *   execution context as the sequencer.
  * @param sequencerCoreSubscriptionConfig
  *   Configuration for the subscription of the sequencer core to the BFT block orderer.
  * @param initTimeout
  *   The maximum total time allowed for the BFT block orderer to complete initialization, including
  *   all startup queries and state restoration. If exceeded, the node fails to start.
  * @param initQueryTimeout
  *   The maximum time allowed for individual queries during BFT block orderer initialization (e.g.,
  *   topology or state queries). Must be less than or equal to `initTimeout`.
  * @param networkSendAttempts
  *   The maximum number of gRPC message send attempts before dropping the message.
  * @param networkSendRetryMinimumDelay
  *   The minimum delay between consecutive gRPC message send attempts. This prevents a node from
  *   overwhelming peers with rapid successive gRPC message sends, for example if the jitter returns
  *   very low values.
  * @param networkSendRetryJitterCap
  *   The maximum jittered delay that a node will use to wait between consecutive gRPC message send
  *   attempts. The minimum delay is added to the jittered delay.
  * @param manualVacuumEnabled
  *   If `true`, the BFT block orderer will attempt to manually vacuum each partition after it
  *   becomes cold.
  */
final case class BftBlockOrdererConfig(
    viewChangeTimeoutOverride: Option[FiniteDuration] = None,
    maxMempoolQueueSize: Int = DefaultMaxMempoolQueueSize,
    maxMempoolQueueBytes: PositiveInt = DefaultMaxMempoolQueueBytes,
    minRequestsInBatch: Short = DefaultMinRequestsInBatch,
    maxBatchCreationInterval: FiniteDuration = DefaultMaxBatchCreationInterval,
    availabilityNumberOfAttemptsOfDownloadingOutputFetchBeforeWarning: Int =
      DefaultAvailabilityNumberOfAttemptsOfDownloadingOutputFetchBeforeWarning,
    availabilityMaxNonOrderedBatchesPerNode: Short = DefaultAvailabilityMaxNonOrderedBatchesPerNode,
    availabilityDisseminationPatience: Option[FiniteDuration] =
      DefaultAvailabilityDisseminationPatience,
    availabilityMinProposalCreationDelay: FiniteDuration =
      DefaultAvailabilityMinProposalCreationDelay,
    availabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch: FiniteDuration =
      DefaultAvailabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch,
    consensusQueueMaxSize: Int = DefaultConsensusQueueMaxSize,
    consensusQueuePerNodeQuota: Int = DefaultConsensusQueuePerNodeQuota,
    consensusQueueMaxTotalItemSizePerNodeQuota: Option[PositiveInt] =
      DefaultEpochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota,
    consensusBlockCompletionTimeout: FiniteDuration = DefaultConsensusBlockCompletionTimeout,
    consensusEmptyBlockCreationTimeout: FiniteDuration = DefaultConsensusEmptyBlockCreationTimeout,
    consensusNewEpochTopologyWarnTimeout: FiniteDuration =
      DefaultConsensusNewEpochTopologyWarnTimeout,
    consensusEnableLogEndOfEpochProgress: Boolean = false,
    consensusEnableFlushingSegment: Boolean = true,
    consensusFlushingMinBlocks: Int = DefaultConsensusFlushingMinBlocks,
    consensusWindowSizeForRetransmissionOfCommitCertificates: Option[PositiveInt] =
      DefaultConsensusWindowSizeForRetransmissionOfCommitCertificates,
    consensusWindowSizeForStateTransferOfCommitCertificates: Option[PositiveInt] =
      DefaultConsensusWindowSizeForStateTransferOfCommitCertificates,
    consensusExtraAllowedRetransmissionRequestsPerSecond: Int =
      DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond,
    delayedInitQueueMaxSize: Int = DefaultDelayedInitQueueMaxSize,
    epochStateTransferFutureEpochQueueMaxSize: Int = DefaultConsensusQueueMaxSize,
    epochStateTransferFutureEpochQueuePerNodeQuota: Int = DefaultConsensusQueuePerNodeQuota,
    epochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota: Option[PositiveInt] =
      DefaultEpochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota,
    epochStateTransferHowManyFutureEpochsToDownloadInParallel: NonNegativeLong =
      DefaultEpochStateTransferHowManyFutureEpochsToDownloadInParallel,
    epochStateTransferTimeoutForFutureEpoch: FiniteDuration =
      DefaultEpochStateTransferTimeoutForFutureEpoch,
    epochStateTransferRetryTimeout: FiniteDuration = DefaultEpochStateTransferTimeout,
    outputFetchTimeout: FiniteDuration = DefaultOutputFetchTimeout,
    outputFetchMinimumDelay: FiniteDuration = DefaultOutputFetchMinimumDelay,
    outputFetchTimeoutCap: FiniteDuration = DefaultOutputFetchTimeoutCap,
    outputFetchHowManyRecipients: PositiveInt = DefaultOutputFetchHowManyRecipients,
    outputFetchServedRequestsCleanupEvery: PositiveInt =
      DefaultOutputFetchServedRequestsCleanupEvery,
    outputEnqueueMaxRetries: Int = DefaultOutputEnqueueMaxRetries,
    outputEnqueueMaxRetryDelay: FiniteDuration = DefaultOutputEnqueueMaxRetryDelay,
    outputSizeOfChunkOfEpochsToLoadAtStart: Int = DefaultOutputSizeOfChunkOfEpochsToLoadAtStart,
    blockingDbReadTimeout: FiniteDuration = DefaultBlockingDbReadTimeout,
    sendBlacklistTtl: FiniteDuration = DefaultSendBlacklistTtl,
    initialNetwork: Option[P2PNetworkConfig] = None,
    standalone: Option[BftBlockOrderingStandaloneNetworkConfig] = None,
    storage: Option[StorageConfig] = None,
    // We may want to flip the default once we're satisfied with initial performance
    enablePerformanceMetrics: Boolean = true,
    batchAggregator: BatchAggregatorConfig = BatchAggregatorConfig(),
    dedicatedExecutionContextDivisor: Option[Int] = DefaultDedicatedExecutionContextDivisor,
    sequencerCoreSubscriptionConfig: SequencerCoreSubscriptionConfig =
      DefaultSequencerCoreSubscriptionConfig,
    initTimeout: config.NonNegativeFiniteDuration = DefaultInitTimeout,
    initQueryTimeout: config.NonNegativeFiniteDuration = DefaultInitQueryTimeout,
    networkSendAttempts: PositiveInt = DefaultNetworkSendAttempts,
    networkSendRetryMinimumDelay: PositiveFiniteDuration = DefaultNetworkSendRetryMinimumDelay,
    networkSendRetryJitterCap: PositiveFiniteDuration = DefaultNetworkSendRetryMaximumDelay,
    manualVacuumEnabled: Boolean = false,
) {
  require(
    initTimeout.underlying >= initQueryTimeout.underlying,
    s"initTimeout $initTimeout must be >= initQueryTimeout $initQueryTimeout",
  )
}

object BftBlockOrdererConfig {

  // Minimum epoch length that allows 16 nodes (i.e., the current CN load test target) to all act as consensus leaders
  val DefaultEpochLength: EpochLength = EpochLength(16)

  val DefaultMaxMempoolQueueSize: Int = 10 * 1_024
  val DefaultMaxMempoolQueueBytes: PositiveInt =
    PositiveInt.tryCreate(1_024 * 1_024 * 1_024) // 1 GiB
  val DefaultMinRequestsInBatch: Short = 3
  val DefaultMaxBatchCreationInterval: FiniteDuration = 300.milliseconds
  val DefaultAvailabilityNumberOfAttemptsOfDownloadingOutputFetchBeforeWarning: Int = 5
  val DefaultAvailabilityMaxNonOrderedBatchesPerNode: Short = 1_000
  val DefaultAvailabilityDisseminationPatience: Option[FiniteDuration] = None
  val DefaultAvailabilityMinProposalCreationDelay: FiniteDuration = 300.millis
  val DefaultConsensusQueueMaxSize: Int = 10 * 1_024
  val DefaultConsensusQueuePerNodeQuota: Int = 1_024
  val DefaultConsensusBlockCompletionTimeout: FiniteDuration = 10.seconds
  val DefaultConsensusEmptyBlockCreationTimeout: FiniteDuration = 500.milliseconds
  val DefaultConsensusFlushingMinBlocks = 2
  val DefaultConsensusWindowSizeForRetransmissionOfCommitCertificates: Option[PositiveInt] = Some(
    PositiveInt.tryCreate(10)
  )
  val DefaultConsensusWindowSizeForStateTransferOfCommitCertificates: Option[PositiveInt] = Some(
    PositiveInt.tryCreate(10)
  )
  val DefaultConsensusExtraAllowedRetransmissionRequestsPerSecond: Int = 2
  val DefaultDelayedInitQueueMaxSize: Int = 1_024
  val DefaultConsensusNewEpochTopologyWarnTimeout: FiniteDuration = 2.seconds
  val DefaultEpochStateTransferHowManyFutureEpochsToDownloadInParallel: NonNegativeLong =
    NonNegativeLong.tryCreate(5L)
  val DefaultEpochStateTransferFutureEpochQueueMaxTotalItemSizePerNodeQuota = Some(
    PositiveInt.tryCreate(
      BytesUnit.MB(512).bytes.toInt
    )
  )
  val DefaultEpochStateTransferTimeout: FiniteDuration = 4.seconds
  val DefaultEpochStateTransferTimeoutForFutureEpoch: FiniteDuration = 500.millis
  val DefaultAvailabilityOutputFetchTimeBetweenAnotherNodeCanReRequestSameBatch: FiniteDuration =
    1.second
  val DefaultOutputFetchTimeout: FiniteDuration = 200.millis
  val DefaultOutputFetchMinimumDelay: FiniteDuration = 200.millis
  val DefaultOutputFetchTimeoutCap: FiniteDuration = 200.millis
  val DefaultOutputFetchHowManyRecipients: PositiveInt = PositiveInt.tryCreate(2)
  val DefaultOutputEnqueueMaxRetries: Int = retry.Forever
  val DefaultOutputEnqueueMaxRetryDelay: FiniteDuration = 5.seconds
  val DefaultOutputSizeOfChunkOfEpochsToLoadAtStart: Int = 10
  val DefaultOutputFetchServedRequestsCleanupEvery: PositiveInt = PositiveInt.tryCreate(256)
  val DefaultBlockingDbReadTimeout: FiniteDuration = 1.minute
  val DefaultSendBlacklistTtl: FiniteDuration = 3.minutes

  val DefaultDedicatedExecutionContextDivisor: Option[Int] = None

  val DefaultAuthenticationTokenManagerConfig: AuthenticationTokenManagerConfig =
    AuthenticationTokenManagerConfig()

  val DefaultP2PAuthenticationCallbackTimeout: config.PositiveFiniteDuration =
    config.PositiveFiniteDuration.ofSeconds(5)
  val DefaultP2PAuthenticationCallbackSchedulerThreads: PositiveInt = PositiveInt.one
  val DefaultP2PAuthenticationCallbackCompletionThreads: PositiveInt = PositiveInt.tryCreate(2)
  val DefaultP2PAuthenticationCallbackCompletionQueueSize: PositiveInt = PositiveInt.tryCreate(16)
  val DefaultP2PAuthenticationCallbackMaxPendingCallbacks: PositiveInt = PositiveInt.tryCreate(16)
  val DefaultP2PAuthenticationCallbackConfig: P2PAuthenticationCallbackConfig =
    P2PAuthenticationCallbackConfig()

  val DefaultSequencerCoreSubscriptionConfig: SequencerCoreSubscriptionConfig =
    SequencerCoreSubscriptionConfig()

  val DefaultInitTimeout: config.NonNegativeFiniteDuration =
    config.NonNegativeFiniteDuration(10.minutes)
  val DefaultInitQueryTimeout: config.NonNegativeFiniteDuration =
    config.NonNegativeFiniteDuration(5.minutes)

  val DefaultNetworkSendAttempts: PositiveInt = PositiveInt.tryCreate(5)
  val DefaultNetworkSendRetryMinimumDelay: PositiveFiniteDuration =
    PositiveFiniteDuration.tryFromDuration(2_000.millis)
  val DefaultNetworkSendRetryMaximumDelay: PositiveFiniteDuration =
    PositiveFiniteDuration.tryFromDuration(30_000.millis)

  /** Configuration for peer-to-peer network settings
    *
    * @param serverEndpoint
    *   server-side settings for remote peers to establish connections to this node
    * @param endpointAuthentication
    *   authentication settings, including token management
    * @param connectionManagementConfig
    *   connection-specific settings, such as number of retries and delays
    * @param peerEndpoints
    *   set of peers that the local node expects to connect to on startup
    * @param overwriteStoredEndpoints
    *   whether the peers in storage should be replaced by this config's peers endpoint on startup
    * @param transportMetrics
    *   HTTP/2- and TCP-level transport metrics for P2P gRPC connections (enabled by default)
    */
  final case class P2PNetworkConfig(
      serverEndpoint: P2PServerConfig,
      endpointAuthentication: P2PNetworkAuthenticationConfig = P2PNetworkAuthenticationConfig(),
      connectionManagementConfig: P2PConnectionManagementConfig = P2PConnectionManagementConfig(),
      peerEndpoints: Seq[P2PEndpointConfig] = Seq.empty,
      overwriteStoredEndpoints: Boolean = false,
      transportMetrics: P2PTransportMetricsConfig = P2PTransportMetricsConfig(),
  )

  /** HTTP/2- and TCP-level transport metrics for P2P gRPC connections.
    *
    * These metrics are meant to troubleshoot latency of gRPC bidirectional streaming with
    * third-party peers by leveraging gRPC `Channelz`, Netty epoll (when available) and a Netty
    * channel customizer. They are all labeled by peer node ID and connection direction. Sampling is
    * periodic and kept proportional to the number of P2P connections, so the overhead is low;
    * TCP-level details additionally require the Linux-only epoll transport (a graceful fallback to
    * NIO is used otherwise, in which case TCP-level metrics are simply not reported).
    *
    * @param enabled
    *   Whether to collect and publish P2P transport metrics (enabled by default).
    * @param pollInterval
    *   How often the transport of each live P2P connection is sampled (Channelz and epoll
    *   `TcpInfo`).
    * @param preferEpoll
    *   Whether to use the Netty epoll transport (when available on the platform) so that TCP-level
    *   `TcpInfo` (round-trip time, retransmissions, window scale) becomes observable. When epoll is
    *   not available, or this is `false`, the default NIO transport is used and TCP-level metrics
    *   are not reported.
    */
  final case class P2PTransportMetricsConfig(
      enabled: Boolean = true,
      pollInterval: config.PositiveFiniteDuration = config.PositiveFiniteDuration.ofSeconds(5),
      preferEpoll: Boolean = true,
  )

  /** Configuration for peer-to-peer authentication
    *
    * @param authToken
    *   The authentication token manager config
    * @param enabled
    *   Whether authentication should be setup between peers. For security reasons, this should NOT
    *   be disabled in any real production deployments, unless a decision is explicitly made to
    *   exclusively rely on mTLS for peer-to-peer authentication.
    * @param callback
    *   Deadlines, concurrency limits, and executors for reverse authentication callbacks.
    */
  final case class P2PNetworkAuthenticationConfig(
      authToken: AuthenticationTokenManagerConfig = DefaultAuthenticationTokenManagerConfig,
      enabled: Boolean = true,
      callback: P2PAuthenticationCallbackConfig = DefaultP2PAuthenticationCallbackConfig,
  )

  /** Configuration for reverse authentication of incoming P2P connections.
    *
    * @param timeout
    *   Total callback deadline, also used as the maximum duration of each authentication RPC.
    * @param schedulerThreads
    *   Number of threads scheduling callback deadlines.
    * @param completionThreads
    *   Fixed number of threads creating callback channels and starting authenticated handlers.
    * @param completionQueueSize
    *   Maximum queued tasks on the callback executor. Excess work is rejected.
    * @param maxPendingCallbacks
    *   Global limit on pending callbacks. At most one callback per authenticated peer is allowed.
    */
  final case class P2PAuthenticationCallbackConfig(
      timeout: config.PositiveFiniteDuration = DefaultP2PAuthenticationCallbackTimeout,
      schedulerThreads: PositiveInt = DefaultP2PAuthenticationCallbackSchedulerThreads,
      completionThreads: PositiveInt = DefaultP2PAuthenticationCallbackCompletionThreads,
      completionQueueSize: PositiveInt = DefaultP2PAuthenticationCallbackCompletionQueueSize,
      maxPendingCallbacks: PositiveInt = DefaultP2PAuthenticationCallbackMaxPendingCallbacks,
  )

  /** Configuration for peer-to-peer connections
    *
    * @param maxConnectionAttemptsBeforeWarning
    *   The number of failed connection attempts after which a WARN log is emitted
    * @param initialConnectionMaxDelay
    *   The base max delay between retry attempts, used to bootstrap the jitter mechanism
    * @param initialConnectionRetryDelay
    *   The base delay between retry attempts when connecting to a peer
    * @param maxConnectionRetryDelay
    *   The maximum delay between retry attempts to connect to a peer
    * @param connectionRetryDelayMultiplier
    *   The backoff factor applied to the delay between subsequent failed retry attempts
    * @param flowControlEnabled
    *   Determines whether flow control is enabled on the sender; if enabled, messages are only sent
    *   over gRPC if the receiver signals readiness, else queued in a max-sized buffer and
    *   potentially dropped.
    * @param flowControlBuffer
    *   If flow control is enabled, it configures the specified buffer size on the sender side. If
    *   not set, the gRPC implementation will manage send buffers in case of slow receivers (and may
    *   OOM).
    * @param flowControlBufferDropNewest
    *   If true, newest excess sends, rather than oldest, will be dropped from the flow control
    *   buffer.
    * @param flowControlReadyAllowance
    *   If `flowControlBuffer` is set, a "ready to send" signal will be valid for the specified
    *   number of messages without further checks.
    * @param rttProbeInterval
    *   The interval at which each outgoing (dialer) connection sends a low-frequency
    *   application-level `ConnectionOpened` "echo" probe to the peer, which the peer reflects back,
    *   so that the connection-direction-independent application-level round-trip time to the peer
    *   can be measured and reported as a metric. Each interval is jittered by +/-50% to avoid
    *   synchronized probe bursts across peers. Set to zero to disable RTT probing.
    */
  final case class P2PConnectionManagementConfig(
      // The maximum number of connection attempts before we log a warning.
      //  Together with the retry delays, it limits the maximum time spent trying to connect to a peer before
      //  failure is logged at as a warning.
      //  This time must be long enough to allow the sequencer to start up and shut down gracefully.
      maxConnectionAttemptsBeforeWarning: NonNegativeInt = NonNegativeInt.tryCreate(30),
      initialConnectionMaxDelay: config.NonNegativeFiniteDuration =
        config.NonNegativeFiniteDuration.ofMillis(500),
      initialConnectionRetryDelay: config.NonNegativeFiniteDuration =
        config.NonNegativeFiniteDuration.ofMillis(500),
      maxConnectionRetryDelay: config.NonNegativeFiniteDuration =
        config.NonNegativeFiniteDuration.ofMinutes(2),
      connectionRetryDelayMultiplier: NonNegativeInt = NonNegativeInt.two,
      flowControlEnabled: Boolean = true,
      // These flow control defaults seem to work well on both a happy case benchmark (16 nodes,
      //  3KB payload, 4k req/s)  and on a catch-up benchmark.
      flowControlBuffer: PositiveInt = PositiveInt.tryCreate(2048),
      flowControlBufferDropNewest: Boolean = false,
      flowControlReadyAllowance: PositiveInt = PositiveInt.one,
      rttProbeInterval: config.NonNegativeFiniteDuration =
        config.NonNegativeFiniteDuration.ofMinutes(3),
  )

  /** Configuration for the peer-to-peer server that accepts incoming connections
    *
    * @param address
    *   The internal binding address for the server.
    * @param internalPort
    *   The internal binding port for the server.
    * @param externalAddress
    *   The external address that remote peers should connect to in order to reach the local server.
    *   In practice, this may not be the actual internal [[address]] that the local server listens
    *   on, and instead may represent, for example, an intermediate TLS-terminating proxy.
    * @param externalPort
    *   The external port that remote peers should connect to in order to reach the local server. In
    *   practice, this may not be the actual internal [[internalPort]] that the local server listens
    *   on, and instead may represent, for example, an intermediate TLS-terminating proxy.
    * @param externalTlsConfig
    *   Optionally, the TLS client config. The local node uses this TLS client config when
    *   connecting back to the remote peer for authentication purposes. For security reasons, this
    *   should NOT be set to [[scala.None]] in any real production deployments.
    * @param tls
    *   Optionally, the TLS server config that the local server uses when accepting connections from
    *   remote peers (which act as clients). For security reasons, either the server should be
    *   behind a TLS-terminating proxy or this should NOT be set to [[scala.None]] in any real
    *   production deployments.
    * @param maxInboundMessageSize
    *   maximum allowed size of incoming messages
    * @param maxConcurrentCallsPerConnection
    *   maximum number of concurrent gRPC calls allowed on one P2P connection. The low default
    *   limits resource use from peers opening excessive streams; normal P2P traffic uses a single
    *   long-lived bidirectional stream per peer connection.
    * @param limits
    *   Optionally, the number of open requests allowed for this server
    *
    * Authenticated incoming connections advertise their callback endpoint in the request header.
    * Callback deadlines and resource bounds are configured through
    * [[P2PNetworkAuthenticationConfig.callback]]. Callbacks have no retries and allow one pending
    * callback per peer. TLS-enabled nodes reject plaintext callbacks. Callback destinations are not
    * restricted, so deployments must account for the resulting SSRF risk.
    *
    * The [[externalAddress]], [[externalPort]] and [[externalTlsConfig]] must be configured
    * correctly for a peer (acting as a client) to correctly connect/authenticate with the local
    * server,
    *
    * as the client tells the server its endpoint for authentication based on this information.
    */
  final case class P2PServerConfig(
      override val address: String,
      override val internalPort: Option[Port] = None,
      externalAddress: String,
      externalPort: Port,
      externalTlsConfig: Option[TlsClientConfig] = Some(
        TlsClientConfig(trustCollectionFile = None, clientCert = None, enabled = true)
      ),
      tls: Option[TlsServerConfig] = None,
      override val maxInboundMessageSize: NonNegativeInt =
        ServerConfig.defaultMaxInboundMessageSize,
      override val flowControlWindow: Option[PositiveInt] = ServerConfig.defaultFlowControlWindow,
      override val initialFlowControlWindow: Option[PositiveInt] =
        ServerConfig.defaultInitialFlowControlWindow,
      override val maxConcurrentCallsPerConnection: NonNegativeInt = NonNegativeInt.tryCreate(16),
      override val limits: Option[ActiveRequestLimitsConfig] = None,
      override val keepAliveServer: Option[BasicKeepAliveServerConfig] = Some(
        BasicKeepAliveServerConfig()
      ),
  ) extends ServerConfig {
    override val name: String = "peer-to-peer"
    override val maxTokenLifetime: config.NonNegativeDuration =
      config.NonNegativeDuration(Duration.Inf)
    override val jwksCacheConfig: JwksCacheConfig = JwksCacheConfig()
    override val jwtTimestampLeeway: Option[JwtTimestampLeeway] = None
    override val authServices: Seq[AuthServiceConfig] = Seq.empty
    override val adminTokenConfig: AdminTokenConfig = AdminTokenConfig()

    override def sslContext: Option[SslContext] = tls.map(CantonServerBuilder.sslContext(_))

    override def serverCertChainFile: Option[PemFileOrString] = tls.map(_.certChainFile)

    private[bftordering] def serverToClientAuthenticationEndpointConfig: P2PEndpointConfig =
      P2PEndpointConfig(externalAddress, externalPort, externalTlsConfig)
  }

  /** Configuration for peer-to-peer client-side endpoints.
    *
    * Each endpoint is identified by the tuple: ([[address]], [[port]], [[tlsConfig]]). Since this
    * endpoint represents the client perspective, [[tlsConfig]] is a TLS Client Configuration. For
    * security reasons, this should NOT be set to [[scala.None]] in any real production deployments.
    */
  final case class P2PEndpointConfig(
      override val address: String,
      override val port: Port,
      override val tlsConfig: Option[TlsClientConfig] = Some(
        TlsClientConfig(trustCollectionFile = None, clientCert = None, enabled = true)
      ),
      channel: ClientChannelParams = ClientChannelParams.Default,
  ) extends ClientConfig

  final case class EndpointId(
      address: String,
      port: Port,
      tls: Boolean,
  )

  /** Configuration for a standalone BFT block ordering network, which allows the BFT layer to
    * bypass the sequencer to directly receive requests from and serve reads to clients. This mode
    * is useful for performance and scale testing of the CantonBFT ordering component in isolation.
    *
    * @param thisSequencerId
    *   The sequencer ID of the local node.
    * @param signingPrivateKeyProtoFile
    *   The file containing the private key used to sign outgoing messages.
    * @param signingPublicKeyProtoFile
    *   The file containing the public key used to verify incoming messages.
    * @param segmentLength
    *   The number of blocks per segment.
    * @param pbftViewChangeTimeout
    *   The base duration to use for view change timeouts for ISS segments.
    * @param pbftViewChangeTimeoutStep
    *   The step duration to use for view change timeouts for ISS segments.
    * @param pbftViewChangeTimeoutUpperBound
    *   The upper bound duration to use for view change timeouts for ISS segments.
    * @param blacklistLeaderSelectionPolicyConfig
    *   The leader selection policy to enforce in the presence of View Changes of segments.
    * @param maxRequestsInBatch
    *   The maximum number of requests that can be included in a single batch.
    * @param maxBatchesPerBlockProposal
    *   The maximum number of batches that can be included in a single block proposal.
    * @param peers
    *   The list of peers in the standalone network, including their sequencer IDs and public keys.
    * @param testSlowdown
    *   Optional configuration for simulating delays in the standalone network.
    */
  final case class BftBlockOrderingStandaloneNetworkConfig(
      thisSequencerId: String,
      signingPrivateKeyProtoFile: File,
      signingPublicKeyProtoFile: File,
      segmentLength: Long = DefaultSegmentLength.length.value,
      peers: Seq[BftBlockOrderingStandalonePeerConfig],
      pbftViewChangeTimeout: FiniteDuration = DefaultPbftViewChangeTimeout.toScala,
      pbftViewChangeTimeoutStep: config.NonNegativeFiniteDuration =
        DefaultPbftViewChangeTimeoutStep,
      pbftViewChangeTimeoutUpperBound: config.NonNegativeFiniteDuration =
        DefaultPbftViewChangeTimeoutUpperBound,
      blacklistLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig =
        DefaultLeaderSelectionPolicyConfig,
      maxRequestsInBatch: Short = DefaultMaxRequestsInBatch,
      maxBatchesPerBlockProposal: Short = DefaultMaxBatchesPerProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean =
        DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
      testSlowdown: Option[BftBlockOrderingStandaloneTestSlowdownConfig] = None,
  )

  /** Configuration for simulating delays in a standalone BFT block ordering network.
    *
    * @param postOrderingDelay
    *   Optional simulated slowdown applied after ordering a block.
    * @param sendDelay
    *   Optional simulated slowdown applied when sending messages to peers.
    * @param topologyDelay
    *   Optional simulated slowdown applied when fetching the ordering topology.
    * @param computeDelay
    *   Optional simulated slowdown applied during specific computation stages.
    */
  final case class BftBlockOrderingStandaloneTestSlowdownConfig(
      postOrderingDelay: Option[FiniteDurationDistribution] = None,
      sendDelay: Option[BftBlockOrderingP2PSendDelayConfig] = None,
      topologyDelay: Option[BftBlockOrderingStandaloneTopologyDelayConfig] = None,
      computeDelay: Option[BftBlockOrderingStandaloneComputeDelayConfig] = None,
  )

  /** Configuration for simulating delays in sending messages to peers in a BFT block ordering
    * network.
    *
    * @param defaultDelayDistribution
    *   Optional default delay distribution applied to all recipients.
    * @param delaysByRecipients
    *   Optional list of specific delay distributions and failure probabilities applied to specific
    *   recipients.
    */
  final case class BftBlockOrderingP2PSendDelayConfig(
      defaultDelayDistribution: Option[FiniteDurationDistribution] = None,
      delaysByRecipients: Seq[DelayByRecipients] = Seq.empty,
  ) {

    private val delayByRecipientInstanceName: Map[
      String,
      (FiniteDurationDistribution, Option[Probability], Option[Probability], Option[Probability]),
    ] =
      delaysByRecipients.flatMap {
        case DelayByRecipients(
              instanceNames,
              delayDistribution,
              probabilityOfGrpcSendSuccess,
              probabilityOfGrpcSendReachingRecipient,
              probabilityOfGrpcReady,
            ) =>
          instanceNames.map(
            _ -> (delayDistribution,
            probabilityOfGrpcSendSuccess.map(Probability(_)),
            probabilityOfGrpcSendReachingRecipient.map(Probability(_)),
            probabilityOfGrpcReady.map(Probability(_)))
          )
      }.toMap

    def nextSendDelay(
        recipientInstanceName: String
    ): Option[FiniteDuration] =
      delayByRecipientInstanceName
        .get(recipientInstanceName)
        .map(_._1)
        .orElse(defaultDelayDistribution)
        // Not used in simulation, so it's fine to use an actual random generator here
        .map(_.generateRandomDuration(new Random(ThreadLocalRandom.current())))

    def nextGrpcSendSucceeds(recipientInstanceName: String): Boolean =
      delayByRecipientInstanceName
        .get(recipientInstanceName)
        .flatMap(_._2)
        .fold(true)(p => p.flipCoin(new Random(ThreadLocalRandom.current())))

    def nextGrpcGoesThrough(recipientInstanceName: String): Boolean =
      delayByRecipientInstanceName
        .get(recipientInstanceName)
        .flatMap(_._3)
        .fold(true)(p => p.flipCoin(new Random(ThreadLocalRandom.current())))

    def nextGrpcSendAcceptedByFlowControl(recipientInstanceName: String): Boolean =
      delayByRecipientInstanceName
        .get(recipientInstanceName)
        .flatMap(_._4)
        .fold(true)(p => p.flipCoin(new Random(ThreadLocalRandom.current())))
  }

  /** Configuration for simulating delays in specific computation stages in a standalone BFT block
    * ordering network.
    *
    * @param signPrePrepare
    *   Optional simulated slowdown applied when signing a pre-prepare message.
    */
  final case class BftBlockOrderingStandaloneComputeDelayConfig(
      signPrePrepare: Option[FiniteDurationDistribution] = None
  ) {
    def nextSignPrePrepareDelay: Option[FiniteDuration] =
      signPrePrepare.map(_.generateRandomDuration(new Random(ThreadLocalRandom.current())))
  }

  object BftBlockOrderingP2PSendDelayConfig {

    /** Configuration for simulating delays in sending messages to specific recipients in a
      * standalone BFT block ordering network.
      *
      * @param instanceNames
      *   The names of the recipient sequencer instances to which this delay configuration applies.
      * @param delayDistribution
      *   The delay distribution to apply when sending messages to the specified recipients.
      * @param probabilityOfGrpcSendSuccess
      *   Optional probability of a gRPC send to the specified recipients succeeding; when it does
      *   not, it throws and tears down the P2P connection.
      * @param probabilityOfGrpcSendReachingRecipient
      *   Optional probability of a gRPC send to the specified recipients reaching the recipient;
      *   when it does not, it is dropped by the sender.
      * @param probabilityOfGrpcSendAcceptedByFlowControl
      *   Optional probability of a gRPC send to the specified recipients being accepted by flow
      *   control; when it does not, it is enqueued and retried, unless dropped due to the queue
      *   being full.
      */
    final case class DelayByRecipients(
        instanceNames: Seq[String],
        delayDistribution: FiniteDurationDistribution,
        probabilityOfGrpcSendSuccess: Option[Double] = None,
        probabilityOfGrpcSendReachingRecipient: Option[Double] = None,
        probabilityOfGrpcSendAcceptedByFlowControl: Option[Double] = None,
    ) {
      require(
        probabilityOfGrpcSendSuccess.forall(p => p >= 0.0 && p <= 1.0),
        "probabilityOfGrpcSendSuccess must be between 0.0 and 1.0",
      )
      require(
        probabilityOfGrpcSendReachingRecipient.forall(p => p >= 0.0 && p <= 1.0),
        "probabilityOfGrpcSendReachingRecipient must be between 0.0 and 1.0",
      )
      require(
        probabilityOfGrpcSendAcceptedByFlowControl.forall(p => p >= 0.0 && p <= 1.0),
        "probabilityOfGrpcSendAcceptedByFlowControl must be between 0.0 and 1.0",
      )
    }
  }

  /** Configuration for simulating delays in fetching the ordering topology.
    *
    * @param broadcastRequestProbability
    *   Optional probability of a submission request being a broadcast, which triggers a deeper and
    *   more costly inspection about whether it may affect the ordering topology.
    * @param possibleOrderingTopologyChangeInRequestProbability
    *   Optional probability of detecting that a broadcast submission request may also alter the
    *   ordering topology for the subsequent epoch, which triggers getting an up-to-date ordering
    *   topology via `getOrderingTopology` before starting a new epoch.
    * @param pendingTopologyChangesProbability
    *   Optional probability of the ordering topology returned by `getOrderingTopology` signalling
    *   that there are pending topology changes, which triggers getting an up-to-date ordering
    *   topology again before starting the subsequent epoch, regardless of whether broadcast
    *   submission requests are going to be ordered before the end of the epoch.
    * @param getOrderingTopologyDelay
    *   Optional delay distribution (slowdown) applied when fetching the ordering topology.
    * @param requestInspectionDelay
    *   Optional delay distribution (slowdown) applied when inspecting a request to determine
    *   whether it contains submission requests that may alter the ordering topology.
    */
  final case class BftBlockOrderingStandaloneTopologyDelayConfig(
      broadcastRequestProbability: Option[Double] = None,
      possibleOrderingTopologyChangeInRequestProbability: Option[Double] = None,
      pendingTopologyChangesProbability: Option[Double] = None,
      getOrderingTopologyDelay: Option[FiniteDurationDistribution] = None,
      requestInspectionDelay: Option[FiniteDurationDistribution] = None,
  ) {
    require(
      broadcastRequestProbability.forall(p => p >= 0.0 && p <= 1.0),
      "broadcastRequestProbability must be between 0.0 and 1.0",
    )
    require(
      possibleOrderingTopologyChangeInRequestProbability.forall(p => p >= 0.0 && p <= 1.0),
      "possibleOrderingTopologyChangeInRequestProbability must be between 0.0 and 1.0",
    )
    require(
      pendingTopologyChangesProbability.forall(p => p >= 0.0 && p <= 1.0),
      "pendingTopologyChangesProbability must be between 0.0 and 1.0",
    )
  }

  /** Configuration for a peer in a standalone BFT block ordering network, including its sequencer
    * ID and public key.
    *
    * @param sequencerId
    *   The sequencer ID of the peer.
    * @param signingPublicKeyProtoFile
    *   The file containing the public key used to verify incoming messages from the peer.
    */
  final case class BftBlockOrderingStandalonePeerConfig(
      sequencerId: String,
      signingPublicKeyProtoFile: File,
  )

  /** Configuration for the subscription of the sequencer core to the BFT block orderer. This
    * includes settings for the Pekko buffer and for the additional backpressure buffering mechanism
    * between the sequencer core and the orderer, which prevents the sequencer core to be
    * overwhelmed if the orderer is consistently faster.
    *
    * @param pekkoQueueSourceBufferSize
    *   The buffer size of the Pekko source queue that provides blocks from the orderer to the
    *   sequencer core.
    * @param pauseOrdererThresholdBufferSize
    *   The threshold buffer size after which the sequencer core signals the orderer to pause.
    * @param resumeOrdererThresholdBufferSize
    *   The threshold buffer size at or below which the sequencer core signals the orderer to resume
    *   after a pause.
    */
  final case class SequencerCoreSubscriptionConfig(
      pekkoQueueSourceBufferSize: Int = 5000,
      pauseOrdererThresholdBufferSize: Int = 5000,
      resumeOrdererThresholdBufferSize: Int = 1000,
  ) {
    require(
      pauseOrdererThresholdBufferSize >= resumeOrdererThresholdBufferSize,
      s"The pause threshold buffer size ($pauseOrdererThresholdBufferSize) must be greater than or equal " +
        s"to the resume threshold buffer size ($resumeOrdererThresholdBufferSize).",
    )
  }
}
