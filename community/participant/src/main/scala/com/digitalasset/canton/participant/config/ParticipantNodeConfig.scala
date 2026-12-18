// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.config

import cats.syntax.option.*
import com.daml.jwt.JwtTimestampLeeway
import com.daml.tls.TlsServerConfig
import com.digitalasset.canton.config
import com.digitalasset.canton.config.*
import com.digitalasset.canton.config.RequireTypes.*
import com.digitalasset.canton.http.{JsonApiConfig, JsonClientConfig}
import com.digitalasset.canton.ledger.api.validation.LedgerApiSizeLimitsConfig
import com.digitalasset.canton.networking.grpc.CantonServerBuilder
import com.digitalasset.canton.participant.admin.AdminWorkflowConfig
import com.digitalasset.canton.participant.admin.party.AcsReplicationTestInterceptor
import com.digitalasset.canton.participant.config.AcsReplicationConfig.{
  defaultAcsBatchSizeRequestedByTarget,
  defaultAcsBatchSizeSentBySource,
}
import com.digitalasset.canton.participant.config.LedgerApiServerConfig.DefaultRateLimit
import com.digitalasset.canton.participant.sync.CommandProgressTrackerConfig
import com.digitalasset.canton.platform.apiserver.ApiServiceOwner
import com.digitalasset.canton.platform.apiserver.SeedService.Seeding
import com.digitalasset.canton.platform.apiserver.configuration.RateLimitingConfig
import com.digitalasset.canton.platform.config.{
  CommandServiceConfig,
  IdentityProviderManagementConfig,
  InteractiveSubmissionServiceConfig,
  PackageServiceConfig,
  PartyManagementServiceConfig,
  StateServiceConfig,
  StringInterningConfig,
  TopologyAwarePackageSelectionConfig,
  TrafficAccountingConfig,
  UpdateServiceConfig,
  UserManagementServiceConfig,
  IndexServiceConfig as LedgerIndexServiceConfig,
}
import com.digitalasset.canton.platform.indexer.IndexerConfig
import com.digitalasset.canton.platform.store.backend.postgresql.PostgresDataSourceConfig
import com.digitalasset.canton.scheduler.SafeToPruneCommitmentState
import com.digitalasset.canton.sequencing.client.SequencerClientConfig
import com.digitalasset.canton.store.PrunableByTimeParameters
import com.digitalasset.canton.version.{ParticipantProtocolVersion, ProtocolVersion}
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext
import monocle.macros.syntax.lens.*

import java.util.concurrent.TimeUnit
import scala.annotation.nowarn
import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Base for all participant configs - both local and remote */
sealed trait BaseParticipantConfig extends NodeConfig with Product with Serializable {
  def clientLedgerApi: ClientConfig
}

final case class ParticipantProtocolConfig(
    minimumProtocolVersion: Option[ProtocolVersion],
    override val devVersionSupport: Boolean,
    override val alphaVersionSupport: Boolean,
    override val betaVersionSupport: Boolean,
    override val dontWarnOnDeprecatedPV: Boolean,
) extends ProtocolConfig

/** Configuration parameters for a single participant
  *
  * Please note that any client connecting to the ledger-api of the respective participant must set
  * his GRPC max inbound message size to 2x the value defined here, as we assume that a Canton
  * transaction of N bytes will not be bigger than 2x N on the ledger-api. Though this is just an
  * assumption. Please also note that the participant will refuse to connect to a synchronizer where
  * its max inbound message size is not sufficient to guarantee the processing of all transactions.
  *
  * @param init
  *   determines how this node is initialized
  * @param crypto
  *   determines the algorithms used for signing, hashing, and encryption
  * @param ledgerApi
  *   parameters of the interfaces that applications use to change and query the ledger
  * @param httpLedgerApi
  *   parameters for configuring the interaction with ledger via the HTTP JSON API. Configuring this
  *   key will enable the HTTP JSON API server.
  * @param adminApi
  *   parameters of the interface used to administrate the participant
  * @param storage
  *   determines how the participant stores the ledger
  * @param testingTime
  *   determines whether and how to support the ledger API time service
  * @param parameters
  *   general participant node parameters
  */
final case class ParticipantNodeConfig(
    override val init: ParticipantInitConfig = ParticipantInitConfig(),
    override val crypto: CryptoConfig = CryptoConfig(),
    ledgerApi: LedgerApiServerConfig = LedgerApiServerConfig(),
    httpLedgerApi: JsonApiConfig = JsonApiConfig(),
    override val adminApi: AdminServerConfig = AdminServerConfig(),
    override val storage: StorageConfig = StorageConfig.Memory(),
    testingTime: Option[TestingTimeServiceConfig] = None,
    override val parameters: ParticipantNodeParameterConfig = ParticipantNodeParameterConfig(),
    override val sequencerClient: SequencerClientConfig = SequencerClientConfig(),
    replication: Option[ReplicationConfig] = None,
    features: ParticipantFeaturesConfig = ParticipantFeaturesConfig(),
    override val monitoring: NodeMonitoringConfig = NodeMonitoringConfig(),
    override val topology: TopologyConfig = TopologyConfig(),
    alphaDynamic: DeclarativeParticipantConfig = DeclarativeParticipantConfig(),
    trafficAccounting: TrafficAccountingConfig = TrafficAccountingConfig(),
) extends LocalNodeConfig
    with BaseParticipantConfig
    with ConfigDefaults[Option[DefaultPorts], ParticipantNodeConfig] {
  override def nodeTypeName: String = "participant"

  override def clientAdminApi: ClientConfig = adminApi.clientConfig

  def clientLedgerApi: ClientConfig = ledgerApi.clientConfig

  def toRemoteConfig: RemoteParticipantConfig =
    RemoteParticipantConfig(
      adminApi.clientConfig,
      ledgerApi.clientConfig,
      ledgerJsonApi = httpLedgerApi.clientConfig,
    )

  override def withDefaults(
      ports: Option[DefaultPorts]
  ): ParticipantNodeConfig =
    ports
      .fold(this)(ports =>
        this
          .focus(_.ledgerApi.internalPort)
          .modify(ports.ledgerApiPort.setDefaultPort)
          .focus(_.adminApi.internalPort)
          .modify(ports.participantAdminApiPort.setDefaultPort)
          .focus(_.httpLedgerApi.internalPort)
          .modify(ports.jsonLedgerApiPort.setDefaultPort)
      )
      .focus(_.replication)
      .modify(ReplicationConfig.withDefaultO(storage, _))
}

/** Participant features configuration
  *
  * @param deprecated
  *   Feature flags to re-enable deprecated endpoints until their removal.
  */
final case class ParticipantFeaturesConfig(
    deprecated: DeprecatedApiConfig = DeprecatedApiConfig()
)

/** Configuration to connect the console to a participant running remotely.
  *
  * @param adminApi
  *   the configuration to connect the console to the remote admin api
  * @param ledgerApi
  *   the configuration to connect the console to the remote ledger api
  * @param ledgerJsonApi
  *   optional configuration to connect the console to the remote ledger JSON API; expected to be
  *   defined when the remote participant exposes a JSON API endpoint that the console should
  *   access, and left as None otherwise
  * @param token
  *   optional bearer token to use on the ledger-api and the admin-api if jwt authorization is
  *   enabled
  * @param adminApiToken
  *   if defined replaces `token` in admin-api calls
  */
final case class RemoteParticipantConfig(
    adminApi: FullClientConfig,
    ledgerApi: FullClientConfig,
    ledgerJsonApi: Option[JsonClientConfig] = None,
    token: Option[Confidential[String]] = None,
    adminApiToken: Option[Confidential[String]] = None,
    httpHealth: Option[HttpHealthServerConfig] = None,
) extends BaseParticipantConfig {
  override def clientAdminApi: ClientConfig = adminApi
  override def clientLedgerApi: ClientConfig = ledgerApi
  override def httpHealthClientConfig: Option[HttpHealthServerConfig] = httpHealth
}

/** Canton configuration case class to pass-through configuration options to the ledger api server
  *
  * @param address
  *   ledger api server host name.
  * @param internalPort
  *   ledger api server port.
  * @param tls
  *   tls configuration setting from ledger api server.
  * @param authServices
  *   type of authentication services used by ledger-api server. If empty, we use a wildcard.
  *   Otherwise, the first service response that does not say "unauthenticated" will be used.
  * @param adminTokenConfig
  *   configuration to grant admin access when presented by a client on the ledger api
  * @param jwtTimestampLeeway
  *   leeway parameters for JWTs
  * @param keepAliveServer
  *   keep-alive configuration for ledger api requests
  * @param maxInboundMessageSize
  *   maximum inbound message size on the ledger api
  * @param rateLimit
  *   limit the ledger api server request rates based on system metrics
  * @param postgresDataSource
  *   config for ledger api server when using postgres
  * @param databaseConnectionTimeout
  *   database connection timeout
  * @param indexService
  *   configurations pertaining to the ledger api server's internal "index service"
  * @param stringInterning
  *   configurations pertaining to the ledger api server's string interning
  * @param commandService
  *   configurations pertaining to the ledger api server's "command service"
  * @param userManagementService
  *   configurations pertaining to the ledger api server's "user management service"
  * @param partyManagementService
  *   configurations pertaining to the ledger api server's "party management service"
  * @param packageService
  *   configurations pertaining to the ledger api server's "package service"
  * @param managementServiceTimeout
  *   ledger api server management service maximum duration. Duration has to be finite as the ledger
  *   api server uses java.time.duration that does not support infinite scala durations.
  * @param enableCommandInspection
  *   enable command inspection service over the ledger api
  * @param identityProviderManagement
  *   configurations pertaining to the ledger api server's "identity provider management service"
  * @param interactiveSubmissionService
  *   config for interactive submission service over the ledger api
  */
final case class LedgerApiServerConfig(
    address: String = "127.0.0.1",
    internalPort: Option[Port] = None,
    tls: Option[TlsServerConfig] = None,
    authServices: Seq[AuthServiceConfig] = Seq.empty,
    adminTokenConfig: AdminTokenConfig = AdminTokenConfig(),
    jwtTimestampLeeway: Option[JwtTimestampLeeway] = None,
    keepAliveServer: Option[LedgerApiKeepAliveServerConfig] = Some(
      LedgerApiKeepAliveServerConfig()
    ),
    maxInboundMessageSize: NonNegativeInt = ServerConfig.defaultMaxInboundMessageSize,
    maxInboundMetadataSize: NonNegativeInt = ServerConfig.defaultMaxInboundMetadataSize,
    override val flowControlWindow: Option[PositiveInt] = ServerConfig.defaultFlowControlWindow,
    override val initialFlowControlWindow: Option[PositiveInt] =
      ServerConfig.defaultInitialFlowControlWindow,
    maxConcurrentCallsPerConnection: NonNegativeInt =
      ServerConfig.defaultMaxConcurrentCallsPerConnection,
    rateLimit: Option[RateLimitingConfig] = Some(DefaultRateLimit),
    postgresDataSource: PostgresDataSourceConfig = PostgresDataSourceConfig(),
    databaseConnectionTimeout: config.NonNegativeFiniteDuration =
      LedgerApiServerConfig.DefaultDatabaseConnectionTimeout,
    indexService: LedgerIndexServiceConfig = LedgerIndexServiceConfig(),
    stringInterning: StringInterningConfig = StringInterningConfig(),
    commandService: CommandServiceConfig = CommandServiceConfig(),
    userManagementService: UserManagementServiceConfig = UserManagementServiceConfig(),
    partyManagementService: PartyManagementServiceConfig = PartyManagementServiceConfig(),
    packageService: PackageServiceConfig = PackageServiceConfig(),
    updateService: UpdateServiceConfig = UpdateServiceConfig(),
    stateService: StateServiceConfig = StateServiceConfig(),
    managementServiceTimeout: config.NonNegativeFiniteDuration =
      LedgerApiServerConfig.DefaultManagementServiceTimeout,
    enableCommandInspection: Boolean = true,
    identityProviderManagement: IdentityProviderManagementConfig =
      LedgerApiServerConfig.DefaultIdentityProviderManagementConfig,
    interactiveSubmissionService: InteractiveSubmissionServiceConfig =
      InteractiveSubmissionServiceConfig.Default,
    topologyAwarePackageSelection: TopologyAwarePackageSelectionConfig =
      TopologyAwarePackageSelectionConfig.Default,
    maxTokenLifetime: config.NonNegativeDuration = config.NonNegativeDuration(5.minutes),
    jwksCacheConfig: JwksCacheConfig = JwksCacheConfig(),
    limits: Option[ActiveRequestLimitsConfig] = None,
    sizeLimits: LedgerApiSizeLimitsConfig = LedgerApiSizeLimitsConfig(),
) extends ServerConfig // We can't currently expose enterprise server features at the ledger api anyway
    {
  override val name: String = "ledger-api"
  lazy val clientConfig: FullClientConfig =
    FullClientConfig(address, port, tls.map(_.clientConfig))

  override def sslContext: Option[SslContext] =
    tls.map(CantonServerBuilder.sslContext(_))

  override def serverCertChainFile: Option[PemFileOrString] =
    tls.map(_.certChainFile)

}

object LedgerApiServerConfig {

  private val DefaultManagementServiceTimeout: config.NonNegativeFiniteDuration =
    config.NonNegativeFiniteDuration.ofMinutes(2L)
  private val DefaultDatabaseConnectionTimeout: config.NonNegativeFiniteDuration =
    config.NonNegativeFiniteDuration.ofSeconds(30)
  private val DefaultIdentityProviderManagementConfig: IdentityProviderManagementConfig =
    ApiServiceOwner.DefaultIdentityProviderManagementConfig
  val DefaultRateLimit: RateLimitingConfig =
    RateLimitingConfig.Default.copy(
      maxApiServicesQueueSize = 20000,
      // The two options below are to turn off memory based rate limiting by default
      maxUsedHeapSpacePercentage = 100,
      minFreeHeapSpaceBytes = 0,
    )
}

/** Optional ledger api time service configuration for demo and testing only */
sealed trait TestingTimeServiceConfig
object TestingTimeServiceConfig {

  /** A variant of [[TestingTimeServiceConfig]] with the ability to read and monotonically advance
    * ledger time
    */
  case object MonotonicTime extends TestingTimeServiceConfig
}

/** General participant node parameters
  *
  * @param adminWorkflow
  *   Configuration options for Canton admin workflows
  * @param maxUnzippedDarSize
  *   maximum allowed size of unzipped DAR files (in bytes) the participant can accept for
  *   uploading. Defaults to 1GB.
  * @param batching
  *   Various parameters that control batching related behavior
  * @param ledgerApiServer
  *   ledger api server parameters
  *
  * The following specialized participant node performance tuning parameters may be grouped once a
  * more final set of configs emerges.
  * @param minimumProtocolVersion
  *   The minimum protocol version that this participant will speak when connecting to a
  *   synchronizer
  * @param devVersionSupport
  *   If set to true, will allow the participant to connect to a synchronizer with dev protocol
  *   version, it will turn on Daml LF dev version, and applies the dev database schema, which does
  *   not provide data continuity and must not be used in production.
  * @param alphaVersionSupport
  *   If set to true, will allow the participant to connect to a synchronizer with alpha protocol
  *   version.
  * @param dontWarnOnDeprecatedPV
  *   If true, then this participant will not emit a warning when connecting to a sequencer using a
  *   deprecated protocol version (such as 2.0.0).
  * @param warnIfOverloadedFor
  *   If all incoming commands have been rejected due to PARTICIPANT_BACKPRESSURE during this
  *   interval, the participant will log a warning.
  * @param journalGarbageCollectionDelay
  *   How much time to delay the canton journal garbage collection
  * @param journalGarbageCollectionMinimumGap
  *   The minimum gap in observed sequencing times between two journal garbage collection runs.
  * @param disableUpgradeValidation
  *   Disable the package upgrade verification on DAR upload
  * @param enableStrictDarValidation
  *   Enables the throwing of an error if lf>2.2 and the dar is not self-sufficient (i.e. throw an
  *   error if the set of included packages does not equal the set of imported packages). Normally,
  *   packages produced by damlc targeting 2.2 or above are self-sufficient. If set to false, errors
  *   are logged as warning instead.
  * @param packageMetadataView
  *   Initialization parameters for the package metadata in-memory store.
  * @param alphaOnlinePartyReplicationSupport
  *   Enables online party replication. DO NOT ENABLE IN PRODUCTION!
  * @param activationFrequencyForWarnAboutConsistencyChecks
  *   controls how often warning messages about
  *   [[com.digitalasset.canton.config.CantonParameters.enableAdditionalConsistencyChecks]] being
  *   enabled are logged, measured in the number of contract activations during a single connection
  *   to a synchronizer. Used only for database storage.
  * @param doNotAwaitOnCheckingIncomingCommitments
  *   Enable fully asynchronous checking of incoming commitments. This may result in some incoming
  *   commitments not being checked in case of crashes or HA failovers.
  * @param commitmentAsynchronousInitialization
  *   Enables asynchronous initialization of the ACS commitment processor. This speeds up
  *   reconnection to a synchronizer at the expense of potentially increased memory and resource
  *   consumption while the initialization is running in the background.
  * @param commitmentCheckpointInterval
  *   Checkpoint interval for commitments. Smaller intervals lead to less resource-intensive crash
  *   recovery, at the cost of more frequent DB writing of checkpoints. Regardless of this
  *   checkpoint interval, checkpointing is also performed at reconciliation interval boundaries.
  * @param commitmentMismatchDebugging
  *   Enables fine-grained logs of the changes the ACS commitment processor applies. It also enables
  *   consistency checks in the ACS commitment processor. Should only be enabled for debugging
  *   purposes, and never in prod.
  * @param commitmentProcessorNrAcsChangesBehindToTriggerCatchUp
  *   Optional parameter tuning how aggressively the participant's ACS commitment processor can
  *   catch up when it needs to process many ACS changes. If None, the standard catch-up settings
  *   apply, i.e., the processor catches up if it's behind in processing incoming commitments and
  *   commitment computation is slow. If set, the participant triggers catch-up if it's behind in
  *   processing incoming commitments, and it's behind in processing ACS changes, regardless of
  *   whether its commitment computation is slow or not.
  * @param autoSyncProtocolFeatureFlags
  *   When true (default), protocol feature flags will be automatically updated when the node
  *   connects to a synchronizer.
  * @param enableAllLedgerApiReassignments
  *   Determines how ACS imports and the repair service add and purge commands are represented on
  *   the Ledger API. Reassignment counters are preserved in both cases.
  *   - false (Default): Contracts with a zero reassignment counter are represented as
  *     Created/Archive events, contracts with a non-zero reassignment counter are represented as
  *     Assigned/Unassigned events.
  *   - true: All contracts are represented as Assigned/Unassigned events.
  *
  * Note: From protocol version 37, Assigned and Unassigned event will be emitted when processing
  * reassignments messages from the synchronizer regardless of the value of
  * enableAllLedgerApiReassignments.
  * @param crashAfterFailedValidation
  *   If true (default), the participant crashes when it detects a protocol violation that a correct
  *   node cannot cause, such as an approved request whose activeness check failed locally. The
  *   corresponding `SyncServiceAlarm` is logged either way. Temporary, until availability under
  *   attack is supported.
  * @param validateLegacyContractsV11
  *   Enables an extra validation for contracts with contract id version V11, in transactions as
  *   well as in reassignments. Reassignments are only validated on synchronizers whose protocol
  *   version supports it. Keep this enabled in production.
  * @param connectToSynchronizersOnStartup
  *   If true, connects to synchronizers that have manualConnect=false on startup. Default: true.
  *   Has impact only if manual-start is false.
  * @param acsCommitments
  *   Configuration options for ACS commitments
  * @param acsReplicationSupport
  *   ACS replication config.
  * @param enableCantonAcsConsistencyChecks
  *   Enables additional consistency checks for the Canton ACS store. This is an expensive operation
  *   and should only be enabled for testing and debugging purposes.
  */
final case class ParticipantNodeParameterConfig(
    adminWorkflow: AdminWorkflowConfig = AdminWorkflowConfig(),
    maxUnzippedDarSize: Int = 1024 * 1024 * 1024,
    batching: ParticipantBatchingConfig = ParticipantBatchingConfig(),
    caching: ParticipantCachingConfigs = ParticipantCachingConfigs(),
    stores: ParticipantStoreConfig = ParticipantStoreConfig(),
    minimumProtocolVersion: Option[ParticipantProtocolVersion] = Some(
      ParticipantProtocolVersion(ProtocolVersion.minimum)
    ),
    devVersionSupport: Boolean = false,
    alphaVersionSupport: Boolean = false,
    betaVersionSupport: Boolean = false,
    dontWarnOnDeprecatedPV: Boolean = false,
    warnIfOverloadedFor: Option[config.NonNegativeFiniteDuration] = Some(
      config.NonNegativeFiniteDuration.ofSeconds(20)
    ),
    ledgerApiServer: LedgerApiServerParametersConfig = LedgerApiServerParametersConfig(),
    engine: CantonEngineConfig = CantonEngineConfig(),
    journalGarbageCollectionDelay: config.NonNegativeFiniteDuration =
      config.NonNegativeFiniteDuration.ofSeconds(0),
    journalGarbageCollectionMinimumGap: config.PositiveFiniteDuration =
      config.PositiveFiniteDuration.ofMinutes(30),
    disableUpgradeValidation: Boolean = false,
    enableStrictDarValidation: Boolean = true,
    watchdog: Option[WatchdogConfig] = None,
    packageMetadataView: PackageMetadataViewConfig = PackageMetadataViewConfig(),
    commandProgressTracker: CommandProgressTrackerConfig = CommandProgressTrackerConfig(),
    alphaOnlinePartyReplicationSupport: Option[AlphaOnlinePartyReplicationConfig] = None,
    activationFrequencyForWarnAboutConsistencyChecks: Long = 1000,
    reassignmentsConfig: ReassignmentsConfig = ReassignmentsConfig(),
    doNotAwaitOnCheckingIncomingCommitments: Boolean = false,
    commitmentAsynchronousInitialization: Boolean = false,
    commitmentCheckpointInterval: config.PositiveDurationSeconds =
      config.PositiveDurationSeconds.ofMinutes(1),
    commitmentMismatchDebugging: Boolean = false,
    commitmentProcessorNrAcsChangesBehindToTriggerCatchUp: Option[PositiveInt] = None,
    commitmentReduceParallelism: NonNegativeInt = NonNegativeInt.one,
    commitmentUseDbSnapshotForParticipantLookup: Boolean = false,
    autoSyncProtocolFeatureFlags: Boolean = true,
    // TODO(#37616): Update the ScalaDoc note when removing support for PV=36
    enableAllLedgerApiReassignments: Boolean = false,
    crashAfterFailedValidation: Boolean = true,
    lsu: LsuConfig = LsuConfig(),
    validateLegacyContractsV11: Boolean = true,
    connectToSynchronizersOnStartup: Boolean = true,
    acsCommitments: AcsCommitmentConfig = AcsCommitmentConfig(),
    acsReplicationSupport: Option[AcsReplicationConfig] = Some(AcsReplicationConfig()),
    enableCantonAcsConsistencyChecks: Boolean = false,
) extends LocalNodeParametersConfig

/** Config for the ACS commitment processing pipeline.
  *
  * @param disableOldAcsCommitmentProcessor
  *   whether the old ACS commitment processor should be disabled. Default is on new protocol
  *   versions. Does not have any effect on protocol versions 38 and above.
  * @param maxNumUpdatesBetweenCheckpoints
  *   the maximum number of acs updates after which a checkpoint should be written. Default is
  *   100000.
  * @param counterpartyBatchSize
  *   how many counterparties get their digest updated at a time in case of a local party onboarding
  *   or offboarding. With the assumption that a party may have a lot of counterparties, but each
  *   counterparty is only hosted on a small number of participants, this parameter essentially
  *   limits how many digests are loaded into memory: `numDigestsInMemory = counterPartyBatchSize *
  *   hostingParticipantsOfCounterparties`. Default is 1000.
  * @param tracing
  *   the tracing mode. Default is disabled.
  * @param receivedCommitmentValidationParallelism
  *   the number of parallel threads to use for verifying incoming commitments. Default is 1.
  * @param reinitializingJournalTombstonesBatchSize
  *   the number of digest updates in a batch during the ACS digest reinitializing process. Default
  *   is 1000.
  * @param sender
  *   the settings for the [[com.digitalasset.canton.participant.commitment.AcsCommitmentSender]]
  *   class. They currently include:
  *   - max batch size (default is 100)
  *   - parallelism (default is 10)
  * @param useSequentialDigestAccumulator
  *   whether to use the sequential or the batching digest accumulator. Default is true.
  * @param loadBatching
  *   the batching config for loading digests in the digest accumulator.
  * @param maxNumLoadedDigests
  *   the maximum number of digests that may be loaded into memory during processing. Default is
  *   10000.
  * @param digestUpdatePersistenceBatchFactor
  *   the maximum size of digest update batches is calculated by multiplying `maxNumLoadedDigests *
  *   digestUpdatePersistenceBatchFactor`. Default is 2.
  * @param digestLoadParallelism
  *   The maximum number of concurrently buffered reads for loading digests. Default is 1000. If
  *   [[com.digitalasset.canton.participant.config.AcsCommitmentConfig.loadBatching]] enables
  *   batching, this number should be at least as large as the batch size times the batch
  *   parallelism; otherwise batches will not be filled up. If batching is disabled, this number
  *   directly controls the number of parallel DB reads and should therefore be much smaller.
  * @param digestComputeParallelism
  *   The maximum number of parallel digest computations. Default is 8.
  * @param digestPipelineBufferSize
  *   The size of intermediate buffers in the digest processor pipeline. If the size is 0, no
  *   buffers are added. These buffers implicitly increase the `digestLoadParallelism` by twice the
  *   configured size. Default is 0.
  * @param matchingParallelism
  *   the maximum number of parallel processing of received ACS commitments for matching against
  *   locally computed commitments. Default is 20.
  * @param contractChangeClassificationBatchSize
  *   the maximum number of batched contract change classifications. Should be at most
  *   `maxNumLoadedDigests`. Default is 100. These classifications can be batched in 3 situations:
  *   - When processing an
  *     [[com.digitalasset.canton.ledger.participant.state.InternalIndexService.AcsUpdate.AcsChangeUpdate]]
  *   - When ingesting active contracts during reinitialization
  *   - When ingesting active contracts while processing a locally onboarded party
  * @param contractChangeClassificationParallelism
  *   the number of concurrent contract change classifications when loading the ACS for parties.
  *   Default is 8.
  * @param classificationParallelism
  *   the number of concurrent ACS update classifications. Default is 8.
  * @param acsFetchParallelism
  *   the number of concurrent acs streams that are prepared. This counteracts the high fixed cost
  *   of establishing an ACS stream for many parties. The ACS stream of the first batch of
  *   counterparties is fully consumed before the pipeline starts to consume the ACS stream of the
  *   second batch of counterparties.
  * @param maxParallelActiveIdQueries
  *   the number of parallel queries to fetch the IDs of active contracts. The higher the
  *   parallelism, the higher the potential load on the DB. Default is 12.
  * @param maxParallelPayloadCreateQueries
  *   the number of parallel queries to fetch the contract payload of active contracts. The * higher
  *   the parallelism, the higher the potential load on the DB. Default is 6.
  */
@nowarn("cat=deprecation")
final case class AcsCommitmentConfig(
    disableOldAcsCommitmentProcessor: Option[AcsCommitmentConfig.DisableOldAcsCommitmentProcessor] =
      None,
    maxNumUpdatesBetweenCheckpoints: PositiveInt = PositiveInt.tryCreate(100_000),
    counterpartyBatchSize: PositiveInt = PositiveInt.tryCreate(1000),
    tracing: AcsDigestTracingMode = AcsDigestTracingMode.Disabled,
    receivedCommitmentValidationParallelism: PositiveInt = PositiveInt.tryCreate(1),
    reinitializingJournalTombstonesBatchSize: PositiveInt = PositiveInt.tryCreate(1000),
    sender: AcsCommitmentSenderConfig = AcsCommitmentSenderConfig(),
    consistencyCheck: AcsCommitmentConsistencyCheckConfig = AcsCommitmentConsistencyCheckConfig(),
    periodStore: AcsCommitmentPeriodConfig = AcsCommitmentPeriodConfig(),
    useSequentialDigestAccumulator: Boolean = false,
    loadBatching: BatchAggregatorConfig = BatchAggregatorConfig(),
    maxNumLoadedDigests: PositiveInt = PositiveInt.tryCreate(10_000),
    digestUpdatePersistenceBatchFactor: PositiveInt = PositiveInt.two,
    digestLoadParallelism: PositiveInt = PositiveInt.tryCreate(1000),
    digestComputeParallelism: PositiveInt = PositiveInt.tryCreate(8),
    digestPipelineBufferSize: NonNegativeInt = NonNegativeInt.zero,
    matchingParallelism: PositiveInt = PositiveInt.tryCreate(20),
    contractChangeClassificationBatchSize: PositiveInt = PositiveInt.tryCreate(100),
    contractChangeClassificationParallelism: PositiveInt = PositiveInt.tryCreate(8),
    classificationParallelism: PositiveInt = PositiveInt.tryCreate(8),
    acsFetchParallelism: PositiveInt = PositiveInt.tryCreate(16),
    maxParallelActiveIdQueries: PositiveInt = PositiveInt.tryCreate(12),
    maxParallelPayloadCreateQueries: PositiveInt = PositiveInt.tryCreate(6),
) {
  private[canton] def doDisableOldAcsCommitmentProcessor
      : AcsCommitmentConfig.DisableOldAcsCommitmentProcessor =
    disableOldAcsCommitmentProcessor.getOrElse(
      AcsCommitmentConfig.DisableOldAcsCommitmentProcessor.OnNewProtocolVersions
    )
}

object AcsCommitmentConfig {

  /** Determines the protocol versions for which the old ACS commitment processor is disabled */
  sealed trait DisableOldAcsCommitmentProcessor extends Product with Serializable
  object DisableOldAcsCommitmentProcessor {

    /** The ACS commitment processor is disabled for all protocol versions. Do not use in
      * production!
      */
    case object Always extends DisableOldAcsCommitmentProcessor

    /** The ACS commitment processor is disabled on protocol versions that support the new
      * commitments.
      */
    @deprecated("This flag is equivalent to Always.", since = "3.8.0")
    case object OnNewProtocolVersions extends DisableOldAcsCommitmentProcessor

    /** The ACS commitment processor is running on all protocol versions up to PV 37 inclusive */
    case object Never extends DisableOldAcsCommitmentProcessor

    @nowarn("cat=deprecation")
    private[canton] def isOldProcessorEnabled(
        state: DisableOldAcsCommitmentProcessor,
        protocolVersion: ProtocolVersion,
    ): Boolean =
      state match {
        case Always => false
        case Never => protocolVersion < ProtocolVersion.v38
        case OnNewProtocolVersions => protocolVersion < ProtocolVersion.v36
      }
  }
}

/** Config for [[com.digitalasset.canton.participant.commitment.AcsCommitmentSender]]
  *
  * @param maxBatchSize
  *   the max number of envelopes that will be put in a submission request.
  * @param parallelism
  *   the number of parallel threads to use when parallelism is used (at the moment signing messages
  *   only). Default is 10.
  * @param minSendDelayFraction
  *   the fraction of the reconciliation interval to minimally delay the sending of a commitment
  *   beyond the period end. Default is 0.
  * @param maxSendDelayFraction
  *   The fraction of the reconciliation interval to maximally delay the sending of a commitment
  *   beyond the period end. If the commitment production is delayed, this fraction may be exceeded.
  *   Default is 0.9.
  */
final case class AcsCommitmentSenderConfig(
    maxBatchSize: PositiveInt = AcsCommitmentSenderConfig.defaultMaxBatchSize,
    parallelism: PositiveInt = AcsCommitmentSenderConfig.defaultParallelism,
    maxRetryDelay: config.NonNegativeFiniteDuration =
      AcsCommitmentSenderConfig.defaultMaxRetryDelay,
    minSendDelayFraction: Double = AcsCommitmentSenderConfig.defaultMinSendDelayFraction,
    maxSendDelayFraction: Double = AcsCommitmentSenderConfig.defaultMaxSendDelayFraction,
)

object AcsCommitmentSenderConfig {
  val defaultMaxBatchSize: PositiveInt = PositiveInt.tryCreate(100)
  val defaultParallelism: PositiveInt = PositiveInt.tryCreate(10)
  val defaultMaxRetryDelay: config.NonNegativeFiniteDuration =
    config.NonNegativeFiniteDuration(FiniteDuration(10, TimeUnit.SECONDS))
  val defaultMinSendDelayFraction: Double = 0.0d
  val defaultMaxSendDelayFraction: Double = 0.9d
}

/** @param journalSnapshotQueryLimit
  *   The limit (page size) passed to the
  *   [[com.digitalasset.canton.participant.store.AcsDigestStore.DigestJournal#snapshot]] when
  *   retrieving ACS digest updates continously. Default is 100.
  */
final case class AcsCommitmentConsistencyCheckConfig(
    journalSnapshotQueryLimit: PositiveInt =
      AcsCommitmentConsistencyCheckConfig.defaultJournalSnapshotQueryLimit
)

object AcsCommitmentConsistencyCheckConfig {
  val defaultJournalSnapshotQueryLimit: PositiveInt = PositiveInt.tryCreate(100)
}

final case class AcsCommitmentPeriodConfig(
    writerPageSize: PositiveInt = AcsCommitmentPeriodConfig.defaultWriterPageSize
)

object AcsCommitmentPeriodConfig {
  lazy val defaultWriterPageSize: PositiveInt = PositiveInt.tryCreate(100)
}

/** Config for LSU.
  *
  * @param automaticallyPerformLsu
  *   Whether to automatically perform LSU. Default is true.
  * @param lsuRetry
  *   Config for the retries of the LSU operation. Retries are done aggressively.
  *
  * @param sequencerIdsRetrievalRetry
  *   Config for the retries of the task that fetches the sequencer ids.
  * @param purgeObsoleteTopology
  *   Config for purging of the topology store of the old physical synchronizer id, after the LSU is
  *   complete. Default: no purging.
  */
final case class LsuConfig(
    // TODO(#25344): check whether this should be removed
    automaticallyPerformLsu: Boolean = true,
    lsuRetry: ExponentialBackoffConfig = ExponentialBackoffConfig(
      initialDelay = config.NonNegativeFiniteDuration.ofMillis(200),
      maxDelay = config.NonNegativeDuration.ofSeconds(5),
      maxRetries = Int.MaxValue,
    ),
    handshake: LsuHandshake = LsuHandshake(),
    sequencerIdsRetrievalRetry: ExponentialBackoffConfig = ExponentialBackoffConfig(
      initialDelay = config.NonNegativeFiniteDuration.ofSeconds(10),
      maxDelay = config.NonNegativeDuration.ofSeconds(30),
      maxRetries = Int.MaxValue,
    ),
    purgeObsoleteTopology: Option[PurgeConfig] = None,
)

/** Config for the handshake with the successor.
  *
  * @param retry
  *   Config for the retries of the handshake prior to LSU. Retries are infrequent since the
  *   handshake runs as a non-urgent background task.
  * @param minimumDuration
  *   If defined: after a successful handshake, will continue to perform handshake with the
  *   sequencers for the specified duration. Should not be too big (in the order of a few seconds).
  * @param periodicCheck
  *   Duration between two checks whether the wait should be interrupted. Has an impact only if the
  *   following two conditions hold:
  *   - minimumDuration is non-empty
  *   - is smaller than minimumDuration
  */
final case class LsuHandshake(
    retry: ExponentialBackoffConfig = ExponentialBackoffConfig(
      initialDelay = config.NonNegativeFiniteDuration.ofMinutes(1),
      maxDelay = config.NonNegativeDuration.ofMinutes(5),
      maxRetries = Int.MaxValue,
    ),
    minimumDuration: Option[config.NonNegativeFiniteDuration] = Some(
      config.NonNegativeFiniteDuration.ofSeconds(5)
    ),
    periodicCheck: config.NonNegativeFiniteDuration = config.NonNegativeFiniteDuration.ofSeconds(1),
)

/** Control incremental purges
  *
  * @param chunkSize
  *   The amount of data that should be removed per purge iteration.
  * @param cron
  *   A cron expression, defining when the purges can take place
  * @param maxDuration
  *   Once triggered, the amount of time to repeatedly purge chunks, before having to wait for the
  *   next cron-defined trigger.
  */
final case class PurgeConfig(
    chunkSize: PositiveInt = PurgeConfig.DefaultChunkSize,
    cron: String = PurgeConfig.DefaultCron,
    maxDuration: config.PositiveFiniteDuration = PurgeConfig.DefaultMaxDuration,
    purgeableStoresListValidity: config.NonNegativeFiniteDuration =
      config.NonNegativeFiniteDuration.ofMinutes(1),
)

object PurgeConfig {
  private val DefaultChunkSize: PositiveInt = PositiveInt.tryCreate(1000)
  private val DefaultCron: String = "0 0 0 * * ?" // Daily on the stroke of midnight
  private val DefaultMaxDuration: config.PositiveFiniteDuration =
    config.PositiveFiniteDuration.ofMinutes(30)
}

/** Parameters for the participant node's stores
  *
  * @param pruningMetricUpdateInterval
  *   How frequently to update the `max-event-age` pruning progress metric in the background. A
  *   setting of None disables background metric updating.
  */
final case class ParticipantStoreConfig(
    pruningMetricUpdateInterval: Option[config.PositiveDurationSeconds] =
      config.PositiveDurationSeconds.ofHours(1L).some,
    journalPruning: JournalPruningConfig = JournalPruningConfig(),
    safeToPruneCommitmentState: Option[SafeToPruneCommitmentState] = None,
)

/** Control background journal pruning
  *
  * During processing, Canton will keep some data in journals (contract keys, active contracts).
  * These journals can be pruned in order to reclaim space.
  *
  * Background pruning is initiated by the ACS commitment processor once a commitment interval has
  * been completed. Therefore, pruning can't run more frequently than the reconciliation interval of
  * a synchronizer.
  *
  * @param targetBatchSize
  *   The target batch size for pruning. The actual batch size will evolve under load.
  * @param initialInterval
  *   The initial interval size for pruning
  * @param maxBuckets
  *   The maximum number of buckets used for any pruning interval
  * @param maxItemsExpectedToPrunePerBatch
  *   The maximum on the number of items expected to prune per batch. Implemented by select stores
  *   (e.g. ActiveContractStore) to help motivate database filtered index selection. Should be at
  *   least an order of magnitude larger than targetBatchSize to not interfere with dynamic
  *   bucketing after a participant node has been inactive for a while, but not excessively large to
  *   discourage scanning the entire table.
  */
final case class JournalPruningConfig(
    targetBatchSize: PositiveInt = JournalPruningConfig.DefaultTargetBatchSize,
    initialInterval: config.NonNegativeFiniteDuration = JournalPruningConfig.DefaultInitialInterval,
    maxBuckets: PositiveInt = JournalPruningConfig.DefaultMaxBuckets,
    maxItemsExpectedToPrunePerBatch: PositiveInt =
      JournalPruningConfig.DefaultMaxItemsExpectedToPrunePerBatch,
) {
  def toInternal: PrunableByTimeParameters =
    PrunableByTimeParameters(
      targetBatchSize,
      initialInterval = initialInterval.toInternal,
      maxBuckets = maxBuckets,
      maxItemsExpectedToPrunePerBatch = maxItemsExpectedToPrunePerBatch,
    )
}

object JournalPruningConfig {

  private val DefaultTargetBatchSize = PositiveInt.tryCreate(5000)
  private val DefaultInitialInterval = config.NonNegativeFiniteDuration.ofSeconds(5)
  private val DefaultMaxBuckets = PositiveInt.tryCreate(100)
  private val DefaultMaxItemsExpectedToPrunePerBatch = PositiveInt.tryCreate(100000)
}

/** Parameters for the ledger api server
  *
  * @param contractIdSeeding
  *   test-only way to override the contract-id seeding scheme. Must be Strong in production (and
  *   Strong is the default). Only configurable to reduce the amount of secure random numbers
  *   consumed by tests and to avoid flaky timeouts during continuous integration. **This parameter
  *   is deprecated and no longer used** (see `ledgerApiServerParametersConfigReader` in
  *   CantonConfig.scala). The seeding is now always of the `Strong` type.
  * @param indexer
  *   parameters how the participant populates the index db used to serve the ledger api
  * @param tokenExpiryGracePeriodForStreams
  *   grace periods for streams that postpone termination beyond the JWT expiry
  */
final case class LedgerApiServerParametersConfig(
    contractIdSeeding: Seeding = Seeding.Strong, // TODO(i33818): Remove
    indexer: IndexerConfig = IndexerConfig(),
    tokenExpiryGracePeriodForStreams: Option[config.NonNegativeDuration] = None,
    contractLoader: ContractLoaderConfig = ContractLoaderConfig(),
)

/** Parameters to control batch loading during phase 1 / interpretation
  *
  * @param maxQueueSize
  *   how many parallel lookups can be queued before we start to backpressure loading
  * @param maxBatchSize
  *   how many contract lookups to batch together
  * @param parallelism
  *   how many parallel contract lookup requests should be sent to the db when prepopulating the
  *   cache
  */
final case class ContractLoaderConfig(
    maxQueueSize: PositiveInt = ContractLoaderConfig.defaultMaxQueueSize,
    maxBatchSize: PositiveInt = ContractLoaderConfig.defaultMaxBatchSize,
    parallelism: PositiveInt = ContractLoaderConfig.defaultMaxParallelism,
)

object ContractLoaderConfig {
  private val defaultMaxQueueSize: PositiveInt = PositiveInt.tryCreate(10000)
  private val defaultMaxBatchSize: PositiveInt = PositiveInt.tryCreate(50)
  private val defaultMaxParallelism: PositiveInt = PositiveInt.tryCreate(5)
}

/** Parameters for the Online Party Replication (OnPR) alpha preview feature
  *
  * @param target
  *   target participant specific configuration
  * @param testFileImportInterceptor
  *   test-only configuration to inject during ACS file import.
  */
final case class AlphaOnlinePartyReplicationConfig(
    target: AlphaOnlinePartyReplicationTargetConfig = AlphaOnlinePartyReplicationTargetConfig(),
    testFileImportInterceptor: Option[AcsReplicationConfig.TestInterceptor] = None,
)

/** Target participant specific online party replication configuration.
  *
  * @param pauseSynchronizerIndexingDuringPartyReplication
  *   whether to pause the indexer during online party replication.
  */
final case class AlphaOnlinePartyReplicationTargetConfig(
    pauseSynchronizerIndexingDuringPartyReplication: Boolean = false
)

/** Parameters of the ACS Replication feature.
  *
  * @param source
  *   source participant specific configuration.
  * @param target
  *   target participant specific configuration.
  * @param testInterceptor
  *   test-only configuration to inject ProgrammableSequencer-style behavior during ACS replication
  *   protocol processing.
  */
final case class AcsReplicationConfig(
    source: AcsReplicationSourceConfig = AcsReplicationSourceConfig(),
    target: AcsReplicationTargetConfig = AcsReplicationTargetConfig(),
    testInterceptor: Option[AcsReplicationConfig.TestInterceptor] = None,
)

object AcsReplicationConfig {

  /** The AcsReplicator supports adding a test interceptor for manipulating behavior during tests.
    * This is used for delaying and/or dropping messages to verify the behavior in abnormal
    * scenarios in a deterministic way. It is not expected to be used at runtime in any capacity and
    * is not possible to set through pureconfig.
    */
  type TestInterceptor = () => AcsReplicationTestInterceptor

  val defaultAcsBatchSizeSentBySource: PositiveInt = PositiveInt.tryCreate(100)
  val defaultAcsBatchSizeRequestedByTarget: PositiveInt = PositiveInt.tryCreate(1000)
}

/** Parameters of the ACS Replication source participant.
  *
  * @param acsBatchSize
  *   the number of ACS contracts sent by the source participant in a single AcsBatch message.
  * @param acsReaderMaxQueueSize
  *   the maximum number of ACS contracts prefetched in memory by the source participant ACS reader
  *   so that they are ready to be sent to the target participant when requested. Must be at least
  *   as large as acsBatchSize to prevent becoming stuck and preserve to ability to fetch at least
  *   one ACS batch.
  */
final case class AcsReplicationSourceConfig(
    acsBatchSize: PositiveInt = defaultAcsBatchSizeSentBySource,
    acsReaderMaxQueueSize: PositiveInt = defaultAcsBatchSizeRequestedByTarget,
)

/** Parameters of the ACS Replication target participant.
  *
  * @param acsBatchSize
  *   the number of ACS contracts requested by the target participant at a time.
  * @param disableAcsDigestSourceSignatureValidation
  *   by default the target validates the source participant signature of the ACS digest. This
  *   allows to disable signature verification.
  */
final case class AcsReplicationTargetConfig(
    acsBatchSize: PositiveInt = defaultAcsBatchSizeRequestedByTarget,
    disableAcsDigestSourceSignatureValidation: Boolean = false,
)
