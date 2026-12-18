// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration

import cats.syntax.option.*
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.RequireTypes.{
  NonNegativeInt,
  NonNegativeLong,
  Port,
  PositiveInt,
}
import com.digitalasset.canton.config.StartupMemoryCheckConfig.ReportingLevel
import com.digitalasset.canton.config.StorageConfig.Memory
import com.digitalasset.canton.config.{
  NonNegativeFiniteDuration as _,
  PositiveFiniteDuration as _,
  *,
}
import com.digitalasset.canton.console.FeatureFlag
import com.digitalasset.canton.crypto.{SigningAlgorithmSpec, SigningKeySpec}
import com.digitalasset.canton.http.{JsonApiConfig, WebsocketConfig}
import com.digitalasset.canton.participant.config.{
  AcsCommitmentConfig,
  AcsReplicationConfig,
  AcsReplicationSourceConfig,
  AcsReplicationTargetConfig,
  AlphaOnlinePartyReplicationConfig,
  AlphaOnlinePartyReplicationTargetConfig,
  ParticipantNodeConfig,
  RemoteParticipantConfig,
  TestingTimeServiceConfig,
}
import com.digitalasset.canton.platform.apiserver.SeedService
import com.digitalasset.canton.platform.indexer.IndexerConfig.AchsConfig
import com.digitalasset.canton.sequencing.client.SequencerClientConfig
import com.digitalasset.canton.synchronizer.mediator.MediatorNodeConfig
import com.digitalasset.canton.synchronizer.sequencer.SequencerConfig.BftSequencer
import com.digitalasset.canton.synchronizer.sequencer.config.{
  SequencerChannelConfig,
  SequencerNodeConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.{BlockSequencerConfig, SequencerConfig}
import com.digitalasset.canton.time.{NonNegativeFiniteDuration, PositiveFiniteDuration}
import com.digitalasset.canton.version.{ParticipantProtocolVersion, ProtocolVersion}
import com.digitalasset.canton.{BaseTest, UniquePortGenerator, config}
import com.digitalasset.nonempty.NonEmpty
import com.typesafe.config.ConfigValueFactory
import monocle.macros.syntax.lens.*
import monocle.macros.{GenLens, GenPrism}
import org.slf4j.LoggerFactory

import scala.concurrent.duration.*
import scala.util.Random

/** Utilities for transforming instances of [[CantonConfig]]. A transform itself is merely a
  * function of the signature {{{CantonEnterpriseConfig => CantonEnterpriseConfig}}}, abbreviated as
  * [[ConfigTransform]]; this object provides helpers for transforming particular synchronizer or
  * participant instances, or all of them. It also provides a set of transforms that will be run for
  * every integration test using [[BaseIntegrationTest]] unless
  * [[EnvironmentDefinition.clearConfigTransforms]] is called.
  */
object ConfigTransforms {

  sealed trait ConfigNodeType extends Product with Serializable
  object ConfigNodeType {
    case object Sequencer extends ConfigNodeType
    case object Mediator extends ConfigNodeType
    case object Participant extends ConfigNodeType
  }

  def applyMultiple(transforms: Seq[ConfigTransform])(
      config: CantonConfig
  ): CantonConfig =
    transforms.foldLeft(config) { case (cfg, transform) => transform(cfg) }

  /** A shared unique port instance to allow every test in a test run to assign unique ports. */
  val globallyUniquePorts: ConfigTransform =
    uniquePorts(UniquePortGenerator.next)

  def setProtocolVersion(pv: ProtocolVersion): Seq[ConfigTransform] = {
    def configTransformsWhen(predicate: Boolean)(transforms: => Seq[ConfigTransform]) =
      if (predicate) transforms else Seq()

    val enableDev = configTransformsWhen(pv.isDev)(enableDevVersionSupport)
    val enableAlpha = configTransformsWhen(pv.isAlpha)(enableAlphaVersionSupport)
    val enableBeta = configTransformsWhen(pv.isBeta)(setBetaSupport(true))

    val deprecatedPVWarning = if (pv.isDeprecated) dontWarnOnDeprecatedPV else Seq()

    val updateParticipants = Seq(
      updateAllParticipantConfigs_(
        _.focus(_.parameters.minimumProtocolVersion)
          // Set a minimum protocol version only when not already configured
          .modify(_.orElse(Some(ParticipantProtocolVersion(pv))))
      )
    )

    updateParticipants ++ enableDev ++ enableAlpha ++ enableBeta ++ deprecatedPVWarning
  }

  val protocolVersionTransforms: Seq[ConfigTransform] = setProtocolVersion(
    BaseTest.testedProtocolVersion
  )

  private lazy val nightlyExpensiveTest = {
    val tmp = sys.env.get("CANTON_ENABLE_EXPENSIVE_CHECKS").map(_.toLowerCase).contains("true")
    if (tmp) {
      LoggerFactory
        .getLogger(getClass)
        .info(
          "CANTON_ENABLE_EXPENSIVE_CHECKS is set. Enabling more expensive checks."
        )
    }
    tmp
  }

  private lazy val mlDsaDefaultSigning = {
    val enabled = sys.env.get("CANTON_ML_DSA_DEFAULT_SIGNING").map(_.toLowerCase).contains("true")
    if (enabled) {
      LoggerFactory
        .getLogger(getClass)
        .info(
          "CANTON_ML_DSA_DEFAULT_SIGNING is set. Using ML-DSA-65 as the default signing scheme."
        )
    }
    enabled
  }

  def toggleTopologyStateConsistencyChecks(enable: Boolean): ConfigTransform =
    ConfigTransforms
      .updateAllParticipantConfigs_(
        _.focus(_.topology.enableTopologyStateCacheConsistencyChecks)
          .replace(enable)
      )
      .compose(
        ConfigTransforms.updateAllMediatorConfigs_(
          _.focus(_.topology.enableTopologyStateCacheConsistencyChecks)
            .replace(enable)
        )
      )
      .compose(
        ConfigTransforms.updateAllSequencerConfigs_(
          _.focus(_.topology.enableTopologyStateCacheConsistencyChecks)
            .replace(enable)
        )
      )

  def toggleCantonAcsConsistencyChecks(enable: Boolean): ConfigTransform =
    ConfigTransforms.updateAllParticipantConfigs_(
      _.focus(_.parameters.enableCantonAcsConsistencyChecks).replace(enable)
    )

  val increaseTimeoutsInCI: ConfigTransform = if (BaseTest.isRunningInCI) {
    // Ensure that bounded timeouts are large enough to avoid spurious failures in CI due to resource starvation
    _.focus(_.parameters.timeouts.console.bounded)
      .replace(config.NonNegativeDuration.tryFromDuration(2.minutes))
      .focus(_.parameters.timeouts.console.ping)
      .replace(config.NonNegativeDuration.tryFromDuration(1.minutes))
      .focus(_.parameters.timeouts.console.testingBong)
      .replace(config.NonNegativeDuration.tryFromDuration(2.minutes))
      .focus(_.parameters.timeouts.processing.shutdownNetwork)
      .replace(config.NonNegativeDuration.tryFromDuration(30.seconds))
      .focus(_.parameters.timeouts.processing.sequencerInfo)
      .replace(config.NonNegativeDuration.tryFromDuration(60.seconds))
      .focus(_.parameters.timeouts.processing.slowFutureWarn)
      .replace(config.NonNegativeDuration.tryFromDuration(15.seconds))
      .focus(_.monitoring.logging.delayLoggingThreshold)
      .replace(config.NonNegativeFiniteDuration.ofMinutes(2))
  } else ConfigTransforms.identity

  /** Config transforms to apply to heavy-weight tests using an [[EnvironmentDefinition]]. For
    * example, these transforms should be applied to toxiproxy tests.
    */
  val heavyTestDefaults: Seq[ConfigTransform] =
    (increaseTimeoutsInCI +: protocolVersionTransforms) ++
      Seq(
        ConfigTransforms.enableAchs,
        ConfigTransforms.uniqueH2DatabaseNames,
        ConfigTransforms.globallyUniquePorts,
        ConfigTransforms.enableAdvancedCommands(FeatureFlag.Preview),
        ConfigTransforms.enableAdvancedCommands(FeatureFlag.Testing),
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.parameters.adminWorkflow.bongTestMaxLevel)
            .replace(NonNegativeInt.tryCreate(20))
            .focus(_.parameters.engine.enableAdditionalConsistencyChecks)
            .replace(true)
        ),
        toggleTopologyStateConsistencyChecks(nightlyExpensiveTest),
        toggleCantonAcsConsistencyChecks(nightlyExpensiveTest),
        _.focus(_.parameters.enableAdditionalConsistencyChecks)
          .replace(true)
          .focus(_.monitoring.logging.logSlowFutures)
          .replace(true)
          .focus(_.monitoring.logging.capSlowFuturesLoggingAtInfo)
          .replace(true),
        enableSlowQueryLogging(),
        // turn off the warning message. can't set to None as None will simply be omitted
        // when writing the configuration for the external node tests
        _.focus(_.monitoring.logging.api.warnBeyondLoad).replace(Some(10000)),
        // disable exit on fatal error in tests
        ConfigTransforms.setExitOnFatalFailures(false),
        // tests must be able to observe security alarms without the participant crashing
        ConfigTransforms.setCrashAfterFailedValidation(false),
        // Safe-to-prune checks rely on the indexer streams signalling offset advancements even if there is no activity.
        ConfigTransforms.setIdleStreamOffsetCheckpointTimeout(
          config.NonNegativeFiniteDuration.ofSeconds(1)
        ),
      )

  lazy val dontWarnOnDeprecatedPV: Seq[ConfigTransform] = Seq(
    updateAllSequencerConfigs_(
      _.focus(_.parameters.dontWarnOnDeprecatedPV).replace(true)
    ),
    updateAllMediatorConfigs_(
      _.focus(_.parameters.dontWarnOnDeprecatedPV).replace(true)
    ),
    updateAllParticipantConfigs_(
      _.focus(_.parameters.dontWarnOnDeprecatedPV).replace(true)
    ),
  )

  lazy val lowerMaxNumUpdatesBetweenDigestCheckpoints: ConfigTransform =
    updateAllParticipantConfigs_(
      // Let's change the maxNumUpdatesBetweenCheckpoints to a very small value,
      // so we always have a meaningful checkpoint (close to the ledger end)
      // for AcsDigestConsistencyChecker
      _.focus(_.parameters.acsCommitments.maxNumUpdatesBetweenCheckpoints)
        .replace(PositiveInt.one)
    )

  /** Disable the old acs commitment processor if the testedProtocolVersion meets or exceeds
    * ProtocolVersion.v36.
    */
  lazy val disableOldAcsCommitmentProcessor: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.acsCommitments.disableOldAcsCommitmentProcessor)
        .replace(Some(AcsCommitmentConfig.DisableOldAcsCommitmentProcessor.Always))
    )

  // TODO(#35107) remove after all tests work without this config transformation
  lazy val enableOldAcsCommitmentProcessor: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.acsCommitments.disableOldAcsCommitmentProcessor)
        .replace(Some(AcsCommitmentConfig.DisableOldAcsCommitmentProcessor.Never))
    )

  def setAcsCommitmentSendDelay(min: Double, max: Double): ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.acsCommitments.sender)
        .modify(_.copy(minSendDelayFraction = min, maxSendDelayFraction = max))
    )

  lazy val enableInteractiveSubmissionTransforms: ConfigTransform =
    ConfigTransforms
      .updateAllParticipantConfigs_(
        _.focus(_.ledgerApi.interactiveSubmissionService.enableVerboseHashing)
          .replace(true)
      )
      .compose(
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.topology.broadcastBatchSize).replace(PositiveInt.one)
        )
      )

  /** Allow all preview and experimental features without compatibility guarantees
    */
  lazy val enableNonStandardConfig: ConfigTransform = setNonStandardConfig(true)

  /** Allow downloading private keys from the nodes */
  lazy val enableKeyDownload: ConfigTransform =
    _.focus(_.parameters.enableKeyDownload).replace(true)

  /** Enable/disable all preview and experimental features without compatibility guarantees
    *
    * @param enable
    * @return
    */
  def setNonStandardConfig(enable: Boolean): ConfigTransform =
    _.focus(_.parameters.nonStandardConfig).replace(enable)

  def enableExperimentalExecutionConductor: Seq[ConfigTransform] =
    Seq(
      setNonStandardConfig(true),
      updateAllParticipantConfigs_(
        _.focus(_.parameters.engine.enableExperimentalExecutionConductor).replace(true)
      ),
    )

  private def setGlobalDevVersionSupport(enable: Boolean): ConfigTransform =
    _.focus(_.parameters.devVersionSupport).replace(enable)

  private def setGlobalAlphaVersionSupport(enable: Boolean): ConfigTransform =
    _.focus(_.parameters.alphaVersionSupport).replace(enable)

  private def setGlobalBetaVersionSupport(enable: Boolean): ConfigTransform =
    _.focus(_.parameters.betaVersionSupport).replace(enable)

  def setExitOnFatalFailures(enable: Boolean): ConfigTransform =
    _.focus(_.parameters.exitOnFatalFailures).replace(enable)

  def setCrashAfterFailedValidation(enable: Boolean): ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.crashAfterFailedValidation).replace(enable)
    )

  def setDevVersionSupport(enable: Boolean): Seq[ConfigTransform] = Seq(
    setNonStandardConfig(enable),
    setGlobalDevVersionSupport(enable),
    updateAllParticipantConfigs_(
      _.focus(_.parameters.devVersionSupport)
        .replace(enable)
    ),
  )

  def enableParticipantsDevVersionSupport(
      participantNames: String*
  ): Seq[ConfigTransform] = participantNames.map {
    updateParticipantConfig(_)(_.focus(_.parameters.devVersionSupport).replace(true))
  }

  def enableSequencersDevVersionSupport(
      sequencerNames: String*
  ): Seq[ConfigTransform] = sequencerNames.map {
    updateSequencerConfig(_)(_.focus(_.parameters.devVersionSupport).replace(true))
  }

  def enableMediatorsDevVersionSupport(
      mediatorNames: String*
  ): Seq[ConfigTransform] = mediatorNames.map {
    updateMediatorConfig(_)(_.focus(_.parameters.devVersionSupport).replace(true))
  }

  def setAlphaVersionSupport(enable: Boolean): Seq[ConfigTransform] = Seq(
    setNonStandardConfig(enable),
    setGlobalAlphaVersionSupport(enable),
    updateAllParticipantConfigs_(
      _.focus(_.parameters.alphaVersionSupport)
        .replace(enable)
    ),
  )

  def enableParticipantsAlphaVersionSupport(
      participantNames: String*
  ): Seq[ConfigTransform] = participantNames.map {
    updateParticipantConfig(_)(_.focus(_.parameters.alphaVersionSupport).replace(true))
  }

  def enableSequencersAlphaVersionSupport(
      sequencerNames: String*
  ): Seq[ConfigTransform] = sequencerNames.map {
    updateSequencerConfig(_)(_.focus(_.parameters.alphaVersionSupport).replace(true))
  }

  def enableMediatorsAlphaVersionSupport(
      mediatorNames: String*
  ): Seq[ConfigTransform] = mediatorNames.map {
    updateMediatorConfig(_)(_.focus(_.parameters.alphaVersionSupport).replace(true))
  }

  def setBetaSupport(enable: Boolean): Seq[ConfigTransform] =
    Seq(
      setGlobalBetaVersionSupport(enable),
      updateAllParticipantConfigs_(
        _.focus(_.parameters.betaVersionSupport)
          .replace(enable)
      ),
    )

  def setStartupMemoryReportLevel(level: ReportingLevel): ConfigTransform =
    _.focus(_.parameters.startupMemoryCheckConfig).replace(StartupMemoryCheckConfig(level))

  lazy val enableDevVersionSupport: Seq[ConfigTransform] = setDevVersionSupport(true)
  lazy val enableAlphaVersionSupport: Seq[ConfigTransform] = setAlphaVersionSupport(
    true
  )

  /** Turns on TEA accounting (not enforcement) on all participants. Used under
    * CANTON_TEST_EXTERNAL_PARTIES so integration tests exercise the traffic accounting path without
    * rejecting submissions.
    */
  lazy val enableTrafficAccounting: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.trafficAccounting.enabled)
        .replace(true)
        .focus(_.trafficAccounting.enforceCostOnSubmissions)
        .replace(false)
    )

  /** Turns TEA off on all participants. Use to override [[enableTrafficAccounting]] for tests that
    * need the base set of Ledger API services without the optional traffic service.
    */
  lazy val disableTrafficAccounting: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.trafficAccounting.enabled).replace(false)
    )

  /** Default transforms to apply to tests using a [[EnvironmentDefinition]]. Covers the primary
    * ways that distinct concurrent environments may unintentionally collide.
    */
  val defaults: Seq[ConfigTransform] =
    heavyTestDefaults ++
      Seq[ConfigTransform](
        // Make unbounded durations bounded for integration tests
        _.focus(_.parameters.timeouts.console.unbounded)
          .replace(config.NonNegativeDuration.tryFromDuration(3.minutes))
          .focus(_.parameters.timeouts.processing.unbounded)
          .replace(config.NonNegativeDuration.tryFromDuration(3.minutes)),

        // Hypothesis (yves-da): increase teardown timeouts to prevent flaky CI failures caused by resource starvation.
        // During environment teardown, all nodes (and their Postgres connections) are closed concurrently.
        // On shared CI runners, creates a massive I/O and CPU spike.
        // Increase `shutdownProcessing` to prevent internal flush tasks (e.g., sequencer-client-flush-sync)
        // from breaching the default 10s limit, and bump the outer `closing` timeout to respect the timeout hierarchy.
        _.focus(_.parameters.timeouts.processing.shutdownProcessing)
          .replace(config.NonNegativeDuration.tryFromDuration(1.minute))
          .focus(_.parameters.timeouts.processing.closing) // More time to close `ManagedNodes`
          .replace(config.NonNegativeDuration.tryFromDuration(2.minute)),

        // Increasing here the default timeout for providing more room for DB Servers under test load to provide a new connection
        ConfigTransforms.modifyAllStorageConfigs { (_, _, storageConfig) =>
          val newConnectionTimeout = config.NonNegativeFiniteDuration.ofSeconds(30)
          storageConfig match {
            case memConfig: StorageConfig.Memory =>
              // NB: later storage plugins may use this value in the actual postgres / h2 configuration
              memConfig.focus(_.parameters.connectionTimeout).replace(newConnectionTimeout)
            case pgConfig: DbConfig.Postgres =>
              pgConfig.focus(_.parameters.connectionTimeout).replace(newConnectionTimeout)
            case h2Config: DbConfig.H2 =>
              h2Config.focus(_.parameters.connectionTimeout).replace(newConnectionTimeout)
          }
        },
        ConfigTransforms.setSigningKeys(
          if (sys.env.get("SESSION_SIGNING_KEYS_ENABLED").contains("true"))
            SessionSigningKeysConfig.enabled
          else SessionSigningKeysConfig.disabled
        ),
        setMlDsaDefaultSigningSchemeOnNodes,
        ConfigTransforms.setAcsCommitmentSendDelay(0.0d, 0.0d),
        lowerMaxNumUpdatesBetweenDigestCheckpoints,
        disableOldAcsCommitmentProcessor,
        enableTrafficAccounting,
      )

  lazy val clearMinimumProtocolVersion: Seq[ConfigTransform] =
    Seq(
      ConfigTransforms.updateAllParticipantConfigs_(
        _.focus(_.parameters.minimumProtocolVersion).replace(None)
      )
    )

  val allDefaultsButGloballyUniquePorts: Seq[ConfigTransform] =
    defaults.filter(_ != globallyUniquePorts)

  def identity: ConfigTransform = Predef.identity

  /** Update a canton config to assign port numbers from the given `startingPort` to all
    * synchronizers and participants
    */
  def uniquePorts(nextPort: => Port): ConfigTransform = {
    val updatedParticipants = updateAllParticipantConfigs_(
      _.focus(_.ledgerApi.internalPort)
        .replace(nextPort.some)
        .focus(_.adminApi.internalPort)
        .replace(nextPort.some)
        .focus(_.httpLedgerApi.internalPort)
        .replace(nextPort.some)
        .focus(_.monitoring.grpcHealthServer)
        .modify(_.map(_.copy(internalPort = nextPort.some)))
        .focus(_.monitoring.httpHealthServer)
        .modify(_.map(_.copy(port = nextPort)))
    )

    val updatedSequencers = updateAllSequencerConfigs_(
      _.focus(_.publicApi.internalPort)
        .replace(nextPort.some)
        .focus(_.adminApi.internalPort)
        .replace(nextPort.some)
        .focus(_.monitoring.grpcHealthServer)
        .modify(_.map(_.copy(internalPort = nextPort.some)))
        .focus(_.monitoring.httpHealthServer)
        .modify(_.map(_.copy(port = nextPort)))
    )

    val updatedMediators = updateAllMediatorConfigs_(
      _.focus(_.adminApi.internalPort)
        .replace(nextPort.some)
        .focus(_.monitoring.grpcHealthServer)
        .modify(_.map(_.copy(internalPort = nextPort.some)))
        .focus(_.monitoring.httpHealthServer)
        .modify(_.map(_.copy(port = nextPort)))
    )

    updatedSequencers compose updatedMediators compose updatedParticipants
  }

  def modifyAllStorageConfigs(
      storageConfigModifier: (
          ConfigNodeType,
          String,
          StorageConfig,
      ) => StorageConfig
  ): ConfigTransform =
    updateAllParticipantConfigs { (nodeName, cfg) =>
      cfg.focus(_.storage).modify(storageConfigModifier(ConfigNodeType.Participant, nodeName, _))
    } compose updateAllSequencerConfigs { (nodeName, cfg) =>
      cfg
        .focus(_.storage)
        .modify(storageConfigModifier(ConfigNodeType.Sequencer, nodeName, _))
        .focus(_.sequencer)
        .modify(
          GenPrism[SequencerConfig, BftSequencer].modify(
            _.focus(_.config.storage).modify(
              _.map(
                storageConfigModifier(ConfigNodeType.Sequencer, nodeName, _)
              )
            )
          )
        )
    } compose updateAllMediatorConfigs { (nodeName, cfg) =>
      cfg.focus(_.storage).modify(storageConfigModifier(ConfigNodeType.Mediator, nodeName, _))
    }

  /** Replace all storage settings with in-memory stores */
  def allInMemory: ConfigTransform =
    modifyAllStorageConfigs((_, _, _) => StorageConfig.Memory())

  /** Use the given crypto config on all nodes with `nodeFilter(name)`.
    */
  def setCrypto(
      cryptoConfig: CryptoConfig,
      nodeFilter: String => Boolean = _ => true,
  ): ConfigTransform =
    updateAllParticipantConfigs {
      case (name, config) if nodeFilter(name) => config.focus(_.crypto).replace(cryptoConfig)
      case (_, config) => config
    } compose updateAllSequencerConfigs {
      case (name, config) if nodeFilter(name) => config.focus(_.crypto).replace(cryptoConfig)
      case (_, config) => config
    } compose updateAllMediatorConfigs {
      case (name, config) if nodeFilter(name) => config.focus(_.crypto).replace(cryptoConfig)
      case (_, config) => config
    }

  /** Use the given session signing keys config on all nodes with `nodeFilter(name)`.
    */
  def setSigningKeys(
      sessionSigningKeysConfig: SessionSigningKeysConfig,
      nodeFilter: String => Boolean = _ => true,
  ): ConfigTransform =
    updateAllParticipantConfigs {
      case (name, config) if nodeFilter(name) =>
        config.focus(_.crypto.sessionSigningKeys).replace(sessionSigningKeysConfig)
      case (_, config) => config
    } compose updateAllSequencerConfigs {
      case (name, config) if nodeFilter(name) =>
        config.focus(_.crypto.sessionSigningKeys).replace(sessionSigningKeysConfig)
      case (_, config) => config
    } compose updateAllMediatorConfigs {
      case (name, config) if nodeFilter(name) =>
        config.focus(_.crypto.sessionSigningKeys).replace(sessionSigningKeysConfig)
      case (_, config) => config
    }

  /** Removes the ML-DSA-65 default signing scheme set by `CANTON_ML_DSA_DEFAULT_SIGNING`, so that a
    * node falls back to the provider default.
    *
    * @param crypto
    *   The crypto config of the node.
    */
  def dropMlDsaDefaultSigningScheme(crypto: CryptoConfig): CryptoConfig =
    if (
      mlDsaDefaultSigning &&
      crypto.signing.algorithms.default.contains(SigningAlgorithmSpec.MlDsa65) &&
      crypto.signing.keys.default.contains(SigningKeySpec.MlDsa65)
    )
      crypto
        .focus(_.signing.algorithms.default)
        .replace(None)
        .focus(_.signing.keys.default)
        .replace(None)
    else crypto

  /** Use ML-DSA-65 as the default signing key and algorithm spec if `CANTON_ML_DSA_DEFAULT_SIGNING`
    * is set, the config configures neither default, allows ML-DSA-65 and has no encrypted private
    * key store.
    *
    * @param crypto
    *   The crypto config to update.
    */
  def setMlDsaDefaultSigningScheme(crypto: CryptoConfig): CryptoConfig =
    if (
      mlDsaDefaultSigning &&
      crypto.signing.algorithms.default.isEmpty &&
      crypto.signing.keys.default.isEmpty &&
      crypto.signing.algorithms.allowed.forall(_.contains(SigningAlgorithmSpec.MlDsa65)) &&
      crypto.signing.keys.allowed.forall(_.contains(SigningKeySpec.MlDsa65)) &&
      crypto.privateKeyStore.encryption.isEmpty
    )
      crypto
        .focus(_.signing.algorithms.default)
        .replace(Some(SigningAlgorithmSpec.MlDsa65))
        .focus(_.signing.keys.default)
        .replace(Some(SigningKeySpec.MlDsa65))
    else crypto

  /** Applies [[setMlDsaDefaultSigningScheme]] to all nodes. */
  def setMlDsaDefaultSigningSchemeOnNodes: ConfigTransform =
    updateAllParticipantConfigs_(_.focus(_.crypto).modify(setMlDsaDefaultSigningScheme))
      .compose(updateAllSequencerConfigs_(_.focus(_.crypto).modify(setMlDsaDefaultSigningScheme)))
      .compose(updateAllMediatorConfigs_(_.focus(_.crypto).modify(setMlDsaDefaultSigningScheme)))

  /** Configure the environment with static time */
  def useStaticTime: ConfigTransform = {
    val newDelayLoggingThreshold = config.NonNegativeFiniteDuration.ofDays(1000)
    val newSequencedEventProcessingBound = config.NonNegativeDuration.ofDays(1000)
    val mainUpdates: ConfigTransform =
      _.focus(_.parameters.clock)
        .replace(ClockConfig.SimClock)
        // set to arbitrary large periods as we're not using a real clock
        .focus(_.monitoring.logging.delayLoggingThreshold)
        .replace(newDelayLoggingThreshold)
        .focus(_.parameters.timeouts.processing.sequencedEventProcessingBound)
        .replace(newSequencedEventProcessingBound)

    val sequencerWriteBound = updateAllSequencerConfigs_(
      // set token expiration interval to large value
      // keeping it too low will mean that when you advance the clock by e.g. one hour
      // the auth token will be removed and some send async requests will bounce randomly.
      // unfortunately, some of the retry logic would depend on time advancing which isn't
      // given in our integration test
      _.focus(_.publicApi.maxTokenExpirationInterval)
        .replace(config.NonNegativeFiniteDuration.ofDays(10000))
    )

    val disableSessionKeys =
      ConfigTransforms.setSigningKeys(SessionSigningKeysConfig.disabled)

    // Disable retries so that failed pings won't run forever
    val disablePingRetries = setPingRetries(false)

    mainUpdates compose sequencerWriteBound compose disableSessionKeys compose disablePingRetries
  }

  /** Set the `sequencerInfo` timeout value. Using a small value can help making some tests faster.
    */
  def setSequencerInfoTimeout(duration: Duration): ConfigTransform =
    _.focus(_.parameters.timeouts.processing.sequencerInfo)
      .replace(config.NonNegativeDuration.tryFromDuration(duration))

  def setPingRetries(enabled: Boolean): ConfigTransform = updateAllParticipantConfigs_(
    _.focus(_.parameters.adminWorkflow.retries).replace(enabled)
  )

  /** Enable the testing time service in the ledger API */
  def useTestingTimeService: ParticipantNodeConfig => ParticipantNodeConfig =
    _.focus(_.testingTime).replace(Some(TestingTimeServiceConfig.MonotonicTime))

  def generateUniqueH2DatabaseName(nodeName: String): String = {
    val dbPrefix = Random.alphanumeric.take(8).map(_.toLower).mkString
    s"${dbPrefix}_$nodeName"
  }

  def withUniqueDbName(
      nodeName: String,
      storageConfig: StorageConfig,
  ): StorageConfig =
    storageConfig match {
      case h2: DbConfig.H2 =>
        // Make sure that each environment and its database names are unique by generating a random prefix
        val dbName = generateUniqueH2DatabaseName(nodeName)
        h2.copy(config =
          h2.config.withValue(
            "url",
            ConfigValueFactory.fromAnyRef(
              s"jdbc:h2:mem:$dbName;MODE=PostgreSQL;LOCK_TIMEOUT=10000;DB_CLOSE_DELAY=-1"
            ),
          )
        )
      case x => x
    }

  def uniqueH2DatabaseNames: ConfigTransform =
    modifyAllStorageConfigs((_, nodeName, config) => withUniqueDbName(nodeName, config))

  def updateParticipantConfig(participantName: String)(
      update: ParticipantNodeConfig => ParticipantNodeConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig
        .focus(_.participants)
        .index(InstanceName.tryCreate(participantName))
        .modify(update)

  def updateAllParticipantConfigs_(
      update: ParticipantNodeConfig => ParticipantNodeConfig
  ): ConfigTransform =
    updateAllParticipantConfigs((_, participantConfig) => update(participantConfig))

  def updateAllCryptoConfigs_(update: CryptoConfig => CryptoConfig): ConfigTransform =
    updateAllParticipantConfigs((_, participantConfig) =>
      participantConfig.focus(_.crypto).modify(update)
    ).compose(
      updateAllSequencerConfigs((_, sequencerConfig) =>
        sequencerConfig.focus(_.crypto).modify(update)
      )
    ).compose(
      updateAllMediatorConfigs((_, mediatorConfig) => mediatorConfig.focus(_.crypto).modify(update))
    )

  def updateAllParticipantConfigs(
      update: (String, ParticipantNodeConfig) => ParticipantNodeConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig
        .focus(_.participants)
        .modify(_.map { case (pName, pConfig) => (pName, update(pName.unwrap, pConfig)) })

  def updateRemoteParticipantConfig(remoteParticipantName: String)(
      update: RemoteParticipantConfig => RemoteParticipantConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig
        .focus(_.remoteParticipants)
        .index(InstanceName.tryCreate(remoteParticipantName))
        .modify(update)

  def updateSequencerConfig(name: String)(
      update: SequencerNodeConfig => SequencerNodeConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig.focus(_.sequencers).index(InstanceName.tryCreate(name)).modify(update)

  def updateAllSequencerConfigs(
      update: (String, SequencerNodeConfig) => SequencerNodeConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig
        .focus(_.sequencers)
        .modify(_.map { case (sName, sConfig) => (sName, update(sName.unwrap, sConfig)) })

  def updateAllSequencerConfigs_(
      update: SequencerNodeConfig => SequencerNodeConfig
  ): ConfigTransform =
    updateAllSequencerConfigs((_, config) => update(config))

  def updateMediatorConfig(name: String)(
      update: MediatorNodeConfig => MediatorNodeConfig
  ): ConfigTransform = cantonConfig =>
    cantonConfig.focus(_.mediators).index(InstanceName.tryCreate(name)).modify(update)

  def updateAllMediatorConfigs_(
      update: MediatorNodeConfig => MediatorNodeConfig
  ): ConfigTransform =
    updateAllMediatorConfigs((_, config) => update(config))

  def updateAllMediatorConfigs(
      update: (String, MediatorNodeConfig) => MediatorNodeConfig
  ): ConfigTransform =
    cantonConfig =>
      cantonConfig
        .focus(_.mediators)
        .modify(_.map { case (pName, pConfig) => (pName, update(pName.unwrap, pConfig)) })

  def updateAllSequencerClientConfigs(
      update: (ConfigNodeType, String, SequencerClientConfig) => SequencerClientConfig
  ): ConfigTransform =
    updateAllParticipantConfigs((name, config) =>
      config.focus(_.sequencerClient).modify(update(ConfigNodeType.Participant, name, _))
    ).compose(
      updateAllMediatorConfigs((name, config) =>
        config.focus(_.sequencerClient).modify(update(ConfigNodeType.Mediator, name, _))
      )
    ).compose(
      updateAllSequencerConfigs((name, config) =>
        config.focus(_.sequencerClient).modify(update(ConfigNodeType.Sequencer, name, _))
      )
    )

  def updateAllSequencerClientConfigs_(
      update: SequencerClientConfig => SequencerClientConfig
  ): ConfigTransform =
    updateAllSequencerClientConfigs((_, _, config) => update(config))

  /** Re-enables the deprecated scope-only JWTs (tokens with a scope but no audience) on the Ledger
    * API and on the admin API of every node.
    */
  // TODO (i#33090): remove together with the scope-only token format
  def enableScopeOnlyJwt: ConfigTransform =
    _.focus(_.features.deprecated.enableScopeOnlyJwt).replace(true)

  def enableAdvancedCommands(
      featureFlag: FeatureFlag
  ): ConfigTransform =
    cfg =>
      featureFlag match {
        case FeatureFlag.Preview => cfg.focus(_.features.enablePreviewCommands).replace(true)
        case FeatureFlag.Testing => cfg.focus(_.features.enableTestingCommands).replace(true)
        case FeatureFlag.Repair => cfg.focus(_.features.enableRepairCommands).replace(true)
        case FeatureFlag.Stable =>
          throw new IllegalArgumentException("Stable commands are already enabled")
      }

  /** Configures auto-init option for all nodes.
    *
    * @param identity
    *   controls how the node identity (prefix of the unique identifier) is determined.
    * @param listNodeNamesO
    *   the list of nodes to apply the new configuration to. If None it applies the transformation
    *   to all nodes.
    */
  private def setAutoInit(
      identity: IdentityConfig,
      autoGenerateTopologyTxsAndKeys: Boolean,
      listNodeNamesO: Option[Set[String]],
  ) =
    updateAllSequencerConfigs { case (name, config) =>
      listNodeNamesO match {
        case Some(listNodeNames) if listNodeNames.contains(name) =>
          config
            .focus(_.init.identity)
            .replace(identity)
            .focus(_.init.generateTopologyTransactionsAndKeys)
            .replace(autoGenerateTopologyTxsAndKeys)
        case _ => config
      }
    }
      .compose(updateAllMediatorConfigs { case (name, config) =>
        listNodeNamesO match {
          case Some(listNodeNames) if listNodeNames.contains(name) =>
            config
              .focus(_.init.identity)
              .replace(identity)
              .focus(_.init.generateTopologyTransactionsAndKeys)
              .replace(autoGenerateTopologyTxsAndKeys)
          case _ => config
        }
      })
      .compose(updateAllParticipantConfigs { case (name, config) =>
        listNodeNamesO match {
          case Some(listNodeNames) if listNodeNames.contains(name) =>
            config
              .focus(_.init.identity)
              .replace(identity)
              .focus(_.init.generateTopologyTransactionsAndKeys)
              .replace(autoGenerateTopologyTxsAndKeys)
          case _ => config
        }
      })

  def disableAutoInit(listNodeNames: Set[String]): ConfigTransform =
    setAutoInit(IdentityConfig.Manual, autoGenerateTopologyTxsAndKeys = false, Some(listNodeNames))

  /** For performance tests...
    */
  def disableAdditionalConsistencyChecks: ConfigTransform =
    toggleTopologyStateConsistencyChecks(false)
      .compose(toggleCantonAcsConsistencyChecks(false))
      .compose(_.focus(_.parameters.enableAdditionalConsistencyChecks).replace(false))

  def setParticipantMaxConnections(maxConnections: PositiveInt): ConfigTransform =
    modifyAllStorageConfigs { (nodeType, _, config) =>
      nodeType match {
        case ConfigNodeType.Participant =>
          config match {
            case dbConfig: ModifiableDbConfig[?] =>
              dbConfig.modify(parameters =
                dbConfig.parameters.focus(_.maxConnections).replace(Some(maxConnections))
              )
            case _: Memory => sys.error(s"Cannot set max connections for in-memory storage")
          }
        case _ =>
          config
      }
    }

  def setStorageQueueSize(queueSize: Int): ConfigTransform =
    modifyAllStorageConfigs { (_, _, config) =>
      config match {
        case dbConfig: ModifiableDbConfig[?] =>
          dbConfig.modify(config =
            config.config.withValue("queueSize", ConfigValueFactory.fromAnyRef(queueSize))
          )
        case _: Memory => sys.error(s"Cannot set storage queue size for in-memory storage")
      }
    }

  def updatePruningBatchSize(batchSize: PositiveInt): ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.batching.maxPruningBatchSize)
        .replace(batchSize)
        .focus(_.parameters.batching.ledgerApiPruningBatchSize)
        .replace(batchSize)
    )

  def updateMediatorPruningBatchSize(batchSize: PositiveInt): ConfigTransform =
    updateAllMediatorConfigs_(
      _.focus(_.mediator.pruning.maxPruningBatchSize).replace(batchSize)
    )

  def updateCommitmentCheckpointInterval(
      interval: PositiveDurationSeconds
  ): ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.commitmentCheckpointInterval)
        .replace(interval)
    )

  def updateAllBlockSequencerConfigs(
      updateBlockSequencerConfig: BlockSequencerConfig => BlockSequencerConfig
  ): ConfigTransform = {
    def update: SequencerConfig => SequencerConfig = {
      case x: SequencerConfig.BftSequencer =>
        x.focus(_.block).modify(updateBlockSequencerConfig)
      case x => x
    }
    updateAllSequencerConfigs_(_.focus(_.sequencer).modify(update))
  }

  def updateSynchronizerTimeTrackerConfigs_(
      update: SynchronizerTimeTrackerConfig => SynchronizerTimeTrackerConfig
  ): ConfigTransform =
    updateAllSequencerConfigs_(
      _.focus(_.timeTracker).modify(update)
    ) compose updateAllMediatorConfigs_(
      _.focus(_.timeTracker).modify(update)
    )

  def updateSynchronizerTimeTrackerInterval(interval: NonNegativeFiniteDuration): ConfigTransform =
    updateSynchronizerTimeTrackerConfigs_(
      _.focus(_.minObservationDuration).replace(interval.toConfig)
    )

  def updateSequencerClientAcknowledgementInterval(
      interval: NonNegativeFiniteDuration
  ): ConfigTransform =
    updateAllSequencerClientConfigs_(_.focus(_.acknowledgementInterval).replace(interval.toConfig))

  def updateMaxDeduplicationDurations(
      maxDeduplicationDuration: java.time.Duration
  ): ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.init.ledgerApi.maxDeduplicationDuration)
        .replace(config.NonNegativeFiniteDuration(maxDeduplicationDuration))
    )

  def setPassiveCheckPeriodMediators(
      passiveCheckPeriod: config.PositiveFiniteDuration,
      mediatorNames: String*
  ): ConfigTransform =
    ConfigTransforms.updateAllMediatorConfigs { (name, config) =>
      if (mediatorNames.isEmpty || mediatorNames.contains(name)) {
        config
          .focus(_.replication)
          .some
          .andThen(GenLens[ReplicationConfig](_.connectionPool.connection.passiveCheckPeriod))
          .replace(passiveCheckPeriod)
      } else config
    }

  def addMonitoringEndpointForSequencers: Seq[ConfigTransform] =
    Seq(
      ConfigTransforms.updateAllSequencerConfigs_ {
        _.focus(_.monitoring.grpcHealthServer)
          .replace(
            Some(
              GrpcHealthServerConfig(internalPort = UniquePortGenerator.next.some)
            )
          )
      }
    )

  def addMonitoringEndpointAllNodes: Seq[ConfigTransform] = {
    def adjustMonitoring(config: NodeMonitoringConfig): NodeMonitoringConfig =
      config
        .focus(_.grpcHealthServer)
        .replace(
          Some(
            GrpcHealthServerConfig(internalPort = UniquePortGenerator.next.some)
          )
        )
        .focus(_.httpHealthServer)
        .replace(
          Some(
            HttpHealthServerConfig(port = UniquePortGenerator.next)
          )
        )
    Seq(
      ConfigTransforms.updateAllParticipantConfigs_ {
        _.focus(_.monitoring).modify(adjustMonitoring)
      },
      ConfigTransforms.updateAllMediatorConfigs_ {
        _.focus(_.monitoring).modify(adjustMonitoring)
      },
      ConfigTransforms.updateAllSequencerConfigs_ {
        _.focus(_.monitoring).modify(adjustMonitoring)
      },
    )
  }

  def enableSlowQueryLogging(
      slowQuery: PositiveFiniteDuration = PositiveFiniteDuration.tryOfSeconds(30)
  ): ConfigTransform = cantonConfig => {
    def replace(params: DbParametersConfig): DbParametersConfig =
      params.focus(_.warnOnSlowQuery).replace(Some(slowQuery.toConfig))
    val withSlowQueryLogging = ConfigTransforms
      .modifyAllStorageConfigs {
        case (_, _, storage: DbConfig.H2) =>
          storage.focus(_.parameters).modify(replace)
        case (_, _, storage: DbConfig.Postgres) =>
          storage.focus(_.parameters).modify(replace)
        case (_, _, storage: StorageConfig.Memory) => storage
      }(cantonConfig)

    // turn on query cost logging so we get decent location info
    withSlowQueryLogging
      .focus(_.monitoring.logging.queryCost)
      .modify(
        _.orElse(
          Some(QueryCostMonitoringConfig(every = config.NonNegativeFiniteDuration.ofSeconds(30)))
        )
      )
  }

  val disableUpgradeValidation: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.disableUpgradeValidation).replace(true)
    )

  /** Enables remote mediators
    *
    * Alternatively use [[EnvironmentDefinition.buildBaseEnvironmentDefinition]] with `withRemote =
    * true`
    */
  def enableRemoteMediators(source: String, target: String): ConfigTransform = cantonConfig => {
    val remote = cantonConfig.mediators
      .getOrElse(
        InstanceName.tryCreate(source),
        throw new IllegalArgumentException(s"no such mediator $source"),
      )
      .toRemoteConfig
    cantonConfig
      .focus(_.remoteMediators)
      .modify(_ + (InstanceName.tryCreate(target) -> remote))
  }

  private val defaultAchsConfig: AchsConfig = AchsConfig(
    validAtDistanceTarget = NonNegativeLong.tryCreate(10L),
    lastPopulatedDistanceTarget = NonNegativeLong.tryCreate(5L),
    aggregationThreshold = 5L,
    initAggregationThreshold = 5L,
  )

  def enableAchs: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.ledgerApiServer.indexer.achsConfig)
        .replace(Some(defaultAchsConfig))
    )

  def disableAchs: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.parameters.ledgerApiServer.indexer.achsConfig)
        .replace(None)
    )

  def setTopologyTransactionRegistrationTimeout(
      timeout: config.NonNegativeFiniteDuration
  ): Seq[ConfigTransform] =
    updateAllNodesTopologyConfig(_.focus(_.topologyTransactionRegistrationTimeout).replace(timeout))

  def updateAllNodesTopologyConfig(update: TopologyConfig => TopologyConfig): Seq[ConfigTransform] =
    Seq(
      updateAllParticipantConfigs_(_.focus(_.topology).modify(update)),
      updateAllMediatorConfigs_(_.focus(_.topology).modify(update)),
      updateAllSequencerConfigs_(_.focus(_.topology).modify(update)),
    )

  def enableAlphaOnlinePartyReplicationSupport(
      participantsWithAcsReplicationInterceptor: Map[
        String,
        AcsReplicationConfig.TestInterceptor,
      ] = Map.empty,
      pauseIndexer: Boolean = true,
  ): Seq[ConfigTransform] = Seq(updateAllParticipantConfigs { case (name, config) =>
    val testInterceptor = participantsWithAcsReplicationInterceptor.get(name)
    config
      .focus(_.parameters.alphaOnlinePartyReplicationSupport)
      .replace(
        Some(
          AlphaOnlinePartyReplicationConfig(
            testFileImportInterceptor = testInterceptor,
            target = AlphaOnlinePartyReplicationTargetConfig(
              pauseSynchronizerIndexingDuringPartyReplication = pauseIndexer
            ),
          )
        )
      )
      .focus(_.parameters.acsReplicationSupport)
      .replace(
        Some(
          AcsReplicationConfig(
            testInterceptor = testInterceptor,
            // Put in place batch sizes SP=10, TP=100 used for OnPR before ACS replication
            // scale/performance tuning to avoid breaking OnPR tests.
            source = AcsReplicationSourceConfig(
              acsBatchSize = PositiveInt.tryCreate(10),
              acsReaderMaxQueueSize = PositiveInt.tryCreate(100),
            ),
            target = AcsReplicationTargetConfig(
              acsBatchSize = PositiveInt.tryCreate(100)
            ),
          )
        )
      )
  }) ++ Seq(
    updateAllSequencerConfigs_(
      _.focus(_.parameters.sequencerChannelSupport)
        .replace(Some(SequencerChannelConfig()))
    )
  )

  def setAcsReplicationTestInterceptors(
      participantsWithAcsReplicationInterceptor: NonEmpty[Map[
        String,
        AcsReplicationConfig.TestInterceptor,
      ]]
  ): Seq[ConfigTransform] = Seq(updateAllParticipantConfigs { case (name, config) =>
    val testInterceptor = participantsWithAcsReplicationInterceptor.get(name)
    config
      .focus(_.parameters.acsReplicationSupport)
      .modify(_.map(_.copy(testInterceptor = testInterceptor)))
  })

  def setDelayLoggingThreshold(duration: config.NonNegativeFiniteDuration): ConfigTransform =
    _.focus(_.monitoring.logging.delayLoggingThreshold).replace(duration)

  /** Must be applied before the default config transformers */
  def enableHttpLedgerApi: ConfigTransform = updateAllParticipantConfigs_(
    _.copy(httpLedgerApi = JsonApiConfig())
  )

  /** Must be applied before the default config transformers */
  def enableHttpLedgerApi(
      participantName: String,
      websocketConfig: Option[WebsocketConfig] = None,
      pathPrefix: Option[String] = None,
      maxInboundMessageSize: Option[NonNegativeInt] = None,
  ): ConfigTransform =
    updateParticipantConfig(participantName)(config =>
      config.copy(httpLedgerApi =
        JsonApiConfig(
          pathPrefix = pathPrefix,
          websocketConfig = websocketConfig,
          maxInboundMessageSize = maxInboundMessageSize,
        )
      )
    )

  /** Enable the multi-synchronizer topology feature flag if the testedProtocolVersion is lower than
    * ProtocolVersion.v37.
    */
  def enableMultiSynchronizerTopologyFeatureFlag: ConfigTransform =
    if (BaseTest.testedProtocolVersion == ProtocolVersion.v36) {
      { (cantonConfig: CantonConfig) =>
        cantonConfig.focus(_.parameters.enableAlphaStateViaConfig).replace(true)
      }.compose(
        updateAllParticipantConfigs_(
          _.focus(_.alphaDynamic.enableMultiSynchronizerTopologyFeatureFlag)
            .replace(true)
        )
      )
    } else identity

  /** Disable automatic assignments via the participant configuration if the testedProtocolVersion
    * is at least ProtocolVersion.v37. Up to ProtocolVersion.v36, use
    * [[com.digitalasset.canton.integration.util.AutomaticAssignment.disable]].
    */
  def disableAutomaticAssignment: ConfigTransform =
    if (BaseTest.testedProtocolVersion == ProtocolVersion.v36) identity
    else
      updateAllParticipantConfigs_(
        _.focus(_.parameters.reassignmentsConfig.enableAutomaticAssignment).replace(false)
      )

  val disableOnboardingTopologyValidation: ConfigTransform =
    updateAllMediatorConfigs_(
      _.focus(_.topology.validateInitialTopologySnapshot).replace(false)
    )

  def useNewAggregator(value: Boolean): ConfigTransform =
    updateAllParticipantConfigs_ {
      _.focus(_.sequencerClient.useNewAggregator).replace(value)
    }
      .compose(updateAllMediatorConfigs_ {
        _.focus(_.sequencerClient.useNewAggregator).replace(value)
      })
      .compose(updateAllSequencerConfigs_ {
        _.focus(_.sequencerClient.useNewAggregator).replace(value)
      })

  def disableCache: ConfigTransform =
    updateAllParticipantConfigs_(
      _.focus(_.ledgerApi.userManagementService.enabled)
        .replace(true)
        .focus(_.ledgerApi.userManagementService.maxCacheSize)
        .replace(0)
        .focus(_.ledgerApi.userManagementService.maxRightsPerUser)
        .replace(100)
        .focus(_.parameters.ledgerApiServer.contractIdSeeding)
        .replace(SeedService.Seeding.Weak)
        .focus(_.ledgerApi.indexService.maxContractKeyStateCacheSize)
        .replace(0)
        .focus(_.ledgerApi.indexService.maxContractStateCacheSize)
        .replace(0)
        .focus(_.ledgerApi.indexService.maxTransactionsInMemoryFanOutBufferSize)
        .replace(0)
    )

  def setTinyCache: ConfigTransform =
    updateAllParticipantConfigs_ {
      _.focus(_.ledgerApi.userManagementService.enabled)
        .replace(true)
        .focus(_.ledgerApi.userManagementService.maxCacheSize)
        .replace(2)
        .focus(_.parameters.ledgerApiServer.contractIdSeeding)
        .replace(SeedService.Seeding.Weak)
        .focus(_.ledgerApi.indexService.activeContractsServiceStreams.maxIdsPerIdPage)
        .replace(2)
        .focus(
          _.ledgerApi.indexService.activeContractsServiceStreams.maxPayloadsPerPayloadsPage
        )
        .replace(2)
        .focus(_.ledgerApi.indexService.maxContractKeyStateCacheSize)
        .replace(2)
        .focus(_.ledgerApi.indexService.maxContractStateCacheSize)
        .replace(2)
        .focus(_.ledgerApi.indexService.maxTransactionsInMemoryFanOutBufferSize)
        .replace(3)
        .focus(_.ledgerApi.indexService.bufferedStreamsPageSize)
        .replace(1)
    }

  def setIdleStreamOffsetCheckpointTimeout(
      duration: config.NonNegativeFiniteDuration
  ): ConfigTransform =
    ConfigTransforms.updateAllParticipantConfigs_(
      _.focus(_.ledgerApi.indexService.idleStreamOffsetCheckpointTimeout).replace(duration)
    )

}
