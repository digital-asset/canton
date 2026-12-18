// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import cats.data.Validated.Valid
import cats.syntax.option.*
import com.digitalasset.canton.BaseTestWordSpec
import com.digitalasset.canton.auth.AuthorizedUser
import com.digitalasset.canton.config.CantonRequireTypes.{InstanceName, NonEmptyString}
import com.digitalasset.canton.config.Confidential.Implicits.*
import com.digitalasset.canton.config.ConfigValidations.*
import com.digitalasset.canton.config.CryptoProvider.{Jce, Kms}
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveInt}
import com.digitalasset.canton.crypto.{
  EncryptionAlgorithmSpec,
  EncryptionKeySpec,
  SigningAlgorithmSpec,
  SigningKeySpec,
}
import com.digitalasset.canton.http.JsonApiConfig
import com.digitalasset.canton.integration.ConfigTransforms
import com.digitalasset.canton.networking.grpc.ClientChannelParams
import com.digitalasset.canton.participant.config.{
  AcsReplicationConfig,
  AcsReplicationSourceConfig,
  AlphaOnlinePartyReplicationConfig,
  CantonEngineConfig,
  ExtensionServiceConfig,
  LedgerApiServerConfig,
  ParticipantNodeConfig,
  ParticipantNodeParameterConfig,
  RemoteParticipantConfig,
}
import com.digitalasset.canton.platform.config.CommandServiceConfig
import com.digitalasset.canton.sequencing.client.SequencerClientConfig
import com.digitalasset.canton.synchronizer.config.PublicServerConfig
import com.digitalasset.canton.synchronizer.mediator.{
  MediatorNodeConfig,
  MediatorNodeParameterConfig,
  RemoteMediatorConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.SequencerConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.config.{
  RemoteSequencerConfig,
  SequencerChannelConfig,
  SequencerNodeConfig,
  SequencerNodeParameterConfig,
}
import com.digitalasset.daml.lf.interpretation
import com.digitalasset.nonempty.NonEmpty
import com.typesafe.config.ConfigFactory
import monocle.macros.syntax.lens.*
import org.scalatest.prop.{TableFor1, TableFor2}

import java.nio.file.Files
import scala.language.implicitConversions

class ConfigValidationsTest extends BaseTestWordSpec {
  def assertErrors(config: CantonConfig, ensurePortsSet: Boolean = false)(
      expectedMessages: String*
  ): Unit = {
    val validationResult =
      ConfigValidations.validate(
        config,
        ensurePortsSet = ensurePortsSet,
      )

    withClue("expecting configuration to be invalid") {
      validationResult.isValid shouldBe false
    }

    validationResult.toEither.left.value.forgetNE should contain theSameElementsAs expectedMessages
  }

  def assertValid(config: CantonConfig, ensurePortsSet: Boolean = false): Unit = {
    val validationResult =
      ConfigValidations.validate(
        config,
        ensurePortsSet = ensurePortsSet,
      )

    withClue("expecting configuration to be valid") {
      validationResult shouldBe Valid(())
    }
  }

  "replication should default to true only if unset and for supported storage" in {
    val h2Config = DbConfig.H2(ConfigFactory.empty())
    val postgresConfig = DbConfig.Postgres(ConfigFactory.empty())

    val instanceName = InstanceName.tryCreate("p1")

    def makeConfig(enabledReplication: Option[Boolean], storageConfig: StorageConfig) =
      CantonConfig(
        participants = Map(
          instanceName -> ParticipantNodeConfig(
            // h2 doesn't support locks
            storage = storageConfig,
            // We're leaving the enabled field unset
            replication =
              enabledReplication.map(enabled => ReplicationConfig(enabled = Some(enabled))),
            ledgerApi = LedgerApiServerConfig(internalPort = Port.tryCreate(3000).some),
            adminApi = AdminServerConfig(internalPort = Port.tryCreate(3001).some),
          )
        ),
        mediators = Map(
          instanceName -> MediatorNodeConfig(
            storage = storageConfig,
            replication = Some(ReplicationConfig(enabled = enabledReplication)),
          )
        ),
      ).withDefaults(Some(DefaultPorts.create()))

    val defaultEnabledMatrix: TableFor2[StorageConfig, Boolean] = Table(
      ("storage", "isEnabled"),
      (h2Config, false),
      (postgresConfig, true),
    )

    forAll(defaultEnabledMatrix) { case (storage, expected) =>
      makeConfig(None, storage)
        .participants(instanceName)
        .replication
        .exists(_.isEnabled) shouldBe expected
      makeConfig(None, storage).mediators(instanceName).replicationEnabled shouldBe expected
    }

    val explicitEnabledConfig = Table("enabled", true, false)
    val storages: TableFor1[StorageConfig] =
      Table("storage", h2Config, postgresConfig)
    forAll(explicitEnabledConfig) { enabled =>
      forAll(storages) { storage =>
        val config = makeConfig(Some(enabled), storage)
        config
          .participants(instanceName)
          .replication
          .exists(_.isEnabled) shouldBe enabled
        config
          .mediators(instanceName)
          .replicationEnabled shouldBe enabled
      }
    }
  }

  "replicated participant should use lock supporting storage" in {
    val config = CantonConfig(
      participants = Map(
        InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
          // h2 doesn't support locks
          storage = DbConfig.H2(ConfigFactory.empty()),
          // but we're going to turn on replication which requires locks
          replication = Some(ReplicationConfig(enabled = Some(true))),
          ledgerApi = LedgerApiServerConfig(internalPort = Port.tryCreate(3000).some),
          adminApi = AdminServerConfig(internalPort = Port.tryCreate(3001).some),
        )
      )
    )

    assertErrors(config)(
      "Participant node p1 must be configured to use Postgres for storage to use replication"
    )
  }

  "generic config validations" should {
    "complain if config is empty" in {
      val config = CantonConfig()
      assertErrors(config)("At least one node must be defined in the configuration")
    }

    "complain if port is not set and validation is enabled" in {
      implicit def toPort(i: Int): Port = Port.tryCreate(i)

      def getErrors(config: CantonConfig, ensurePortsSet: Boolean): Seq[String] =
        ConfigValidations
          .validate(
            config,
            ensurePortsSet = ensurePortsSet,
          )
          .toEither
          .fold(_.forgetNE, _ => Nil)

      // config with all ports sets
      val config = CantonConfig(
        parameters = CantonParameters(),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(internalPort = Some(5001)),
            adminApi = AdminServerConfig(internalPort = Some(5002)),
          )
        ),
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            adminApi = AdminServerConfig(internalPort = Some(6002))
          )
        ),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            adminApi = AdminServerConfig(internalPort = Some(4002)),
            ledgerApi = LedgerApiServerConfig(internalPort = Some(4001)),
            httpLedgerApi = JsonApiConfig(internalPort = Some(4003)),
          )
        ),
      )

      getErrors(config, ensurePortsSet = false) shouldBe empty
      getErrors(config, ensurePortsSet = true) shouldBe empty

      val unsetPortConfigTransforms = Seq(
        // sequencer
        ConfigTransforms.updateSequencerConfig("s1")(
          _.focus(_.publicApi.internalPort).replace(None)
        ),
        ConfigTransforms.updateSequencerConfig("s1")(
          _.focus(_.adminApi.internalPort).replace(None)
        ),
        // mediator
        ConfigTransforms.updateMediatorConfig("m1")(_.focus(_.adminApi.internalPort).replace(None)),
        // participant
        ConfigTransforms.updateParticipantConfig("p1")(
          _.focus(_.ledgerApi.internalPort).replace(None)
        ),
        ConfigTransforms.updateParticipantConfig("p1")(
          _.focus(_.adminApi.internalPort).replace(None)
        ),
      )

      forAll(unsetPortConfigTransforms) { transform =>
        val updatedConfig = transform(config)

        getErrors(updatedConfig, ensurePortsSet = false) shouldBe empty
        getErrors(updatedConfig, ensurePortsSet = true).loneElement should (include(
          ".port not set"
        ))
      }

      // http-ledger-api has a specific error message with a hint
      val httpLedgerApiConfig = ConfigTransforms.updateParticipantConfig("p1")(
        _.focus(_.httpLedgerApi.internalPort).replace(None)
      )(config)
      getErrors(httpLedgerApiConfig, ensurePortsSet = false) shouldBe empty
      getErrors(httpLedgerApiConfig, ensurePortsSet = true).loneElement shouldBe
        "canton.participants.p1.http-ledger-api.port not set. " +
        "Either set a port (canton.participants.p1.http-ledger-api.port = <port>) " +
        "or disable the service (canton.participants.p1.http-ledger-api.enabled = false)."
    }

    "prevent BftBlockOrdering standalone mode in sequencer configuration without non-standard config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            sequencer = SequencerConfig.BftSequencer(
              config = BftBlockOrdererConfig(
                // The config validation logic only checks for the standalone config being != `None`
                standalone = Some(null)
              )
            )
          )
        ),
      )
      assertErrors(config)(bftBlockOrderingStandaloneModeRequiresNonStandardError("s1"))
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent dev protocol in all nodes configurations without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            parameters = SequencerNodeParameterConfig(devVersionSupport = true)
          )
        ),
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            parameters = MediatorNodeParameterConfig(devVersionSupport = true)
          )
        ),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(devVersionSupport = true)
          )
        ),
      )
      assertErrors(config)(
        devOrAlphaProtocolVersionRequiresNonStandardError(
          "dev-version-support",
          "sequencer",
          "s1",
        ),
        devOrAlphaProtocolVersionRequiresNonStandardError(
          "dev-version-support",
          "mediator",
          "m1",
        ),
        devOrAlphaProtocolVersionRequiresNonStandardError(
          "dev-version-support",
          "participant",
          "p1",
        ),
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent alpha protocol in sequencer configurations without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            parameters = SequencerNodeParameterConfig(alphaVersionSupport = true)
          )
        ),
      )
      assertErrors(config)(
        devOrAlphaProtocolVersionRequiresNonStandardError(
          "alpha-version-support",
          "sequencer",
          "s1",
        )
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent alpha protocol in mediator configurations without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            parameters = MediatorNodeParameterConfig(alphaVersionSupport = true)
          )
        ),
      )
      assertErrors(config)(
        devOrAlphaProtocolVersionRequiresNonStandardError("alpha-version-support", "mediator", "m1")
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent enabling alpha-version-support in participants without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(alphaVersionSupport = true)
          )
        ),
      )
      assertErrors(config)(
        devOrAlphaProtocolVersionRequiresNonStandardError(
          "alpha-version-support",
          "participant",
          "p1",
        )
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent disabling SSH validation in AWS KMS for sequencers without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            crypto = CryptoConfig(kms =
              Some(KmsConfig.Aws(region = "test", disableSslVerification = true))
            )
          )
        ),
      )
      assertErrors(config)(
        awsKmsDisableSSLVerificationRequiresNonStandardError("sequencer", "s1")
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent disabling SSH validation in AWS KMS for mediators without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            crypto = CryptoConfig(kms =
              Some(KmsConfig.Aws(region = "test", disableSslVerification = true))
            )
          )
        ),
      )
      assertErrors(config)(
        awsKmsDisableSSLVerificationRequiresNonStandardError("mediator", "m1")
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent disabling SSH validation in AWS KMS for participants without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            crypto = CryptoConfig(kms =
              Some(KmsConfig.Aws(region = "test", disableSslVerification = true))
            )
          )
        ),
      )
      assertErrors(config)(
        awsKmsDisableSSLVerificationRequiresNonStandardError("participant", "p1")
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "prevent use of profile-dir in participants without non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = false),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(profileDir = Some(Files.createTempDirectory("testing")))
            )
          )
        ),
      )
      assertValid(config)
    }

    "allow use of profile-dir in participants with non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = true),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(profileDir = Some(Files.createTempDirectory("testing")))
            )
          )
        ),
      )
      assertValid(config)
    }

    "prevent enabling snapshot-dir in participants without non-standard config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = false),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(snapshotDir = Some(Files.createTempDirectory("testing")))
            )
          )
        ),
      )
      assertErrors(config)(
        "Setting snapshot-dir for participant p1 requires you to explicitly set canton.parameters.non-standard-config = yes"
      )
      assertValid(config.copy(parameters = CantonParameters(nonStandardConfig = true)))
    }

    "allow use of snapshot-dir in participants with non-standard-config option" in {
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = true),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(snapshotDir = Some(Files.createTempDirectory("testing")))
            )
          )
        ),
      )
      assertValid(config)
    }

    "allow setting transaction-limits in participants without non-standard config option" in {
      val transactionLimits = interpretation.Limits(
        contractSignatories = 1,
        contractStakeholders = 1,
        keyMaintainers = 1,
        valueSize = 1,
        actingParties = 1,
        choiceObservers = 1,
        choiceAuthorizers = 1,
        externalCallResults = 1,
        externalCallResultSize = 1,
        nodeChildren = 1,
        queryResult = 1,
        transactionInputContracts = 1,
        transactionRoots = 1,
        transactionNodes = 1,
        totalInformees = 1L,
      )
      val config = CantonConfig(
        parameters = CantonParameters(),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(transactionLimits = transactionLimits)
            )
          )
        ),
      )
      assertValid(config)
    }

    "allow setting transaction-limits in participants with non-standard config option" in {
      val transactionLimits = interpretation.Limits(
        contractSignatories = 1,
        contractStakeholders = 1,
        keyMaintainers = 1,
        valueSize = 1,
        actingParties = 1,
        choiceObservers = 1,
        choiceAuthorizers = 1,
        externalCallResults = 1,
        externalCallResultSize = 1,
        nodeChildren = 1,
        queryResult = 1,
        transactionInputContracts = 1,
        transactionRoots = 1,
        transactionNodes = 1,
        totalInformees = 1L,
      )
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = true),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(engine =
              CantonEngineConfig(transactionLimits = transactionLimits)
            )
          )
        ),
      )
      assertValid(config)
    }
  }

  "sequencer client retry delay checks" when {
    "invalid retry delay settings provided" should {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            sequencerClient = SequencerClientConfig(
              initialConnectionRetryDelay = NonNegativeFiniteDuration.ofSeconds(5),
              warnDisconnectDelay = NonNegativeFiniteDuration.ofSeconds(1),
              maxConnectionRetryDelay = NonNegativeFiniteDuration.ofMillis(100),
            )
          )
        )
      )
      "fail" in {
        assertErrors(config)(
          "Retry delay configuration for 's1' sequencer client doesn't respect the condition initialConnectionRetryDelay <= warnDisconnectDelay <= maxConnectionRetryDelay; respective values are (5 seconds, 1 second, 100 milliseconds)"
        )
      }
    }

    "valid config provided" should {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig()
        )
      )
      "succeed" in {
        assertValid(config)
      }
    }
  }

  private def participantWithTrackingTimeouts(
      defaultTrackingTimeout: NonNegativeFiniteDuration,
      maxTrackingTimeout: PositiveFiniteDuration,
  ): CantonConfig =
    CantonConfig(
      participants = Map(
        InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
          ledgerApi = LedgerApiServerConfig(commandService =
            CommandServiceConfig(
              defaultTrackingTimeout = defaultTrackingTimeout,
              maxTrackingTimeout = maxTrackingTimeout,
            )
          )
        )
      )
    )

  "command service tracking timeout checks" when {
    "default-tracking-timeout exceeds max-tracking-timeout" should {
      "fail" in {
        assertErrors(
          participantWithTrackingTimeouts(
            defaultTrackingTimeout = NonNegativeFiniteDuration.ofMinutes(10),
            maxTrackingTimeout = PositiveFiniteDuration.ofMinutes(5),
          )
        )(
          "For participant p1, ledger-api.command-service.default-tracking-timeout (10m) must be less than or equal to max-tracking-timeout (5m)"
        )
      }
    }

    "default-tracking-timeout equals max-tracking-timeout" should {
      "succeed" in {
        assertValid(
          participantWithTrackingTimeouts(
            defaultTrackingTimeout = NonNegativeFiniteDuration.ofMinutes(5),
            maxTrackingTimeout = PositiveFiniteDuration.ofMinutes(5),
          )
        )
      }
    }
  }

  private def participantWithExtension(extension: ExtensionServiceConfig): CantonConfig =
    CantonConfig(
      participants = Map(
        InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
          parameters = ParticipantNodeParameterConfig(engine =
            CantonEngineConfig(extensions = Map("ext1" -> extension))
          )
        )
      )
    )

  "engine extension target port checks" when {
    "the extension port is the dynamic port" should {
      "fail" in {
        assertErrors(
          participantWithExtension(
            ExtensionServiceConfig(address = "localhost", port = Port.Dynamic)
          )
        )(
          "For participant p1, engine.extensions.ext1.port must not be the dynamic port 0"
        )
      }
    }

    "a fixed port is configured" should {
      "succeed" in {
        assertValid(
          participantWithExtension(
            ExtensionServiceConfig(address = "localhost", port = Port.tryCreate(8080))
          )
        )
      }
    }
  }

  "engine extension retry delay checks" when {
    "retry-initial-delay exceeds retry-max-delay" should {
      "fail" in {
        assertErrors(
          participantWithExtension(
            ExtensionServiceConfig(
              address = "localhost",
              port = Port.tryCreate(8080),
              retryInitialDelay = NonNegativeFiniteDuration.ofSeconds(10),
              retryMaxDelay = NonNegativeFiniteDuration.ofSeconds(5),
            )
          )
        )(
          "For participant p1, engine.extensions.ext1 retry delays must satisfy retry-initial-delay <= retry-max-delay; respective values are 10 seconds and 5 seconds"
        )
      }
    }
  }

  "engine extension api version checks" when {
    "the version is not a valid URI path segment" should {
      "fail" in {
        assertErrors(
          participantWithExtension(
            ExtensionServiceConfig(
              address = "localhost",
              port = Port.tryCreate(8080),
              version = "v1/extra",
            )
          )
        )(
          "For participant p1, engine.extensions.ext1.version must be a non-empty URI path" +
            " segment containing only unreserved characters [A-Za-z0-9._~-], excluding '.' and" +
            " '..', but found 'v1/extra'"
        )
      }
    }

    "a valid version is configured" should {
      "succeed" in {
        assertValid(
          participantWithExtension(
            ExtensionServiceConfig(address = "localhost", port = Port.tryCreate(8080))
          )
        )
      }
    }
  }

  "engine experimental execution conductor checks" when {
    "enabling experimental execution conductor without nonStandardConfig" should {
      "fail" in {
        assertErrors(
          CantonConfig(
            participants = Map(
              InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
                parameters = ParticipantNodeParameterConfig(engine =
                  CantonEngineConfig(enableExperimentalExecutionConductor = true)
                )
              )
            )
          )
        )(
          "Enabling experimental execution conductor on the Daml Engine for participant p1 requires to explicitly set canton.parameters.non-standard-config = true"
        )
      }
    }

    "with default (disabled) experimental execution conductor" should {
      "succeed" in {
        assertValid(
          CantonConfig(
            participants = Map(
              InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
                parameters = ParticipantNodeParameterConfig(engine =
                  CantonEngineConfig(enableExperimentalExecutionConductor = false)
                )
              )
            )
          )
        )
      }
    }

    "enabling experimental execution conductor with nonStandardConfig" should {
      "succeed" in {
        assertValid(
          CantonConfig(
            parameters = CantonParameters(nonStandardConfig = true),
            participants = Map(
              InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
                parameters = ParticipantNodeParameterConfig(engine =
                  CantonEngineConfig(enableExperimentalExecutionConductor = true)
                )
              )
            ),
          )
        )
      }
    }
  }

  "nodes with crypto scheme configurations" should {
    def configWithSchemes(
        signingSchemeConfig: Option[SigningSchemeConfig] = None,
        encryptionSchemeConfig: Option[EncryptionSchemeConfig] = None,
    ): CantonConfig =
      CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            crypto = CryptoConfig(
              provider = Kms,
              signing = signingSchemeConfig.getOrElse(SigningSchemeConfig()),
              encryption = encryptionSchemeConfig.getOrElse(EncryptionSchemeConfig()),
            )
          )
        )
      )

    "fail config validation when default crypto scheme is unsupported" in {
      val configInvalid = configWithSchemes(
        signingSchemeConfig = Some(
          SigningSchemeConfig(
            algorithms = CryptoSchemeConfig(
              default = Some(SigningAlgorithmSpec.Ed25519),
              allowed = Some(NonEmpty.mk(Set, SigningAlgorithmSpec.EcDsaSha256)),
            ),
            keys = CryptoSchemeConfig(
              default = Some(SigningKeySpec.EcCurve25519),
              allowed = Some(NonEmpty.mk(Set, SigningKeySpec.EcP256)),
            ),
          )
        ),
        encryptionSchemeConfig = Some(
          EncryptionSchemeConfig(
            algorithms = CryptoSchemeConfig(
              default = Some(EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc),
              allowed = Some(NonEmpty.mk(Set, EncryptionAlgorithmSpec.RsaOaepSha256)),
            ),
            keys = CryptoSchemeConfig(
              default = Some(EncryptionKeySpec.EcP256),
              allowed = Some(NonEmpty.mk(Set, EncryptionKeySpec.Rsa2048)),
            ),
          )
        ),
      )
      assertErrors(configInvalid)(
        s"participant p1: The selected signing algorithm specification, ${SigningAlgorithmSpec.Ed25519}, " +
          s"is not supported. Supported algorithms: ${NonEmpty.mk(Set, SigningAlgorithmSpec.EcDsaSha256)}.",
        s"participant p1: The selected signing key specification, ${SigningKeySpec.EcCurve25519}, " +
          s"is not supported. Supported keys: ${NonEmpty.mk(Set, SigningKeySpec.EcP256)}.",
        s"participant p1: The selected encryption algorithm specification, ${EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc}, " +
          s"is not supported. Supported algorithms: ${NonEmpty.mk(Set, EncryptionAlgorithmSpec.RsaOaepSha256)}.",
        s"participant p1: The selected encryption key specification, ${EncryptionKeySpec.EcP256}, " +
          s"is not supported. Supported keys: ${NonEmpty.mk(Set, EncryptionKeySpec.Rsa2048)}.",
      )
    }

    "fail config validation when key specs aren’t covered by the supported algorithms" in {
      val signingKeySpecsInvalid = configWithSchemes(
        signingSchemeConfig = Some(
          SigningSchemeConfig(
            keys = CryptoSchemeConfig(
              default = Some(SigningKeySpec.EcP256),
              allowed = Some(NonEmpty.mk(Set, SigningKeySpec.EcP256)),
            ),
            algorithms = CryptoSchemeConfig(
              default = Some(SigningAlgorithmSpec.EcDsaSha384),
              allowed = Some(NonEmpty.mk(Set, SigningAlgorithmSpec.EcDsaSha384)),
            ),
          )
        )
      )
      assertErrors(signingKeySpecsInvalid)(
        s"participant p1: The allowed signing key specifications (${NonEmpty.mk(Set, SigningKeySpec.EcP256)}) are not all supported by the allowed signing " +
          s"algorithms. Supported keys for those algorithms are: ${SigningAlgorithmSpec.EcDsaSha384.supportedSigningKeySpecs}.",
        s"participant p1: The signing algorithm specification ${SigningAlgorithmSpec.EcDsaSha384} does not include any key " +
          s"specification supported by this node. Supported key specifications: ${NonEmpty.mk(Set, SigningKeySpec.EcP256)}.",
      )

      val encryptionKeySpecsInvalid = configWithSchemes(
        encryptionSchemeConfig = Some(
          EncryptionSchemeConfig(
            keys = CryptoSchemeConfig(
              default = Some(EncryptionKeySpec.EcP256),
              allowed = Some(NonEmpty.mk(Set, EncryptionKeySpec.EcP256)),
            ),
            algorithms = CryptoSchemeConfig(
              default = Some(EncryptionAlgorithmSpec.RsaOaepSha256),
              allowed = Some(NonEmpty.mk(Set, EncryptionAlgorithmSpec.RsaOaepSha256)),
            ),
          )
        )
      )
      assertErrors(encryptionKeySpecsInvalid)(
        s"participant p1: The allowed encryption key specifications (${NonEmpty
            .mk(Set, EncryptionKeySpec.EcP256)}) are not all supported by the allowed encryption " +
          s"algorithms. Supported keys for those algorithms are: ${EncryptionAlgorithmSpec.RsaOaepSha256.supportedEncryptionKeySpecs}.",
        s"participant p1: The encryption algorithm specification ${EncryptionAlgorithmSpec.RsaOaepSha256} does not include any key " +
          s"specification supported by this node. Supported key specifications: ${NonEmpty.mk(Set, EncryptionKeySpec.EcP256)}.",
      )
    }

    "fail config validation when an algorithm does not have a supported key spec " in {
      val signingKeySpecsInvalid = configWithSchemes(
        signingSchemeConfig = Some(
          SigningSchemeConfig(
            keys = CryptoSchemeConfig(
              default = Some(SigningKeySpec.EcP256),
              allowed = Some(NonEmpty.mk(Set, SigningKeySpec.EcP256)),
            ),
            algorithms = CryptoSchemeConfig(
              default = Some(SigningAlgorithmSpec.EcDsaSha384),
              allowed = Some(
                NonEmpty.mk(
                  Set,
                  SigningAlgorithmSpec.EcDsaSha256,
                  SigningAlgorithmSpec.EcDsaSha384,
                )
              ),
            ),
          )
        )
      )
      assertErrors(signingKeySpecsInvalid)(
        s"participant p1: The signing algorithm specification ${SigningAlgorithmSpec.EcDsaSha384} does not include any key " +
          s"specification supported by this node. Supported key specifications: ${NonEmpty.mk(Set, SigningKeySpec.EcP256)}."
      )

      val encryptionKeySpecsInvalid = configWithSchemes(
        encryptionSchemeConfig = Some(
          EncryptionSchemeConfig(
            keys = CryptoSchemeConfig(
              default = Some(EncryptionKeySpec.EcP256),
              allowed = Some(NonEmpty.mk(Set, EncryptionKeySpec.EcP256)),
            ),
            algorithms = CryptoSchemeConfig(
              default = Some(EncryptionAlgorithmSpec.RsaOaepSha256),
              allowed = Some(
                NonEmpty.mk(
                  Set,
                  EncryptionAlgorithmSpec.EciesHkdfHmacSha256Aes128Cbc,
                  EncryptionAlgorithmSpec.RsaOaepSha256,
                )
              ),
            ),
          )
        )
      )
      assertErrors(encryptionKeySpecsInvalid)(
        s"participant p1: The encryption algorithm specification ${EncryptionAlgorithmSpec.RsaOaepSha256} does not include any key " +
          s"specification supported by this node. Supported key specifications: ${NonEmpty.mk(Set, EncryptionKeySpec.EcP256)}."
      )

    }

  }

  "nodes with an encrypted private key store" should {
    def config(
        defaultKeySpec: Option[SigningKeySpec],
        reverted: Boolean = false,
    ): CantonConfig =
      CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            crypto = CryptoConfig(
              signing = SigningSchemeConfig(
                algorithms = CryptoSchemeConfig(
                  default = defaultKeySpec.map(_ => SigningAlgorithmSpec.MlDsa65)
                ),
                keys = CryptoSchemeConfig(default = defaultKeySpec),
              ),
              kms = Some(KmsConfig.Aws.defaultTestConfig),
              privateKeyStore = PrivateKeyStoreConfig(
                encryption = Some(EncryptedPrivateStoreConfig.Kms(reverted = reverted))
              ),
            )
          )
        )
      )

    "fail config validation with ML-DSA-65 as default signing key specification" in {
      assertErrors(config(Some(SigningKeySpec.MlDsa65)))(
        s"participant p1: The default signing key specification ${SigningKeySpec.MlDsa65} is not " +
          "supported with an encrypted private key store: its private keys exceed the 4096 bytes that " +
          "the KMS can encrypt. To use ML-DSA-65 with a KMS, store the keys in the KMS " +
          "(`crypto.provider = kms`) instead."
      )
    }

    "pass config validation with ML-DSA-65 allowed but not the default" in {
      assertValid(config(None))
    }

    "pass config validation with ML-DSA-65 as default when the encrypted store is reverted" in {
      assertValid(config(Some(SigningKeySpec.MlDsa65), reverted = true))
    }
  }

  "nodes using session signing keys" should {
    def sessionSigningKeysConfigWithAllowed(
        allowed: Option[NonEmpty[Set[SigningAlgorithmSpec]]],
        signingAlgorithmSpec: SigningAlgorithmSpec,
        cryptoProvider: CryptoProvider = Kms,
        nonStandardConfig: Boolean = false,
    ): CantonConfig =
      CantonConfig(
        parameters = CantonParameters(nonStandardConfig = nonStandardConfig),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            crypto = CryptoConfig(
              provider = cryptoProvider,
              signing = SigningSchemeConfig(
                algorithms = CryptoSchemeConfig(
                  default = Some(SigningAlgorithmSpec.EcDsaSha256),
                  allowed = allowed,
                )
              ),
              kms = Some(KmsConfig.Aws.defaultTestConfig),
              sessionSigningKeys =
                SessionSigningKeysConfig.enabled.copy(signingAlgorithmSpec = signingAlgorithmSpec),
            )
          )
        ),
      )

    "pass config validation with a KMS supported session signing algorithm specification when allowed algorithms are not specified" in {
      CryptoProvider.Kms.signingAlgorithms.supported.foreach { signingAlgorithmSpec =>
        val config = sessionSigningKeysConfigWithAllowed(None, signingAlgorithmSpec)
        assertValid(config)
      }
    }

    "fail config validation when session signing keys are enabled without a KMS unless non-standard config is set" in {
      val algo = CryptoProvider.Kms.signingAlgorithms.supported.head
      val nonStandardConfig =
        sessionSigningKeysConfigWithAllowed(None, algo, Jce, nonStandardConfig = true)
      assertValid(nonStandardConfig)
      val config = sessionSigningKeysConfigWithAllowed(None, algo, Jce)
      assertErrors(config)(
        "participant p1: Session signing keys should only be enabled when using a KMS provider, as they generate extra traffic " +
          "and only provide a positive impact on latency and performance when a KMS is used. " +
          "If you still want to enable session keys without a KMS, you must set `non-standard-config = true`."
      )
    }

    "fail config validation with unsupported session signing algorithm specification" in {
      val supportedSigningAlgorithmSchemes: NonEmpty[Set[SigningAlgorithmSpec]] =
        NonEmpty.mk(Set, SigningAlgorithmSpec.EcDsaSha256)
      val signingAlgorithmSpec = SigningAlgorithmSpec.Ed25519

      val config = sessionSigningKeysConfigWithAllowed(
        Some(supportedSigningAlgorithmSchemes),
        signingAlgorithmSpec,
      )

      assertErrors(config)(
        s"participant p1: The selected signing algorithm specification, $signingAlgorithmSpec, for session signing keys is not " +
          s"supported. Supported algorithms: $supportedSigningAlgorithmSchemes."
      )
    }

    "fail config validation with unsupported session signing key specification" in {
      val supportedSigningKeySchemes: NonEmpty[Set[SigningKeySpec]] =
        NonEmpty.mk(Set, SigningKeySpec.EcP256)
      val signingKeySpec = SigningKeySpec.EcP256
      val sessionSigningKeySpec = SigningKeySpec.EcCurve25519

      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            crypto = CryptoConfig(
              provider = Kms,
              signing = SigningSchemeConfig(
                keys = CryptoSchemeConfig(
                  default = Some(signingKeySpec),
                  allowed = Some(supportedSigningKeySchemes),
                )
              ),
              kms = Some(KmsConfig.Aws.defaultTestConfig),
              sessionSigningKeys =
                SessionSigningKeysConfig.enabled.copy(signingKeySpec = sessionSigningKeySpec),
            )
          )
        )
      )

      assertErrors(config)(
        s"participant p1: The selected signing key specification, $sessionSigningKeySpec, for session signing keys is not " +
          s"supported. Supported keys: $supportedSigningKeySchemes."
      )
    }

    "fail config validation if parameters are out of bounds" in {
      val participantNodeConfig = ParticipantNodeConfig(
        crypto = CryptoConfig(
          provider = Kms,
          kms = Some(KmsConfig.Aws.defaultTestConfig),
          sessionSigningKeys = SessionSigningKeysConfig.enabled,
        )
      )
      val config =
        CantonConfig(participants = Map(InstanceName.tryCreate("p1") -> participantNodeConfig))

      val defaultKeyValidityDuration = SessionSigningKeysConfig.enabled.keyValidityDuration
      val defaultToleranceShiftDuration = SessionSigningKeysConfig.enabled.toleranceShiftDuration
      val defaultCutOffDuration = SessionSigningKeysConfig.enabled.cutOffDuration
      val defaultKeyEvictionPeriod = SessionSigningKeysConfig.enabled.keyEvictionPeriod

      def changeSessionSigningKeyParams(
          keyValidityDuration: Option[PositiveFiniteDuration],
          toleranceShiftDuration: Option[NonNegativeFiniteDuration] = None,
          cutOffDuration: Option[NonNegativeFiniteDuration] = None,
          keyEvictionPeriod: Option[PositiveFiniteDuration] = None,
      ) = {
        val params = SessionSigningKeysConfig.enabled.copy(
          keyValidityDuration = keyValidityDuration.getOrElse(defaultKeyValidityDuration),
          toleranceShiftDuration = toleranceShiftDuration.getOrElse(defaultToleranceShiftDuration),
          cutOffDuration = cutOffDuration.getOrElse(defaultCutOffDuration),
          keyEvictionPeriod = keyEvictionPeriod.getOrElse(defaultKeyEvictionPeriod),
        )

        val newConfig = config
          .focus(_.participants)
          .replace(
            Map(
              InstanceName.tryCreate("p1") ->
                participantNodeConfig.focus(_.crypto.sessionSigningKeys).replace(params)
            )
          )

        newConfig
      }

      val minValidityDuration =
        PositiveFiniteDuration.tryFromDuration(
          ConfigValidations.minValidityDuration(
            defaultToleranceShiftDuration.duration,
            defaultCutOffDuration.duration,
          )
        )

      // we expect the validity duration to be strictly greater than our computed minimum.
      val invalidKeyValidityDuration = minValidityDuration
      assertErrors(
        changeSessionSigningKeyParams(
          keyValidityDuration = Some(invalidKeyValidityDuration)
        )
      )(
        s"participant p1: The selected session signing key validity duration of $invalidKeyValidityDuration " +
          s"is too short. It must be longer " +
          s"than $minValidityDuration."
      )

      val invalidToleranceShiftDuration = defaultCutOffDuration
      assertErrors(
        changeSessionSigningKeyParams(
          keyValidityDuration = None,
          toleranceShiftDuration = Some(invalidToleranceShiftDuration),
        )
      )(
        s"participant p1: The selected session signing key tolerance shift duration " +
          s"of $invalidToleranceShiftDuration must be longer than the cut-off " +
          s"(${SessionSigningKeysConfig.enabled.cutOffDuration})."
      )

      assertErrors(
        config
          .focus(_.participants)
          .replace(
            Map(
              InstanceName.tryCreate("p1") ->
                participantNodeConfig
                  .focus(_.sequencerClient.defaultMaxSequencingTimeOffset)
                  .replace(
                    NonNegativeFiniteDuration.ofMinutes(
                      SessionSigningKeysConfig.enabled.keyValidityDuration.duration.toMinutes
                    )
                  )
            )
          )
      )(
        s"participant p1: The selected session signing key validity parameters do not align with " +
          s"the current default max sequencing time offset (${SessionSigningKeysConfig.enabled.keyValidityDuration}). " +
          s"Parameters must be chosen so that " +
          s"`keyValidityDuration` - `cutOffDuration` > `defaultMaxSequencingTimeOffset`."
      )

      val invalidKeyEvictionPeriod = defaultKeyValidityDuration
      assertErrors(
        changeSessionSigningKeyParams(
          keyValidityDuration = None,
          keyEvictionPeriod = Some(invalidKeyEvictionPeriod),
        )
      )(
        s"participant p1: The selected session signing key eviction period " +
          s"of $invalidKeyEvictionPeriod must be longer than the key validity duration " +
          s"(${SessionSigningKeysConfig.enabled.keyValidityDuration})."
      )

    }

    "pass config validation with parameters out of bounds and checks disabled" in {
      val invalidKeyValidityDuration = SessionSigningKeysConfig.enabled.keyEvictionPeriod
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = true),
        participants = Map(
          InstanceName.tryCreate("p1") ->
            ParticipantNodeConfig(
              crypto = CryptoConfig(
                provider = Kms,
                kms = Some(KmsConfig.Aws.defaultTestConfig),
                sessionSigningKeys = SessionSigningKeysConfig.enabled.copy(
                  keyValidityDuration = invalidKeyValidityDuration,
                  disableBoundChecks = true,
                ),
              )
            )
        ),
      )

      assertValid(config)

      assertErrors(config.copy(parameters = config.parameters.copy(nonStandardConfig = false)))(
        s"participant p1: Disabling bound checks on session signing key validity parameters is only allowed with a " +
          s"`nonStandardConfig` and must only be used for testing."
      )
    }
  }

  "nodes using authorization services" should {
    def authService(
        secret: NonEmptyString,
        scope: Option[String] = None,
        audience: Option[String] = None,
        privileged: Boolean = false,
        user: Option[AuthorizedUser] = None,
    ): AuthServiceConfig =
      AuthServiceConfig
        .UnsafeJwtHmac256(
          secret = secret,
          targetAudience = audience,
          targetScope = scope,
          privileged = privileged,
          users = user.toList,
        )
    def createConfig(auth: AuthServiceConfig*): CantonConfig =
      CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            ledgerApi = LedgerApiServerConfig(
              authServices = auth.toList
            )
          )
        )
      )
    val (mySecret, mySecret2) =
      (NonEmptyString.tryCreate("pyjama"), NonEmptyString.tryCreate("longjohns"))
    // TODO (i#33090): remove together with the scope-only token format
    // a target scope without a target audience is only valid with scope-only JWTs enabled
    "allow two authorization services with different scopes" in {
      val config = ConfigTransforms.enableScopeOnlyJwt(
        createConfig(
          authService(mySecret, scope = Some("scope1")),
          authService(mySecret2, scope = Some("scope2"), privileged = true),
        )
      )
      assertValid(config)
    }
    "prevent two authorization services with the same scope" in {
      val config = ConfigTransforms.enableScopeOnlyJwt(
        createConfig(
          authService(mySecret, scope = Some("scope1")),
          authService(mySecret2, scope = Some("scope1"), privileged = true),
        )
      )
      assertErrors(config)("Multiple authorization service configured with the same scope in p1")
    }
    "allow two authorization services with different audiences" in {
      val config = createConfig(
        authService(mySecret, audience = Some("audience1")),
        authService(mySecret2, audience = Some("audience2"), privileged = true),
      )
      assertValid(config)
    }
    "prevent two authorization services with the same audience" in {
      val config = createConfig(
        authService(mySecret, audience = Some("audience1")),
        authService(mySecret2, audience = Some("audience1"), privileged = true),
      )
      assertErrors(config)("Multiple authorization service configured with the same audience in p1")
    }

    "prevent privileged authorization service with users" in {
      val config = createConfig(
        authService(
          mySecret2,
          audience = Some("audience1"),
          privileged = true,
          user = Some(
            AuthorizedUser(
              userId = "alice",
              allowedServices = Seq.empty,
            )
          ),
        )
      )
      assertErrors(config)(
        "Authorization service cannot be configured to accept both privileged tokens and tokens for user-lists in p1"
      )
    }
  }

  val flowControlWindow: Option[PositiveInt] = Some(PositiveInt.tryCreate(1024))
  val initialFlowControlWindow: Option[PositiveInt] = Some(PositiveInt.tryCreate(2048))

  private val bothSetSuffix =
    "has both flow-control-window and initial-flow-control-window set, but at most one of them should be set."

  private def serverFlowControlError(nodeName: String, serverName: String): String =
    s"gRPC server config ('$nodeName', $serverName) $bothSetSuffix"

  private def clientFlowControlError(name: String): String =
    s"gRPC client channel config ($name) $bothSetSuffix"

  "serverConfigOnlyOneGrpcControlFlowMode" should {
    "accept config with only one flow control mode on server configs" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            adminApi = AdminServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = None,
            ),
            ledgerApi = LedgerApiServerConfig(
              flowControlWindow = None,
              initialFlowControlWindow = initialFlowControlWindow,
            ),
          )
        ),
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = None,
            )
          )
        ),
      )
      assertValid(config)
    }

    "reject participant admin API server config with both flow control modes" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            adminApi = AdminServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("p1", "admin"))
    }

    "reject participant ledger API server config with both flow control modes" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            ledgerApi = LedgerApiServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("p1", "ledger-api"))
    }

    "reject sequencer public API server config with both flow control modes" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("s1", "sequencer-api"))
    }

    "reject sequencer admin API server config with both flow control modes" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            adminApi = AdminServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("s1", "admin"))
    }

    "reject mediator admin API server config with both flow control modes" in {
      val config = CantonConfig(
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            adminApi = AdminServerConfig(
              flowControlWindow = flowControlWindow,
              initialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("m1", "admin"))
    }

    "reject BFT sequencer P2P server endpoint with both flow control modes" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            sequencer = SequencerConfig.BftSequencer(
              config = BftBlockOrdererConfig(
                initialNetwork = Some(
                  BftBlockOrdererConfig.P2PNetworkConfig(
                    serverEndpoint = BftBlockOrdererConfig.P2PServerConfig(
                      address = "127.0.0.1",
                      internalPort = Some(Port.tryCreate(5000)),
                      externalAddress = "127.0.0.1",
                      externalPort = Port.tryCreate(5000),
                      flowControlWindow = flowControlWindow,
                      initialFlowControlWindow = initialFlowControlWindow,
                    )
                  )
                )
              )
            )
          )
        )
      )
      assertErrors(config)(serverFlowControlError("s1", "peer-to-peer"))
    }
  }

  "jwksCacheMinRefreshInterval" should {
    def configWith(jwksCacheConfig: JwksCacheConfig) =
      CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            ledgerApi = LedgerApiServerConfig(jwksCacheConfig = jwksCacheConfig)
          )
        )
      )
    val prefix = "gRPC server config ('p1', ledger-api) has jwks-cache-config"

    "reject a min-refresh-interval not less than cache-expiration" in {
      assertValid(configWith(JwksCacheConfig()))
      assertErrors(
        configWith(JwksCacheConfig(cacheExpiration = NonNegativeFiniteDuration.ofSeconds(30)))
      )(
        s"$prefix.min-refresh-interval (30 seconds) not less than cache-expiration (30 seconds), so keys expire before they can be refetched."
      )
    }

    "reject an auto-refresh-after less than min-refresh-interval" in {
      assertValid(
        configWith(JwksCacheConfig(autoRefreshAfter = NonNegativeFiniteDuration.ofSeconds(30)))
      )
      assertErrors(
        configWith(JwksCacheConfig(autoRefreshAfter = NonNegativeFiniteDuration.ofSeconds(10)))
      )(
        s"$prefix.auto-refresh-after (10 seconds) less than min-refresh-interval (30 seconds), so background refreshes would only happen every min-refresh-interval."
      )
    }
  }

  "clientChannelParamsOnlyOneGrpcControlFlowMode" should {
    val bothChannelParams: ClientChannelParams = ClientChannelParams.Default.copy(
      flowControlWindow = flowControlWindow,
      initialFlowControlWindow = initialFlowControlWindow,
    )

    "accept config with only one flow control mode on client channel params" in {
      val config = CantonConfig(
        remoteParticipants = Map(
          InstanceName.tryCreate("rp1") -> RemoteParticipantConfig(
            adminApi = FullClientConfig(port = Port.tryCreate(5000)),
            ledgerApi = FullClientConfig(port = Port.tryCreate(5001)),
          )
        )
      )
      assertValid(config)
    }

    "reject remote clock client channel with both flow control modes" in {
      val config = CantonConfig(
        parameters = CantonParameters(
          clock = ClockConfig.RemoteClock(
            remoteApi = FullClientConfig(
              port = Port.tryCreate(5000),
              channel = bothChannelParams,
            )
          )
        ),
        remoteParticipants = Map(
          InstanceName.tryCreate("rp1") -> RemoteParticipantConfig(
            adminApi = FullClientConfig(port = Port.tryCreate(5001)),
            ledgerApi = FullClientConfig(port = Port.tryCreate(5002)),
          )
        ),
      )
      assertErrors(config)(clientFlowControlError("remote clock"))
    }

    "reject mediator sequencer client with both flow control modes" in {
      val config = CantonConfig(
        mediators = Map(
          InstanceName.tryCreate("m1") -> MediatorNodeConfig(
            sequencerClient = SequencerClientConfig(
              channelFlowControlWindow = flowControlWindow,
              channelInitialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(clientFlowControlError("local mediator 'm1', sequencer client"))
    }

    "reject participant sequencer client with both flow control modes" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            sequencerClient = SequencerClientConfig(
              channelFlowControlWindow = flowControlWindow,
              channelInitialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(clientFlowControlError("local participant 'p1', sequencer client"))
    }

    "reject sequencer sequencer client with both flow control modes" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            sequencerClient = SequencerClientConfig(
              channelFlowControlWindow = flowControlWindow,
              channelInitialFlowControlWindow = initialFlowControlWindow,
            )
          )
        )
      )
      assertErrors(config)(clientFlowControlError("local sequencer 's1', sequencer client"))
    }

    "reject remote sequencer client admin API with both flow control modes" in {
      val config = CantonConfig(
        remoteSequencers = Map(
          InstanceName.tryCreate("rs1") -> RemoteSequencerConfig(
            adminApi = FullClientConfig(
              port = Port.tryCreate(5000),
              channel = bothChannelParams,
            ),
            publicApi = SequencerApiClientConfig(
              address = "127.0.0.1",
              port = Port.tryCreate(5001),
            ),
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote sequencer 'rs1', client admin API"))
    }

    "reject remote sequencer public API with both flow control modes" in {
      val config = CantonConfig(
        remoteSequencers = Map(
          InstanceName.tryCreate("rs1") -> RemoteSequencerConfig(
            adminApi = FullClientConfig(port = Port.tryCreate(5000)),
            publicApi = SequencerApiClientConfig(
              address = "127.0.0.1",
              port = Port.tryCreate(5001),
              channel = bothChannelParams,
            ),
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote sequencer 'rs1', public API"))
    }

    "reject remote sequencer gRPC health with both flow control modes" in {
      val config = CantonConfig(
        remoteSequencers = Map(
          InstanceName.tryCreate("rs1") -> RemoteSequencerConfig(
            adminApi = FullClientConfig(port = Port.tryCreate(5000)),
            publicApi = SequencerApiClientConfig(
              address = "127.0.0.1",
              port = Port.tryCreate(5001),
            ),
            grpcHealth = Some(
              FullClientConfig(
                port = Port.tryCreate(5002),
                channel = bothChannelParams,
              )
            ),
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote sequencer 'rs1', gRPC health"))
    }

    "reject remote mediator client admin API with both flow control modes" in {
      val config = CantonConfig(
        remoteMediators = Map(
          InstanceName.tryCreate("rm1") -> RemoteMediatorConfig(
            adminApi = FullClientConfig(
              port = Port.tryCreate(5000),
              channel = bothChannelParams,
            )
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote mediator 'rm1', client admin API"))
    }

    "reject remote participant client admin API with both flow control modes" in {
      val config = CantonConfig(
        remoteParticipants = Map(
          InstanceName.tryCreate("rp1") -> RemoteParticipantConfig(
            adminApi = FullClientConfig(
              port = Port.tryCreate(5000),
              channel = bothChannelParams,
            ),
            ledgerApi = FullClientConfig(port = Port.tryCreate(5001)),
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote participant 'rp1', client admin API"))
    }

    "reject remote participant ledger API with both flow control modes" in {
      val config = CantonConfig(
        remoteParticipants = Map(
          InstanceName.tryCreate("rp1") -> RemoteParticipantConfig(
            adminApi = FullClientConfig(port = Port.tryCreate(5000)),
            ledgerApi = FullClientConfig(
              port = Port.tryCreate(5001),
              channel = bothChannelParams,
            ),
          )
        )
      )
      assertErrors(config)(clientFlowControlError("remote participant 'rp1', ledger API"))
    }

    "reject BFT sequencer P2P peer endpoint with both flow control modes" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            sequencer = SequencerConfig.BftSequencer(
              config = BftBlockOrdererConfig(
                initialNetwork = Some(
                  BftBlockOrdererConfig.P2PNetworkConfig(
                    serverEndpoint = BftBlockOrdererConfig.P2PServerConfig(
                      address = "127.0.0.1",
                      internalPort = Some(Port.tryCreate(5000)),
                      externalAddress = "127.0.0.1",
                      externalPort = Port.tryCreate(5000),
                    ),
                    peerEndpoints = Seq(
                      BftBlockOrdererConfig.P2PEndpointConfig(
                        address = "127.0.0.1",
                        port = Port.tryCreate(5001),
                        channel = bothChannelParams,
                      )
                    ),
                  )
                )
              )
            )
          )
        )
      )
      assertErrors(config)(
        clientFlowControlError("CantonBFT sequencer 's1', P2P endpoint: 127.0.0.1:5001")
      )
    }
  }

  "sequencer channels and ACS replication" should {
    "sequencer nodes reject sequencer channels that one member can block" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            parameters = SequencerNodeParameterConfig(sequencerChannelSupport =
              Some(
                SequencerChannelConfig(
                  maxActiveSequencerChannels = PositiveInt.tryCreate(5),
                  // Could open all 5 channels
                  maxActiveSequencerChannelsPerMember = PositiveInt.tryCreate(5),
                )
              )
            )
          )
        )
      )

      assertErrors(config)(
        "Sequencer node s1 sequencer channels: max-active-sequencer-channels-per-member must be below max-active-sequencer-channels, so that one member always leaves room for a channel between two others"
      )
    }

    "ACS replication source rejects max queue size below source batch size" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(
              acsReplicationSupport = Some(
                AcsReplicationConfig(
                  source = AcsReplicationSourceConfig(
                    acsBatchSize = PositiveInt.tryCreate(20),
                    acsReaderMaxQueueSize = PositiveInt.tryCreate(10),
                  )
                )
              )
            )
          )
        )
      )

      assertErrors(config)(
        "Participant node p1 ACS replication source ACS reader max queue size must be at least the ACS batch size"
      )
    }
  }

  "online party replication" should {
    "participant nodes reject online party replication in standard config" in {
      val config = CantonConfig(
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(alphaOnlinePartyReplicationSupport =
              Some(AlphaOnlinePartyReplicationConfig())
            )
          )
        )
      )

      assertErrors(config)(
        s"Participant node p1 can only enable online party replication in non-standard config"
      )
    }

    "online party replication rejected without ACS replication config" in {
      val config = CantonConfig(
        parameters = CantonParameters(nonStandardConfig = true),
        participants = Map(
          InstanceName.tryCreate("p1") -> ParticipantNodeConfig(
            parameters = ParticipantNodeParameterConfig(
              alphaOnlinePartyReplicationSupport = Some(AlphaOnlinePartyReplicationConfig()),
              acsReplicationSupport = None,
            )
          )
        ),
      )

      assertErrors(config)(
        s"Participant node p1 can only enable online party replication along with ACS replication"
      )
    }
  }

  "reject invalid GCP KMS destroyScheduledDuration values" in {
    def sequencerConfigWithGcpDestroyKeyDuration(
        destroyScheduledDuration: PositiveFiniteDuration
    ): CantonConfig =
      CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            crypto = CryptoConfig(kms =
              Some(
                KmsConfig.Gcp(
                  locationId = "us-east1",
                  projectId = "test-project",
                  keyRingId = "test-key-ring",
                  destroyScheduledDuration = destroyScheduledDuration,
                )
              )
            )
          )
        )
      )

    val validConfig = sequencerConfigWithGcpDestroyKeyDuration(
      PositiveFiniteDuration.ofHours(24)
    )
    assertValid(validConfig)

    val tooShortDuration = PositiveFiniteDuration.ofHours(23)
    val tooShortConfig = sequencerConfigWithGcpDestroyKeyDuration(tooShortDuration)
    assertErrors(tooShortConfig)(
      s"sequencer s1: GCP KMS destroyScheduledDuration must be between 24 hours and 120 days, but is $tooShortDuration."
    )

    val tooLongDuration = PositiveFiniteDuration.ofDays(121)
    val tooLongConfig = sequencerConfigWithGcpDestroyKeyDuration(tooLongDuration)
    assertErrors(tooLongConfig)(
      s"sequencer s1: GCP KMS destroyScheduledDuration must be between 24 hours and 120 days, but is $tooLongDuration."
    )

  }

  "rateLimitingNeedsClientIpHeaders" should {

    "accept rate limits naming a client IP header" in {
      assertValid(
        CantonConfig(
          sequencers = Map(
            InstanceName.tryCreate("s1") -> SequencerNodeConfig(
              publicApi = PublicServerConfig(rateLimiting = Some(RateLimitersConfig()))
            )
          )
        )
      )
    }

    "reject rate limits without a client IP header" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(
              rateLimiting = Some(RateLimitersConfig(clientIpHeaders = Seq.empty))
            )
          )
        )
      )
      assertErrors(config)(
        "gRPC server config ('s1', sequencer-api) configures rate-limiting with an empty " +
          "client-ip-headers, which would fall back to the proxy's TCP socket IP and make all " +
          "clients share a single per-IP limit. Name the proxy's client IP headers, omit " +
          "client-ip-headers to use the defaults, or remove the rate-limiting section to " +
          "disable rate limiting."
      )
    }

    "reject a client IP header that is only whitespace" in {
      val config = CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(
              rateLimiting = Some(RateLimitersConfig(clientIpHeaders = Seq(" ")))
            )
          )
        )
      )
      assertErrors(config)(
        "gRPC server config ('s1', sequencer-api) configures rate-limiting with an empty " +
          "client-ip-headers, which would fall back to the proxy's TCP socket IP and make all " +
          "clients share a single per-IP limit. Name the proxy's client IP headers, omit " +
          "client-ip-headers to use the defaults, or remove the rate-limiting section to " +
          "disable rate limiting."
      )
    }
  }

  "rateLimitingOverridesCanMatch" should {

    def configWithOverrides(
        overrides: Map[String, RateLimitConfig.Simple],
        rateLimiters: Map[String, PerClientIpRateLimitConfig] = Map.empty,
    ): CantonConfig = {
      val perClientIp = PerAttributeRateLimitConfig(attributeOverrides = overrides)
      CantonConfig(
        sequencers = Map(
          InstanceName.tryCreate("s1") -> SequencerNodeConfig(
            publicApi = PublicServerConfig(
              rateLimiting = Some(
                RateLimitersConfig(
                  global = RateLimitersConfig().global.copy(perClientIp = perClientIp),
                  rateLimiters = rateLimiters,
                )
              )
            )
          )
        )
      )
    }

    def overrideError(network: String, problem: String, path: String = "global"): String =
      s"gRPC server config ('s1', sequencer-api) configures rate-limiting with " +
        s"$path.per-client-ip.attribute-overrides key '$network', which $problem"

    val tooSpecific =
      "is more specific than a /64. Clients are rate limited per IPv6 /64, so this override " +
        "can never match. Use a /64 or a wider network. Note that a bare IPv6 address denotes " +
        "a /128."

    val limit = RateLimitConfig(ratePerSecond = 1)

    "accept IPv4 networks and hosts" in {
      assertValid(configWithOverrides(Map("10.0.0.0/8" -> limit, "203.0.113.5" -> limit)))
    }

    "accept an IPv6 /64 and wider" in {
      assertValid(configWithOverrides(Map("2001:db8:1:2::/64" -> limit, "2001:db8::/32" -> limit)))
    }

    "reject a malformed network" in {
      assertErrors(configWithOverrides(Map("10.0.0.0/33" -> limit)))(
        overrideError("10.0.0.0/33", "is not an IP address or network in CIDR notation.")
      )
    }

    "reject an IPv6 scope id naming an interface this host does not have" in {
      assertErrors(configWithOverrides(Map("fe80::1%eth999/64" -> limit)))(
        overrideError("fe80::1%eth999/64", "is not an IP address or network in CIDR notation.")
      )
    }

    "reject an IPv6 network more specific than a /64" in {
      assertErrors(configWithOverrides(Map("2001:db8:1:2::/96" -> limit)))(
        overrideError("2001:db8:1:2::/96", tooSpecific)
      )
    }

    "reject a bare IPv6 address" in {
      assertErrors(configWithOverrides(Map("2001:db8:1:2::1234" -> limit)))(
        overrideError("2001:db8:1:2::1234", tooSpecific)
      )
    }

    "check the overrides of a per method limiter too" in {
      val perMethod = PerClientIpRateLimitConfig(
        ratePerSecond = 10,
        perClientIp = PerAttributeRateLimitConfig(
          attributeOverrides = Map("2001:db8:1:2::1234" -> limit)
        ),
      )
      assertErrors(configWithOverrides(Map.empty, Map("com.example/Method" -> perMethod)))(
        overrideError(
          "2001:db8:1:2::1234",
          tooSpecific,
          path = "rate-limiters.'com.example/Method'",
        )
      )
    }
  }
}
