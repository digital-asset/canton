// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.config

import cats.data.Validated
import cats.instances.list.*
import cats.syntax.foldable.*
import cats.syntax.functor.*
import cats.syntax.functorFilter.*
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveInt}
import com.digitalasset.canton.crypto.SigningKeySpec
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.ClientChannelParams
import com.digitalasset.canton.networking.grpc.ratelimiting.IpCidr
import com.digitalasset.canton.participant.config.{
  AcsReplicationConfig,
  ExtensionServiceConfig,
  ParticipantNodeConfig,
}
import com.digitalasset.canton.sequencing.client.SequencerClientConfig
import com.digitalasset.canton.synchronizer.mediator.MediatorNodeConfig
import com.digitalasset.canton.synchronizer.sequencer.SequencerConfig
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerNodeConfig
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.HandshakeErrors.DeprecatedProtocolVersion
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.common.annotations.VisibleForTesting

import java.net.URI
import scala.concurrent.duration.Duration
import scala.util.Try
import scala.util.chaining.scalaUtilChainingOps

object ConfigValidations extends NamedLogging {

  import TraceContext.Implicits.Empty.*

  override protected def loggerFactory: NamedLoggerFactory = NamedLoggerFactory.root

  type Validation = CantonConfig => Validated[NonEmpty[Seq[String]], Unit]

  private def toValidated(errors: Seq[String]): Validated[NonEmpty[Seq[String]], Unit] = NonEmpty
    .from(errors)
    .map(Validated.invalid[NonEmpty[Seq[String]], Unit])
    .getOrElse(Validated.Valid(()))

  def validate[T >: CantonConfig](
      config: CantonConfig,
      ensurePortsSet: Boolean,
  ): Validated[NonEmpty[Seq[String]], Unit] =
    validations(ensurePortsSet = ensurePortsSet).traverse_(_(config))

  final case class DbAccess(url: String, user: Option[String]) {
    private lazy val urlNoPassword = {
      val uri = new URI(
        url.replace("jdbc:", "")
      )
      val queryNoPassword = Option(uri.getQuery)
        .getOrElse("")
        .split('&')
        .map(param =>
          if (param.startsWith("password=")) ""
          else param
        )
        .mkString
      new URI(uri.getScheme, uri.getAuthority, uri.getPath, queryNoPassword, uri.getFragment)
    }

    override def toString: String =
      s"DbAccess($urlNoPassword, $user)"
  }

  /** Return the list of validations
    *
    * @param ensurePortsSet
    *   If set to true, will validate that ports are set. Should be true in `main`.
    * @return
    */
  protected def validations(ensurePortsSet: Boolean): List[Validation] =
    List[Validation](
      devProtocolVersionRequiresNonStandard,
      alphaProtocolVersionRequiresNonStandard,
      bftBlockOrderingStandaloneModeRequiresNonStandard,
      snapshotDirRequiresNonStandard,
      warnIfUnsafeMinProtocolVersion,
      adminTokenSafetyCheckParticipants,
      adminTokenConfigsMatchOnParticipants,
      topologyAwarePackageSelectionCheckParticipants,
      defaultTrackingTimeoutMustBeLeqMaxTrackingTimeout,
      eitherUserListsOrPrivilegedTokensOnParticipants,
      engineExtensionApiVersionPathSegmentsParticipants,
      engineExtensionTargetPortsParticipants,
      engineExtensionRetryDelaysParticipants,
      validateSelectedSchemes,
      sessionSigningKeysOnlyWithKmsAndSchemesAreSupported,
      mlDsaDefaultSigningKeyNotWithEncryptedPrivateStore,
      sessionSigningKeysParamsValidation,
      distinctScopesAndAudiencesOnAuthServices,
      scopeOnlyJwtRequiresDeprecatedFeatureFlag,
      engineExperimentalExecutionConductorParticipants,
      dbLockFeaturesRequireUsingLockSupportingStorage,
      noDuplicateStorageUnlessReplicated,
      atLeastOneNode,
      sequencerClientRetryDelays,
      awsKmsDisableSSLVerificationRequiresNonStandard,
      gcpKmsDestroyScheduledDurationRangeValidation,
      defaultUpdatesPageSizeMustBeLeqMaximalPageSize,
      defaultAcsPageSizeMustBeLeqMaxPageSize,
      defaultHostedPartiesPageSizeMustBeLeqMaxPageSize,
      validateLegacyContractsV11Enabled,
      serverConfigOnlyOneGrpcControlFlowMode,
      jwksCacheMinRefreshInterval,
      rateLimitingNeedsClientIpHeaders,
      rateLimitingOverridesCanMatch,
      clientChannelParamsOnlyOneGrpcControlFlowMode,
      enforceSequencerChannelConstraints,
      enforceAcsReplicationSupportConstraints,
      onlinePartyReplicationRequiresNonStandardConfig,
    ) ++ (if (ensurePortsSet) List(portsArtSet) else Nil)

  /** Group node configs by db access to find matching db storage configs. Overcomplicated types
    * used are to work around that at this point nodes could have conflicting names so we can't just
    * throw them all in a single map.
    */
  private[config] def extractNormalizedDbAccess[C <: CantonConfig](
      nodeConfigs: Map[String, LocalNodeConfig]*
  ): Map[DbAccess, List[(String, LocalNodeConfig)]] = {
    // Basic attempt to normalize JDBC URL-based configuration and explicit property configuration
    // Limitations: Does not parse nor normalize the JDBC URLs
    def normalize(dbConfig: DbConfig): Option[DbAccess] = {
      import slick.util.ConfigExtensionMethods.*

      val slickConfig = dbConfig.config

      def getPropStr(prop: String): Option[String] =
        slickConfig.getStringOpt(prop).orElse(slickConfig.getStringOpt(s"properties.$prop"))

      def getPropInt(prop: String): Option[Int] =
        slickConfig.getIntOpt(prop).orElse(slickConfig.getIntOpt(s"properties.$prop"))

      def extractUrl: Option[String] =
        getPropStr("url").orElse(getPropStr("jdbcUrl"))

      def extractServerPortDbAsUrl: Option[String] =
        for {
          server <- getPropStr("serverName")
          port <- getPropInt("portNumber")
          dbName <- getPropStr("databaseName")
          url <- dbConfig match {
            case _: DbConfig.H2 => Some(DbConfig.h2Url(dbName))
            case _: DbConfig.Postgres => Some(DbConfig.postgresUrl(server, port, dbName))
            case other => throw new IllegalArgumentException(s"Unsupported DbConfig: $other")
          }
        } yield url

      val user = getPropStr("user")
      extractUrl.orElse(extractServerPortDbAsUrl).map(url => DbAccess(url = url, user = user))
    }

    // combine into a single list of name to config
    val configs = nodeConfigs.map(_.toList).foldLeft(List[(String, LocalNodeConfig)]())(_ ++ _)

    val withStorageConfigs = configs.mapFilter { case (name, config) =>
      config.storage match {
        case dbConfig: DbConfig => normalize(dbConfig).map((_, name, config))
        case _ => None
      }
    }

    withStorageConfigs
      .groupBy { case (dbAccess, _, _) => dbAccess }
      .fmap(_.map { case (_, name, config) =>
        (name, config)
      })
  }

  private[config] def formatNodeList(nodes: List[(String, LocalNodeConfig)]): String =
    nodes.map { case (name, config) => s"${config.nodeTypeName} $name" }.mkString(",")

  @SuppressWarnings(Array("org.wartremover.warts.Product", "org.wartremover.warts.Serializable"))
  private def atLeastOneNode(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val CantonConfig(
      participants,
      sequencers,
      mediators,
      remoteParticipants,
      remoteSequencers,
      remoteMediators,
      _,
      _,
      _,
    ) =
      config
    Validated.cond(
      Seq(
        participants,
        remoteParticipants,
        mediators,
        remoteMediators,
        sequencers,
        remoteSequencers,
      )
        .exists(_.nonEmpty),
      (),
      NonEmpty(Seq, "At least one node must be defined in the configuration"),
    )
  }

  private def portsArtSet(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    def toList(predicate: Boolean, value: => String): List[String] =
      if (predicate) List(value) else Nil

    val errors = config.allLocalNodes.toSeq.flatMap { case (name, nodeConfig) =>
      val adminPortNotSetError = toList(
        nodeConfig.adminApi.internalPort.isEmpty,
        portNotSetError(
          nodeType = nodeConfig.nodeTypeName,
          nodeName = name.unwrap,
          service = "admin-api",
        ),
      )

      val nodeSpecificErrors = nodeConfig match {
        case participant: ParticipantNodeConfig =>
          toList(
            participant.httpLedgerApi.enabled && participant.httpLedgerApi.internalPort.isEmpty,
            portNotSetError(
              nodeType = nodeConfig.nodeTypeName,
              nodeName = name.unwrap,
              service = "http-ledger-api",
              canBeDisabled = true,
            ),
          ) ++ toList(
            participant.ledgerApi.internalPort.isEmpty,
            portNotSetError(
              nodeType = nodeConfig.nodeTypeName,
              nodeName = name.unwrap,
              service = "ledger-api",
            ),
          )

        case sequencer: SequencerNodeConfig =>
          toList(
            sequencer.publicApi.internalPort.isEmpty,
            portNotSetError(
              nodeType = nodeConfig.nodeTypeName,
              nodeName = name.unwrap,
              service = "public-api",
            ),
          )

        case _ => Nil
      }

      adminPortNotSetError ++ nodeSpecificErrors
    }

    toValidated(errors)
  }

  private def portNotSetError(
      nodeType: String,
      nodeName: String,
      service: String,
      intermediate: String = "",
      canBeDisabled: Boolean = false,
  ): String = {
    val base = s"canton.${nodeType}s.$nodeName.$service.${intermediate}port not set"
    if (canBeDisabled)
      s"$base. Either set a port (canton.${nodeType}s.$nodeName.$service.port = <port>) " +
        s"or disable the service (canton.${nodeType}s.$nodeName.$service.enabled = false)."
    else base
  }

  private def devOrAlphaProtocolVersionRequiresNonStandard(
      config: CantonConfig,
      configValueFn: LocalNodeParametersConfig => Boolean,
      configName: String,
  ): Validated[NonEmpty[Seq[String]], Unit] = {

    val errors = config.allLocalNodes.toSeq.mapFilter { case (name, nodeConfig) =>
      val nonStandardConfig = config.parameters.nonStandardConfig
      Option.when(!nonStandardConfig && configValueFn(nodeConfig.parameters))(
        devOrAlphaProtocolVersionRequiresNonStandardError(
          configName = configName,
          nodeType = nodeConfig.nodeTypeName,
          nodeName = name.unwrap,
        )
      )
    }

    toValidated(errors)
  }

  private def devProtocolVersionRequiresNonStandard(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = devOrAlphaProtocolVersionRequiresNonStandard(
    config,
    _.devVersionSupport,
    "dev-version-support",
  )

  private def alphaProtocolVersionRequiresNonStandard(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = devOrAlphaProtocolVersionRequiresNonStandard(
    config,
    _.alphaVersionSupport,
    "alpha-version-support",
  )

  def devOrAlphaProtocolVersionRequiresNonStandardError(
      configName: String,
      nodeType: String,
      nodeName: String,
  ) =
    s"Enabling $configName for $nodeType $nodeName requires you to explicitly set canton.parameters.non-standard-config = yes"

  private def snapshotDirRequiresNonStandard(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {

    val errors = config.allLocalNodes.toSeq.mapFilter {
      case (name, nodeConfig: ParticipantNodeConfig) =>
        val nonStandardConfig = config.parameters.nonStandardConfig
        val snapshotSupportEnabled = nodeConfig.parameters.engine.snapshotDir.nonEmpty
        Option.when(!nonStandardConfig && snapshotSupportEnabled)(
          s"Setting snapshot-dir for ${nodeConfig.nodeTypeName} ${name.unwrap} requires you to explicitly set canton.parameters.non-standard-config = yes"
        )

      case _ =>
        None
    }

    toValidated(errors)
  }

  private def bftBlockOrderingStandaloneModeRequiresNonStandard(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = if (!config.parameters.nonStandardConfig) {
      config.sequencers.toSeq.mapFilter { case (name, config) =>
        config.sequencer match {
          case x: SequencerConfig.BftSequencer =>
            if (x.config.standalone.isDefined)
              Some(bftBlockOrderingStandaloneModeRequiresNonStandardError(name.unwrap))
            else None
          case _ => None
        }
      }
    } else Nil

    toValidated(errors)
  }

  def bftBlockOrderingStandaloneModeRequiresNonStandardError(nodeName: String): String =
    s"Using BftBlockOrdering standalone mode for sequencer $nodeName requires you to explicitly set canton.parameters.non-standard-config = yes"

  private def warnIfUnsafeMinProtocolVersion(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, config) =>
      val minimum = config.parameters.minimumProtocolVersion.map(_.unwrap)
      val isMinimumDeprecatedVersion = minimum.getOrElse(ProtocolVersion.minimum).isDeprecated

      Option.when(isMinimumDeprecatedVersion && !config.parameters.dontWarnOnDeprecatedPV)(
        DeprecatedProtocolVersion.WarnParticipant(name, minimum).cause
      )
    }

    toValidated(errors)
  }

  private def adminTokenSafetyCheckParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, participantConfig) =>
      Option.when(
        !config.parameters.nonStandardConfig && (participantConfig.ledgerApi.adminTokenConfig.fixedAdminToken.isDefined || participantConfig.ledgerApi.adminTokenConfig.actAsAnyPartyClaim)
      )(
        s"Setting a ledger-api.admin-token-config.fixed-admin-token or ledger-api.admin-token-config.act-as-any-party-claim " +
          s"for participant ${name.unwrap} requires you to explicitly set canton.parameters.non-standard-config = yes"
      )
    }
    toValidated(errors)
  }

  private def adminTokenConfigsMatchOnParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, participantConfig) =>
      Option.when(
        participantConfig.ledgerApi.adminTokenConfig.fixedAdminToken.exists(la =>
          participantConfig.adminApi.adminTokenConfig.fixedAdminToken.exists(_ != la)
        )
      )(
        s"if both ledger-api.admin-token-config.fixed-admin-token and admin-api.admin-token-config.fixed-admin-token provided, they must match for participant ${name.unwrap}"
      )
    }
    toValidated(errors)
  }

  private def topologyAwarePackageSelectionCheckParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, participantConfig) =>
      val tapsConfig = participantConfig.ledgerApi.topologyAwarePackageSelection
      Option.when(tapsConfig.maxPassesLimit < tapsConfig.maxPassesDefault)(
        s"For participant ${name.unwrap}, topology-aware-package-selection.max-passes-limit (${tapsConfig.maxPassesLimit}) must be greater than or equal to max-passes-default (${tapsConfig.maxPassesDefault})"
      )
    }
    toValidated(errors)
  }

  private def defaultTrackingTimeoutMustBeLeqMaxTrackingTimeout(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, participantConfig) =>
      val commandService = participantConfig.ledgerApi.commandService
      Option.when(
        commandService.defaultTrackingTimeout.duration > commandService.maxTrackingTimeout.duration
      )(
        s"For participant ${name.unwrap}, ledger-api.command-service.default-tracking-timeout (${commandService.defaultTrackingTimeout}) must be less than or equal to max-tracking-timeout (${commandService.maxTrackingTimeout})"
      )
    }
    toValidated(errors)
  }

  private def engineExperimentalExecutionConductorParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq.mapFilter { case (name, participantConfig) =>
      Option.when(
        participantConfig.parameters.engine.enableExperimentalExecutionConductor && !config.parameters.nonStandardConfig
      )(
        s"Enabling experimental execution conductor on the Daml Engine for participant ${name.unwrap} requires to explicitly set canton.parameters.non-standard-config = true"
      )
    }
    toValidated(errors)
  }

  private def engineExtensionErrors(
      config: CantonConfig
  )(
      validate: (InstanceName, String, ExtensionServiceConfig) => Option[String]
  ): Seq[String] =
    config.participants.toSeq.flatMap { case (name, participantConfig) =>
      participantConfig.parameters.engine.extensions.toSeq.mapFilter {
        case (extensionId, extensionConfig) => validate(name, extensionId, extensionConfig)
      }
    }

  private def engineExtensionApiVersionPathSegmentsParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = engineExtensionErrors(config) { case (name, extensionId, extensionConfig) =>
      Option.when(
        extensionConfig.version == "." ||
          extensionConfig.version == ".." ||
          !extensionConfig.version.matches("[A-Za-z0-9._~-]+")
      )(
        s"For participant ${name.unwrap}, engine.extensions.$extensionId.version must be " +
          "a non-empty URI path segment containing only unreserved characters [A-Za-z0-9._~-], " +
          s"excluding '.' and '..', but found '${extensionConfig.version}'"
      )
    }
    toValidated(errors)
  }

  private def engineExtensionTargetPortsParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = engineExtensionErrors(config) { case (name, extensionId, extensionConfig) =>
      Option.when(extensionConfig.port == Port.Dynamic)(
        s"For participant ${name.unwrap}, engine.extensions.$extensionId.port must not be the " +
          s"dynamic port ${Port.Dynamic}"
      )
    }
    toValidated(errors)
  }

  private def engineExtensionRetryDelaysParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = engineExtensionErrors(config) { case (name, extensionId, extensionConfig) =>
      Option.when(
        extensionConfig.retryInitialDelay.underlying > extensionConfig.retryMaxDelay.underlying
      )(
        s"For participant ${name.unwrap}, engine.extensions.$extensionId retry delays must satisfy retry-initial-delay <= retry-max-delay; " +
          s"respective values are ${extensionConfig.retryInitialDelay.underlying} and ${extensionConfig.retryMaxDelay.underlying}"
      )
    }
    toValidated(errors)
  }

  private def validateSelectedSchemes(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors: Seq[String] = config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      val cryptoConfig = nodeConfig.crypto

      val supportedSigningAlgoSpecs = cryptoConfig.signing.algorithms.allowed
      val supportedSigningKeySpecs = cryptoConfig.signing.keys.allowed
      val supportedEncryptionAlgoSpecs = cryptoConfig.encryption.algorithms.allowed
      val supportedEncryptionKeySpecs = cryptoConfig.encryption.keys.allowed

      def prefixErrors(validated: Seq[String]): Seq[String] =
        validated.map(err => s"${nodeConfig.nodeTypeName} $nodeName: $err")

      val signingAlgoCheck: Seq[String] =
        cryptoConfig.signing.algorithms.default.zip(supportedSigningAlgoSpecs) match {
          case Some((default, allowed)) if !allowed.contains(default) =>
            Seq(
              s"The selected signing algorithm specification, $default, is not supported. Supported " +
                s"algorithms: $allowed."
            )
          case _ => Nil
        }

      val signingKeyCheck: Seq[String] =
        cryptoConfig.signing.keys.default.zip(supportedSigningKeySpecs) match {
          case Some((default, allowed)) if !allowed.contains(default) =>
            Seq(
              s"The selected signing key specification, $default, is not supported. Supported " +
                s"keys: $allowed."
            )
          case _ => Nil
        }

      val signingKeySpecRelationCheck: Seq[String] =
        supportedSigningKeySpecs match {
          case Some(specs) =>
            val allowedSpecs =
              supportedSigningAlgoSpecs.toList.flatten.flatMap(_.supportedSigningKeySpecs).toSet
            if (allowedSpecs.nonEmpty && !specs.subsetOf(allowedSpecs))
              Seq(
                s"The allowed signing key specifications ($specs) are not all supported by the allowed " +
                  s"signing algorithms. Supported keys for those algorithms are: $allowedSpecs."
              )
            else Nil
          case None => Nil
        }

      val signingAlgoSpecRelationCheck: Seq[String] =
        supportedSigningKeySpecs match {
          case Some(specs) =>
            supportedSigningAlgoSpecs.toList.flatten.foldLeft(List.empty[String]) {
              case (state, algoSpec) =>
                if (algoSpec.supportedSigningKeySpecs.intersect(specs).isEmpty)
                  state :+ s"The signing algorithm specification $algoSpec does not include any key " +
                    s"specification supported by this node. Supported key specifications: $specs."
                else state
            }
          case None => Nil
        }

      val encryptionAlgoCheck: Seq[String] =
        cryptoConfig.encryption.algorithms.default.zip(supportedEncryptionAlgoSpecs) match {
          case Some((default, allowed)) if !allowed.contains(default) =>
            Seq(
              s"The selected encryption algorithm specification, $default, is not supported. Supported " +
                s"algorithms: $allowed."
            )
          case _ => Nil
        }

      val encryptionKeyCheck: Seq[String] =
        cryptoConfig.encryption.keys.default.zip(supportedEncryptionKeySpecs) match {
          case Some((default, allowed)) if !allowed.contains(default) =>
            Seq(
              s"The selected encryption key specification, $default, is not supported. Supported " +
                s"keys: $allowed."
            )
          case _ => Nil
        }

      val encryptionKeySpecRelationCheck: Seq[String] =
        supportedEncryptionKeySpecs match {
          case Some(specs) =>
            val allowedSpecs =
              supportedEncryptionAlgoSpecs.toList.flatten
                .flatMap(_.supportedEncryptionKeySpecs)
                .toSet
            if (allowedSpecs.nonEmpty && !specs.subsetOf(allowedSpecs))
              Seq(
                s"The allowed encryption key specifications ($specs) are not all supported by the " +
                  s"allowed encryption algorithms. Supported keys for those algorithms are: $allowedSpecs."
              )
            else Nil
          case None => Nil
        }

      val encryptionAlgoSpecRelationCheck: Seq[String] =
        supportedEncryptionKeySpecs match {
          case Some(specs) =>
            supportedEncryptionAlgoSpecs.toList.flatten.foldLeft(List.empty[String]) {
              case (state, algoSpec) =>
                if (algoSpec.supportedEncryptionKeySpecs.intersect(specs).isEmpty)
                  state :+ s"The encryption algorithm specification $algoSpec does not include any key " +
                    s"specification supported by this node. Supported key specifications: $specs."
                else state
            }
          case None => Nil
        }

      // only one supported scheme for symmetric, hash, and pbkdf; no need to check them.

      val allChecksForNode =
        signingAlgoCheck ++ signingKeyCheck ++ signingKeySpecRelationCheck ++ signingAlgoSpecRelationCheck ++
          encryptionAlgoCheck ++ encryptionKeyCheck ++ encryptionKeySpecRelationCheck ++ encryptionAlgoSpecRelationCheck

      prefixErrors(allChecksForNode)
    }
    toValidated(errors)
  }

  private def mlDsaDefaultSigningKeyNotWithEncryptedPrivateStore(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors: Seq[String] = config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      val cryptoConfig = nodeConfig.crypto
      Option.when(
        cryptoConfig.privateKeyStore.encryption.exists(!_.reverted) &&
          cryptoConfig.signing.keys.default.contains(SigningKeySpec.MlDsa65)
      )(
        s"${nodeConfig.nodeTypeName} $nodeName: The default signing key specification " +
          s"${SigningKeySpec.MlDsa65} is not supported with an encrypted private key store: its private " +
          "keys exceed the 4096 bytes that the KMS can encrypt. To use ML-DSA-65 with a KMS, store the keys " +
          "in the KMS (`crypto.provider = kms`) instead."
      )
    }
    toValidated(errors)
  }

  private def sessionSigningKeysOnlyWithKmsAndSchemesAreSupported(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors: Seq[String] = config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      def prefixErrors(validated: Seq[String]): Seq[String] =
        validated.map(err => s"${nodeConfig.nodeTypeName} $nodeName: $err")

      val cryptoConfig = nodeConfig.crypto
      val sessionSigningKeysConfig = cryptoConfig.sessionSigningKeys

      val errorList = if (sessionSigningKeysConfig.enabled) {
        cryptoConfig.provider match {
          case provider
              if (provider == CryptoProvider.Kms && cryptoConfig.kms.isDefined) || config.parameters.nonStandardConfig =>
            val supportedAlgoSpecs =
              cryptoConfig.signing.algorithms.allowed
                .getOrElse(cryptoConfig.provider.signingAlgorithms.supported)
            val supportedKeySpecs =
              cryptoConfig.signing.keys.allowed
                .getOrElse(cryptoConfig.provider.signingKeys.supported)

            // check that the signing algorithm spec configured for session keys is supported
            val signingAlgoCheck: Seq[String] =
              if (!supportedAlgoSpecs.contains(sessionSigningKeysConfig.signingAlgorithmSpec))
                Seq(
                  s"The selected signing algorithm specification, ${sessionSigningKeysConfig.signingAlgorithmSpec}, " +
                    s"for session signing keys is not supported. Supported algorithms: $supportedAlgoSpecs."
                )
              else Nil

            // check that the signing key spec configured for session keys is supported
            val signingKeyCheck: Seq[String] =
              if (!supportedKeySpecs.contains(sessionSigningKeysConfig.signingKeySpec))
                Seq(
                  s"The selected signing key specification, ${sessionSigningKeysConfig.signingKeySpec}, " +
                    s"for session signing keys is not supported. Supported keys: $supportedKeySpecs."
                )
              else Nil

            signingAlgoCheck ++ signingKeyCheck
          case _ =>
            Seq(
              "Session signing keys should only be enabled when using a KMS provider, as they generate extra traffic " +
                "and only provide a positive impact on latency and performance when a KMS is used. " +
                "If you still want to enable session keys without a KMS, you must set `non-standard-config = true`."
            )
        }
      } else Nil
      prefixErrors(errorList)
    }
    toValidated(errors)
  }

  /** Minimum allowed key validity must satisfy:
    *   - (> 2 × cutOff) → to ensure there is a usable duration for the key's validity.
    *   - (> toleranceShift + cutOff) → to ensure there is still a usable period "in the future" for
    *     the key.
    */
  @VisibleForTesting
  def minValidityDuration(toleranceShiftDuration: Duration, cutOffDuration: Duration): Duration = {
    val cutOff2x = cutOffDuration.mul(2.0)
    val tolerancePlusCutOff = toleranceShiftDuration + cutOffDuration

    cutOff2x.max(tolerancePlusCutOff)
  }

  private def sessionSigningKeysParamsValidation(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors: Seq[String] = config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      def prefixErrors(validated: Seq[String]): Seq[String] =
        validated.map(err => s"${nodeConfig.nodeTypeName} $nodeName: $err")

      val nonStandardConfig = config.parameters.nonStandardConfig

      val maxSequencingTimeOffset =
        nodeConfig.sequencerClient.defaultMaxSequencingTimeOffset

      val cryptoConfig = nodeConfig.crypto
      val sessionSigningKeysConfig = cryptoConfig.sessionSigningKeys

      val keyValidityDuration = sessionSigningKeysConfig.keyValidityDuration
      val toleranceShiftDuration = sessionSigningKeysConfig.toleranceShiftDuration
      val cutOffDuration = sessionSigningKeysConfig.cutOffDuration
      val keyEvictionPeriod = sessionSigningKeysConfig.keyEvictionPeriod

      val minValidity =
        minValidityDuration(toleranceShiftDuration.duration, cutOffDuration.duration)

      val errorList =
        // skip checks if session signing keys are disabled or bound checks are turned off
        if (
          !sessionSigningKeysConfig.enabled || (sessionSigningKeysConfig.disableBoundChecks && nonStandardConfig)
        ) Nil
        else if (sessionSigningKeysConfig.disableBoundChecks && !nonStandardConfig)
          Seq(
            s"Disabling bound checks on session signing key validity parameters is only allowed with a " +
              s"`nonStandardConfig` and must only be used for testing."
          )
        else if (keyValidityDuration.duration <= minValidity)
          Seq(
            s"The selected session signing key validity duration of $keyValidityDuration " +
              s"is too short. It must be longer than ${NonNegativeFiniteDuration.tryFromDuration(minValidity)}."
          )
        // tolerance > cut-off → to ensure a freshly generated key can be picked for the current timestamp.
        else if (toleranceShiftDuration.duration <= cutOffDuration.duration)
          Seq(
            s"The selected session signing key tolerance shift duration of " +
              s"$toleranceShiftDuration must be longer than the cut-off (" +
              s"$cutOffDuration)."
          )
        // keyValidity - cut-off > maxSequencingTimeOffset → to ensure that when the default max
        // sequencing time is used, we can pick a key that remains valid until that time.
        else if (
          (keyValidityDuration.duration - cutOffDuration.duration) <=
            maxSequencingTimeOffset.duration
        )
          Seq(
            s"The selected session signing key validity parameters do not align with " +
              s"the current default max sequencing time offset ($maxSequencingTimeOffset). " +
              s"Parameters must be chosen so that " +
              s"`keyValidityDuration` - `cutOffDuration` > `defaultMaxSequencingTimeOffset`."
          )
        else if (keyEvictionPeriod.duration <= keyValidityDuration.duration)
          Seq(
            s"The selected session signing key eviction period of " +
              s"$keyEvictionPeriod must be longer than the key validity duration (" +
              s"$keyValidityDuration)."
          )
        else Nil
      prefixErrors(errorList)
    }
    toValidated(errors)
  }

  private def eitherUserListsOrPrivilegedTokensOnParticipants(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val errors = config.participants.toSeq
      .flatMap { case (name, participantConfig) =>
        participantConfig.adminApi.authServices.map(name -> _) ++
          participantConfig.ledgerApi.authServices.map(name -> _)
      }
      .mapFilter { case (name, authService) =>
        Option.when(
          authService.privileged && authService.users.nonEmpty
        )(
          s"Authorization service cannot be configured to accept both privileged tokens and tokens for user-lists in ${name.unwrap}"
        )
      }
    NonEmpty
      .from(errors)
      .map(Validated.invalid[NonEmpty[Seq[String]], Unit])
      .getOrElse(Validated.Valid(()))
  }

  private def distinctScopesAndAudiencesOnAuthServices(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    def checkDuplicates(
        name: String,
        attrName: String,
        extract: AuthServiceConfig => Option[String],
        authServices: Seq[AuthServiceConfig],
    ) = {
      val attributes = authServices.flatMap(extract)
      Option
        .when(
          attributes.sizeIs != attributes.distinct.sizeIs
        )(
          s"Multiple authorization service configured with the same $attrName in $name"
        )
        .toList
    }

    val errors = config.participants.toSeq
      .flatMap { case (name, participantConfig) =>
        List(
          name -> participantConfig.adminApi.authServices,
          name -> participantConfig.ledgerApi.authServices,
        )
      }
      .flatMap { case (name, authServices) =>
        checkDuplicates(name.unwrap, "scope", _.targetScope, authServices) ++
          checkDuplicates(name.unwrap, "audience", _.targetAudience, authServices)
      }
    NonEmpty
      .from(errors)
      .map(Validated.invalid[NonEmpty[Seq[String]], Unit])
      .getOrElse(Validated.Valid(()))
  }

  // TODO (i#33090): reject scope-only auth services unconditionally once the token format is removed
  private def scopeOnlyJwtRequiresDeprecatedFeatureFlag(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    def isScopeOnly(authService: AuthServiceConfig): Boolean =
      authService.targetScope.isDefined && authService.targetAudience.isEmpty

    def scopeOnlyJwtDisabledError(nodeType: String, nodeName: String, api: String): String =
      s"canton.${nodeType}s.$nodeName.$api.auth-services configures a target-scope without a target-audience, " +
        s"which only scope-only JWTs can satisfy. ${DeprecatedFeaturesConfig.ScopeOnlyJwtDisabledMessage}"

    val errors =
      if (config.features.deprecated.enableScopeOnlyJwt) Nil
      else
        config.allLocalNodes.toSeq.flatMap { case (name, nodeConfig) =>
          val apis = Seq("admin-api" -> nodeConfig.adminApi.authServices) ++ (nodeConfig match {
            case participant: ParticipantNodeConfig =>
              Seq("ledger-api" -> participant.ledgerApi.authServices)
            case _ => Nil
          })
          apis.collect {
            case (api, authServices) if authServices.exists(isScopeOnly) =>
              scopeOnlyJwtDisabledError(nodeConfig.nodeTypeName, name.unwrap, api)
          }
        }

    toValidated(errors)
  }

  private def sequencerClientRetryDelays(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val sequencerClientConfigs =
      config.allLocalNodes.fmap(_.sequencerClient)

    def checkSequencerClientConfig(
        ref: InstanceName,
        config: SequencerClientConfig,
    ): Validated[NonEmpty[Seq[String]], Unit] =
      Validated.cond(
        config.initialConnectionRetryDelay.underlying <= config.warnDisconnectDelay.underlying &&
          config.warnDisconnectDelay.underlying <= config.maxConnectionRetryDelay.underlying,
        (),
        NonEmpty(
          Seq,
          s"Retry delay configuration for '$ref' sequencer client doesn't respect the condition initialConnectionRetryDelay <= warnDisconnectDelay <= maxConnectionRetryDelay; " +
            s"respective values are (${config.initialConnectionRetryDelay.underlying}, ${config.warnDisconnectDelay.underlying}, ${config.maxConnectionRetryDelay.underlying})",
        ),
      )

    sequencerClientConfigs.toSeq.traverse_ { case (ref, sequencerClientConfig) =>
      checkSequencerClientConfig(ref, sequencerClientConfig)
    }
  }

  /** If a participant is using replicated storage then it requires using a database that supports
    * locking.
    */
  private def dbLockFeaturesRequireUsingLockSupportingStorage(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    def verifySupportedStorage(
        nodeType: String,
        nodeName: String,
        feature: String,
        config: LocalNodeConfig,
    ): Option[String] =
      Option.when(!DbLockConfig.isSupportedConfig(config.storage))(
        s"$nodeType node $nodeName must be configured to use Postgres for storage to use $feature"
      )

    val participantNodeValidations = config.participantsByString
      .filter(
        _._2.replication.exists(_.isEnabled)
      ) // only replicated participants need to use lock based storage
      .toSeq
      .mapFilter { case (name, node) =>
        verifySupportedStorage("Participant", name, "replication", node)
      }

    toValidated(participantNodeValidations)
  }

  /** Validate the config that the storage configuration is not shared between nodes unless for
    * replicated participants.
    */
  private def noDuplicateStorageUnlessReplicated(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    def allReplicatedParticipants(nodes: List[(String, LocalNodeConfig)]): Boolean =
      nodes
        .map(_._2)
        .forall(PartialFunction.cond(_) { case cfg: ParticipantNodeConfig =>
          cfg.replication.exists(_.isEnabled)
        })

    def allHighlyAvailableMediators(nodes: List[(String, LocalNodeConfig)]): Boolean =
      nodes
        .map(_._2)
        .forall(PartialFunction.cond(_) { case cfg: MediatorNodeConfig =>
          cfg.replicationEnabled
        })

    def requiresSharedStorage(nodes: List[(String, LocalNodeConfig)]): Boolean =
      allReplicatedParticipants(nodes) || allHighlyAvailableMediators(nodes)

    val dbAccessToNodes = ConfigValidations.extractNormalizedDbAccess(
      config.participantsByString,
      config.sequencersByString,
      config.mediatorsByString,
    )

    val errors = dbAccessToNodes.toSeq
      .mapFilter {
        case (dbAccess, nodes) if nodes.sizeIs > 1 && !requiresSharedStorage(nodes) =>
          Option(s"Nodes ${formatNodeList(nodes)} share same DB access: $dbAccess")
        case _ => None
      }

    toValidated(errors)
  }

  private def awsKmsDisableSSLVerificationRequiresNonStandard(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {

    val errors = config.allLocalNodes.toSeq.mapFilter { case (name, nodeConfig) =>
      val nonStandardConfig = config.parameters.nonStandardConfig

      nodeConfig.crypto.kms.collect { case aws: KmsConfig.Aws =>
        Option.when(!nonStandardConfig && aws.disableSslVerification)(
          awsKmsDisableSSLVerificationRequiresNonStandardError(
            nodeType = nodeConfig.nodeTypeName,
            nodeName = name.unwrap,
          )
        )
      }.flatten
    }

    toValidated(errors)
  }

  def awsKmsDisableSSLVerificationRequiresNonStandardError(nodeType: String, nodeName: String) =
    s"Disabling SSL verification for AWS KMS on $nodeType $nodeName requires you to explicitly set canton.parameters.non-standard-config = yes"

  private def gcpKmsDestroyScheduledDurationRangeValidation(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = {
    val min = PositiveFiniteDuration.ofHours(24)
    val max = PositiveFiniteDuration.ofDays(120)

    val errors = config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      nodeConfig.crypto.kms.collect { case gcp: KmsConfig.Gcp =>
        Option.when(
          gcp.destroyScheduledDuration.duration < min.duration ||
            gcp.destroyScheduledDuration.duration > max.duration
        )(
          s"${nodeConfig.nodeTypeName} $nodeName: GCP KMS destroyScheduledDuration must be between 24 hours and 120 days, but is ${gcp.destroyScheduledDuration}."
        )
      }.flatten
    }

    toValidated(errors)
  }

  private def defaultUpdatesPageSizeMustBeLeqMaximalPageSize(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated(config.participants.flatMap { case (name, nodeConfig) =>
      nodeConfig.ledgerApi.updateService.pipe(usc =>
        Option.when(usc.defaultUpdatesPageSize > usc.maxUpdatesPageSize)(
          s"Default updates page size is larger than maximal page size ${usc.maxUpdatesPageSize} in config for participant ${name.unwrap}"
        )
      )
    }.toSeq)

  private def defaultAcsPageSizeMustBeLeqMaxPageSize(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated(config.participants.flatMap { case (name, nodeConfig) =>
      nodeConfig.ledgerApi.stateService.pipe(ssc =>
        Option.when(ssc.defaultAcsPageSize > ssc.maxAcsPageSize)(
          s"Default ACS page size is larger than max page size ${ssc.maxAcsPageSize} in config for participant ${name.unwrap}"
        )
      )
    }.toSeq)

  private def defaultHostedPartiesPageSizeMustBeLeqMaxPageSize(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated(config.participants.flatMap { case (name, nodeConfig) =>
      nodeConfig.ledgerApi.stateService.pipe(ssc =>
        Option.when(ssc.defaultHostedPartiesPageSize > ssc.maxHostedPartiesPageSize)(
          s"Default hosted parties page size is larger than max page size ${ssc.maxHostedPartiesPageSize} in config for participant ${name.unwrap}"
        )
      )
    }.toSeq)

  private def validateLegacyContractsV11Enabled(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated {
      val errors = Seq.newBuilder[String]

      for ((name, participantConfig) <- config.participants) {
        if (
          !config.parameters.nonStandardConfig && !participantConfig.parameters.validateLegacyContractsV11
        )
          errors += s"Participant $name has 'parameters.validate-legacy-contracts-v-11' disabled. " +
            s"This should only be disabled if advised by the Digital Asset support. " +
            s"Set 'canton.parameters.non-standard-config = true' to override."
      }

      errors.result()
    }

  /** The gRPC server configs of all local nodes. Note that their may be multiple configs per node.
    */
  private def serverConfigs(config: CantonConfig): Seq[(InstanceName, ServerConfig)] =
    config.allLocalNodes.toSeq.flatMap { case (nodeName, nodeConfig) =>
      (
        Seq[ServerConfig](nodeConfig.adminApi) ++
          (nodeConfig match {
            case sequencer: SequencerNodeConfig =>
              val bftEndpoints = sequencer.sequencer match {
                case sequencerConfig: SequencerConfig.BftSequencer =>
                  sequencerConfig.config.initialNetwork.map(_.serverEndpoint).toList
                case _ => Nil
              }
              sequencer.publicApi +: bftEndpoints
            case participant: ParticipantNodeConfig => Seq(participant.ledgerApi)
            case _: MediatorNodeConfig => Nil // No public API
            case _ => Nil // Tests
          })
      ).map(nodeName -> _)
    }

  private def serverConfigOnlyOneGrpcControlFlowMode(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated(serverConfigs(config).collect {
      case (nodeName, serverConfig)
          if serverConfig.flowControlWindow.isDefined && serverConfig.initialFlowControlWindow.isDefined =>
        s"gRPC server config ('$nodeName', ${serverConfig.name}) has both " +
          "flow-control-window and initial-flow-control-window set, " +
          "but at most one of them should be set."
    })

  private def jwksCacheMinRefreshInterval(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated(serverConfigs(config).flatMap { case (nodeName, serverConfig) =>
      val cacheConfig = serverConfig.jwksCacheConfig
      val minRefreshInterval = cacheConfig.minRefreshInterval.underlying
      val cacheExpiration = cacheConfig.cacheExpiration.underlying
      val autoRefreshAfter = cacheConfig.autoRefreshAfter.underlying
      val prefix = s"gRPC server config ('$nodeName', ${serverConfig.name}) has jwks-cache-config"
      Seq(
        Option.when(minRefreshInterval >= cacheExpiration)(
          s"$prefix.min-refresh-interval ($minRefreshInterval) not less than " +
            s"cache-expiration ($cacheExpiration), so keys expire before they can be refetched."
        ),
        Option.when(autoRefreshAfter > Duration.Zero && autoRefreshAfter < minRefreshInterval)(
          s"$prefix.auto-refresh-after ($autoRefreshAfter) less than " +
            s"min-refresh-interval ($minRefreshInterval), so background refreshes would only " +
            "happen every min-refresh-interval."
        ),
      ).flatten
    })

  /** An api configured with rate limits but without a header to read the client IP from would limit
    * every client of a proxy as one, which is unlikely to be what the operator meant, so the node
    * refuses to start instead of silently rate limiting the proxy.
    */
  private def rateLimitingNeedsClientIpHeaders(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated {
      val errors = Seq.newBuilder[String]

      // the sequencer public api is the only api offering the section, see PublicServerConfig
      config.sequencers.foreach { case (nodeName, sequencer) =>
        sequencer.publicApi.rateLimiting.foreach { rateLimiting =>
          if (rateLimiting.clientIpHeaders.forall(_.trim.isEmpty))
            errors.addOne(
              s"gRPC server config ('$nodeName', ${sequencer.publicApi.name}) configures " +
                "rate-limiting with an empty client-ip-headers, which would fall back to the " +
                "proxy's TCP socket IP and make all clients share a single per-IP limit. " +
                "Name the proxy's client IP headers, omit client-ip-headers to use the " +
                "defaults, or remove the rate-limiting section to disable rate limiting."
            )
        }
      }

      errors.result()
    }

  /** A rate limit override is keyed by an IP network (`attribute-overrides`), and an unusable key
    * is worth rejecting at startup for two reasons.
    *
    * A malformed key is only parsed when the limiter it belongs to is built, which for `default`
    * and for an entry of `rate-limiters` happens on the first request to the method it limits, and
    * the resulting exception is not caught, so the method stays broken for every later request too.
    *
    * An IPv6 key more specific than a `/64` can never match, because
    * [[com.digitalasset.canton.networking.grpc.ratelimiting.IpAwareRateLimitInterceptor.rateLimitKey]]
    * collapses a client IPv6 address to its `/64` so that a client cannot rotate interface ids to
    * get a fresh budget. Such an override would silently apply the limit it was meant to replace.
    */
  private def rateLimitingOverridesCanMatch(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated {
      val errors = Seq.newBuilder[String]

      config.sequencers.foreach { case (nodeName, sequencer) =>
        sequencer.publicApi.rateLimiting.foreach { rateLimiting =>
          val limiters = Seq(
            "global" -> rateLimiting.global,
            "default" -> rateLimiting.default,
          ) ++ rateLimiting.rateLimiters.toSeq.map { case (method, limiter) =>
            s"rate-limiters.'$method'" -> limiter
          }

          limiters.foreach { case (path, limiter) =>
            limiter.perClientIp.attributeOverrides.keys.foreach { network =>
              def error(problem: String): Unit =
                errors.addOne(
                  s"gRPC server config ('$nodeName', ${sequencer.publicApi.name}) configures " +
                    s"rate-limiting with $path.per-client-ip.attribute-overrides key " +
                    s"'$network', which $problem"
                )

              // `IpCidr.parse` throws rather than returning `None` on an IPv6 scope id naming an
              // interface that does not exist on this host, such as `fe80::1%eth999`, so the
              // throw is turned into one more validation error instead of an uncaught exception
              // at node startup
              Try(IpCidr.parse(network)).toOption.flatten match {
                case None =>
                  error("is not an IP address or network in CIDR notation.")
                case Some(parsed) if parsed.addressBits == 128 && parsed.prefixLength > 64 =>
                  error(
                    "is more specific than a /64. Clients are rate limited per IPv6 /64, so " +
                      "this override can never match. Use a /64 or a wider network. Note that " +
                      "a bare IPv6 address denotes a /128."
                  )
                case Some(_) => ()
              }
            }
          }
        }
      }

      errors.result()
    }

  def clientChannelParamsOnlyOneGrpcControlFlowMode(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] =
    toValidated {
      val errors = Seq.newBuilder[String]

      def validateFlowControlWindows(
          flowControlWindow: Option[PositiveInt],
          initialFlowControlWindow: Option[PositiveInt],
          name: String,
      ): Unit =
        if (flowControlWindow.isDefined && initialFlowControlWindow.isDefined)
          errors.addOne(
            s"gRPC client channel config ($name) has both flow-control-window and initial-flow-control-window set, " +
              "but at most one of them should be set."
          )

      def validateClientChannelParams(
          clientChannelParams: ClientChannelParams,
          name: String,
      ): Unit =
        validateFlowControlWindows(
          clientChannelParams.flowControlWindow,
          clientChannelParams.initialFlowControlWindow,
          name,
        )

      config.parameters.clock match {
        case ClockConfig.RemoteClock(remoteApi) =>
          validateClientChannelParams(remoteApi.channel, "remote clock")
        case _ => ()
      }

      config.allLocalNodes.foreach { case (nodeName, nodeConfig) =>
        nodeConfig match {
          case sequencer: SequencerNodeConfig =>
            validateFlowControlWindows(
              sequencer.sequencerClient.channelFlowControlWindow,
              sequencer.sequencerClient.channelInitialFlowControlWindow,
              s"local sequencer '$nodeName', sequencer client",
            )
            sequencer.sequencer match {
              case sequencerConfig: SequencerConfig.BftSequencer =>
                sequencerConfig.config.initialNetwork.foreach(initialNetwork =>
                  initialNetwork.peerEndpoints.foreach { peerEndpoint =>
                    validateClientChannelParams(
                      peerEndpoint.channel,
                      s"CantonBFT sequencer '$nodeName', P2P endpoint: ${peerEndpoint.endpointAsString}",
                    )
                  }
                )
              case _ => ()
            }
          case mediator: MediatorNodeConfig =>
            validateFlowControlWindows(
              mediator.sequencerClient.channelFlowControlWindow,
              mediator.sequencerClient.channelInitialFlowControlWindow,
              s"local mediator '$nodeName', sequencer client",
            )
          case participant: ParticipantNodeConfig =>
            validateFlowControlWindows(
              participant.sequencerClient.channelFlowControlWindow,
              participant.sequencerClient.channelInitialFlowControlWindow,
              s"local participant '$nodeName', sequencer client",
            )
          case _ => () // Tests
        }
      }

      config.remoteSequencers.foreach { case (nodeName, nodeConfig) =>
        validateClientChannelParams(
          nodeConfig.clientAdminApi.channel,
          s"remote sequencer '$nodeName', client admin API",
        )
        validateClientChannelParams(
          nodeConfig.publicApi.channel,
          s"remote sequencer '$nodeName', public API",
        )
        nodeConfig.grpcHealth.foreach(grpcHealth =>
          validateClientChannelParams(
            grpcHealth.channel,
            s"remote sequencer '$nodeName', gRPC health",
          )
        )
      }

      config.remoteMediators.foreach { case (nodeName, nodeConfig) =>
        validateClientChannelParams(
          nodeConfig.clientAdminApi.channel,
          s"remote mediator '$nodeName', client admin API",
        )
      }

      config.remoteParticipants.foreach { case (nodeName, nodeConfig) =>
        validateClientChannelParams(
          nodeConfig.clientAdminApi.channel,
          s"remote participant '$nodeName', client admin API",
        )
        validateClientChannelParams(
          nodeConfig.clientLedgerApi.channel,
          s"remote participant '$nodeName', ledger API",
        )
      }

      errors.result()
    }

  def enforceSequencerChannelConstraints(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = toValidated {
    config.sequencers.toSeq.flatMap { case (name, config) =>
      config.parameters.sequencerChannelSupport.toList.collect {
        case channels
            if channels.maxActiveSequencerChannelsPerMember.value >=
              channels.maxActiveSequencerChannels.value =>
          s"Sequencer node $name sequencer channels: max-active-sequencer-channels-per-member must be below max-active-sequencer-channels, so that one member always leaves room for a channel between two others"
      }
    }
  }

  def enforceAcsReplicationSupportConstraints(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = toValidated {
    val errors = Seq.newBuilder[String]

    config.participants.foreach { case (name, config) =>
      if (
        config.parameters.alphaOnlinePartyReplicationSupport.nonEmpty && config.parameters.acsReplicationSupport.isEmpty
      ) {
        errors.addOne(
          s"Participant node $name can only enable online party replication along with ACS replication"
        )
      }

      config.parameters.acsReplicationSupport match {
        case None =>
        case Some(AcsReplicationConfig(source, _, _)) =>
          if (source.acsBatchSize > source.acsReaderMaxQueueSize) {
            errors.addOne(
              s"Participant node $name ACS replication source ACS reader max queue size must be at least the ACS batch size"
            )
          }
      }
    }
    errors.result()
  }

  def onlinePartyReplicationRequiresNonStandardConfig(
      config: CantonConfig
  ): Validated[NonEmpty[Seq[String]], Unit] = if (config.parameters.nonStandardConfig)
    Validated.Valid(())
  else
    toValidated {
      val errors = Seq.newBuilder[String]

      config.participants.foreach { case (name, config) =>
        if (config.parameters.alphaOnlinePartyReplicationSupport.nonEmpty) {
          errors.addOne(
            s"Participant node $name can only enable online party replication in non-standard config"
          )
        }
      }
      errors.result()
    }
}
