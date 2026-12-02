// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import cats.syntax.either.*
import cats.syntax.traverse.*
import com.digitalasset.canton.admin.api.client.data.crypto.{
  CryptoKeyFormat,
  HashAlgorithm,
  RequiredEncryptionSpecs,
  RequiredSigningSpecs,
  SymmetricKeyScheme,
}
import com.digitalasset.canton.config.CryptoConfig
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.console.ConsoleEnvironment
import com.digitalasset.canton.crypto.{
  SignatureFormat,
  CryptoKeyFormat as CryptoKeyFormatInternal,
  HashAlgorithm as HashAlgorithmInternal,
  RequiredEncryptionSpecs as RequiredEncryptionSpecsInternal,
  RequiredSigningSpecs as RequiredSigningSpecsInternal,
  SymmetricKeyScheme as SymmetricKeySchemeInternal,
}
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters.InvalidDynamicSynchronizerParameters
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.protocol.{
  v30,
  v31,
  v32,
  v33,
  AcsCommitmentsCatchUpParameters as AcsCommitmentsCatchUpParametersInternal,
  DynamicSynchronizerParameters as DynamicSynchronizerParametersInternal,
  OnboardingRestriction as OnboardingRestrictionInternal,
  StaticSynchronizerParameters as StaticSynchronizerParametersInternal,
  SynchronizerLimits as InternalSynchronizerLimits,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.{ParsingResult, parseRequired}
import com.digitalasset.canton.synchronizer.config.SynchronizerParametersConfig
import com.digitalasset.canton.time.{
  Clock,
  PositiveSeconds,
  RemoteClock,
  SimClock,
  NonNegativeFiniteDuration as InternalNonNegativeFiniteDuration,
}
import com.digitalasset.canton.util.BinaryFileUtil
import com.digitalasset.canton.validation.{ProtoUnvalidatedSeq, ProtoValidation}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{ProtoDeserializationError, config, crypto as SynchronizerCrypto}
import com.digitalasset.nonempty.NonEmpty
import com.digitalasset.nonempty.NonEmptyUtil.instances.*
import io.scalaland.chimney.dsl.*

import scala.Ordering.Implicits.*
import scala.annotation.nowarn

final case class StaticSynchronizerParameters(
    requiredSigningSpecs: RequiredSigningSpecs,
    requiredEncryptionSpecs: RequiredEncryptionSpecs,
    requiredSymmetricKeySchemes: NonEmpty[Set[SymmetricKeyScheme]],
    requiredHashAlgorithms: NonEmpty[Set[HashAlgorithm]],
    requiredCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]],
    requiredSignatureFormats: NonEmpty[Set[SignatureFormat]],
    topologyChangeDelay: config.NonNegativeFiniteDuration,
    enableTransparencyChecks: Boolean,
    protocolVersion: ProtocolVersion,
    serial: NonNegativeInt,
    synchronizerLimits: SynchronizerLimits,
) extends PrettyPrintingFromCompanion {
  @deprecated("Recreate the StaticSynchronizerParameters manually", since = "3.6")
  def writeToFile(outputFile: String)(implicit consoleEnvironment: ConsoleEnvironment): Unit =
    BinaryFileUtil.writeByteStringToFile(
      outputFile,
      toInternal.valueOr(consoleEnvironment.raiseError).toByteString,
    )

  def toInternal: Either[String, StaticSynchronizerParametersInternal] =
    // Cannot use Chimney's `transformInto` because `StaticSynchronizerParametersInternal`'s constructor
    // is private to enforce its invariants
    StaticSynchronizerParametersInternal
      .create(
        requiredSigningSpecs = requiredSigningSpecs.transformInto[RequiredSigningSpecsInternal],
        requiredEncryptionSpecs =
          requiredEncryptionSpecs.transformInto[RequiredEncryptionSpecsInternal],
        requiredSymmetricKeySchemes =
          requiredSymmetricKeySchemes.transformInto[NonEmpty[Set[SymmetricKeySchemeInternal]]],
        requiredHashAlgorithms =
          requiredHashAlgorithms.transformInto[NonEmpty[Set[HashAlgorithmInternal]]],
        requiredCryptoKeyFormats =
          requiredCryptoKeyFormats.transformInto[NonEmpty[Set[CryptoKeyFormatInternal]]]: @nowarn(
            "msg=Der in object CryptoKeyFormat is deprecated"
          ),
        requiredSignatureFormats = requiredSignatureFormats,
        topologyChangeDelay = topologyChangeDelay.toInternal,
        enableTransparencyChecks = enableTransparencyChecks,
        protocolVersion = protocolVersion,
        serial = serial,
        synchronizerLimits = synchronizerLimits.toInternal,
      )
      .leftMap(_.toString)

  override def prettyCompanion: PrettyPrintingCompanion[StaticSynchronizerParameters] =
    StaticSynchronizerParameters
}

object StaticSynchronizerParameters extends PrettyPrintingCompanion[StaticSynchronizerParameters] {
  override protected val pretty: Pretty[StaticSynchronizerParameters] = prettyOfClass(
    param("required signing specs", _.requiredSigningSpecs),
    param("required encryption specs", _.requiredEncryptionSpecs),
    param("required symmetric key schemes", _.requiredSymmetricKeySchemes),
    param("required hash algorithms", _.requiredHashAlgorithms),
    param("required crypto key formats", _.requiredCryptoKeyFormats),
    param("topology change delay", _.topologyChangeDelay),
    paramIfTrue("enable transparency checks", _.enableTransparencyChecks),
    param("protocol version", _.protocolVersion),
    param("serial", _.serial),
    param("synchronizer limits", _.synchronizerLimits),
  )

  // This method is unsafe. Not prefixing by `try` to have nicer docs snippets.
  def fromConfig(
      config: SynchronizerParametersConfig,
      cryptoConfig: CryptoConfig,
      protocolVersion: ProtocolVersion,
      serial: NonNegativeInt = NonNegativeInt.zero,
  ): StaticSynchronizerParameters = {
    val internal = config
      .toStaticSynchronizerParameters(cryptoConfig, protocolVersion, serial)
      .valueOr(err =>
        throw new IllegalArgumentException(
          s"Cannot instantiate static synchronizer parameters: $err"
        )
      )

    StaticSynchronizerParameters(internal)
  }

  @deprecated(
    "Use StaticSynchronizerParameters.defaults(CryptoConfig(), ...) instead",
    since = "3.6.0",
  )
  def defaultsWithoutKMS(
      protocolVersion: ProtocolVersion,
      serial: NonNegativeInt = NonNegativeInt.zero,
      topologyChangeDelay: config.NonNegativeFiniteDuration =
        StaticSynchronizerParametersInternal.defaultTopologyChangeDelay.toConfig,
  ): StaticSynchronizerParameters =
    defaults(CryptoConfig(), protocolVersion, serial, topologyChangeDelay)

  // This method is unsafe. Not prefixing by `try` to have nicer docs snippets.
  def defaults(
      cryptoConfig: CryptoConfig,
      protocolVersion: ProtocolVersion,
      serial: NonNegativeInt = NonNegativeInt.zero,
      topologyChangeDelay: config.NonNegativeFiniteDuration =
        StaticSynchronizerParametersInternal.defaultTopologyChangeDelay.toConfig,
  ): StaticSynchronizerParameters = {
    val internal = SynchronizerParametersConfig(topologyChangeDelay = Some(topologyChangeDelay))
      .toStaticSynchronizerParameters(cryptoConfig, protocolVersion, serial)
      .valueOr(err =>
        throw new IllegalArgumentException(
          s"Cannot instantiate static synchronizer parameters: $err"
        )
      )
    StaticSynchronizerParameters(internal)
  }

  def defaults(
      protocolVersion: ProtocolVersion
  ): StaticSynchronizerParameters =
    defaults(CryptoConfig(), protocolVersion)

  private[canton] def initialValues(
      clock: Clock,
      protocolVersion: ProtocolVersion,
      serial: NonNegativeInt = NonNegativeInt.zero,
  ): StaticSynchronizerParameters = {
    val topologyChangeDelay = clock match {
      case _: SimClock | _: RemoteClock =>
        StaticSynchronizerParametersInternal.defaultTopologyChangeDelayNonStandardClock
      case _ => StaticSynchronizerParametersInternal.defaultTopologyChangeDelay
    }
    defaults(CryptoConfig(), protocolVersion, serial, topologyChangeDelay.toConfig)
  }

  def apply(
      synchronizer: StaticSynchronizerParametersInternal
  ): StaticSynchronizerParameters =
    synchronizer.transformInto[StaticSynchronizerParameters]: @nowarn(
      "msg=Der in object CryptoKeyFormat is deprecated"
    )

  @deprecated("Recreate the StaticSynchronizerParameters manually", since = "3.6")
  def tryReadFromFile(inputFile: String): StaticSynchronizerParameters = {
    val staticSynchronizerParametersInternal = StaticSynchronizerParametersInternal
      .readFromTrustedFile(inputFile)
      .valueOr(err =>
        throw new IllegalArgumentException(
          s"Reading static synchronizer parameters from file $inputFile failed: $err"
        )
      )

    StaticSynchronizerParameters(staticSynchronizerParametersInternal)
  }

  private def parseRequiredSet[P, A](
      field: String,
      content: ProtoUnvalidatedSeq[P],
      parse: (P, String) => ParsingResult[A],
  ): ParsingResult[NonEmpty[Set[A]]] =
    ProtoValidation
      .validateLength(
        content,
        field,
        ProtocolVersionValidation.AlwaysValidation,
        ProtoValidation.MaxCollectionSize,
      )
      .flatMap(ProtoConverter.parseRequiredNonEmpty(parse(_, field), field, _))
      .map(_.toSet)

  def fromProtoV31(
      synchronizerParametersP: v31.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] = {
    val v31.StaticSynchronizerParameters(
      requiredSigningSpecsOP,
      requiredEncryptionSpecsOP,
      requiredSymmetricKeySchemesP,
      requiredHashAlgorithmsP,
      requiredCryptoKeyFormatsP,
      requiredSignatureFormatsP,
      protocolVersionP,
      serialP,
      enableTransparencyChecks,
      topologyChangeDelayP,
      synchronizerLimitsP,
    ) = synchronizerParametersP

    for {
      requiredSigningSpecsP <- requiredSigningSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_signing_specs"
        )
      )
      requiredSigningAlgorithmSpecs <- parseRequiredSet(
        "required_signing_algorithm_specs",
        requiredSigningSpecsP.algorithms,
        SynchronizerCrypto.SigningAlgorithmSpec.fromProtoEnum,
      )
      requiredSigningKeySpecs <- parseRequiredSet(
        "required_signing_key_specs",
        requiredSigningSpecsP.keys,
        SynchronizerCrypto.SigningKeySpec.fromProtoEnum,
      )
      requiredEncryptionSpecsP <- requiredEncryptionSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_encryption_specs"
        )
      )
      requiredEncryptionAlgorithmSpecs <- parseRequiredSet(
        "required_encryption_algorithm_specs",
        requiredEncryptionSpecsP.algorithms,
        SynchronizerCrypto.EncryptionAlgorithmSpec.fromProtoEnum,
      )
      requiredEncryptionKeySpecs <- parseRequiredSet(
        "required_encryption_key_specs",
        requiredEncryptionSpecsP.keys,
        SynchronizerCrypto.EncryptionKeySpec.fromProtoEnum,
      )
      requiredSymmetricKeySchemes <- parseRequiredSet(
        "required_symmetric_key_schemes",
        requiredSymmetricKeySchemesP,
        SynchronizerCrypto.SymmetricKeyScheme.fromProtoEnum,
      )
      requiredHashAlgorithms <- parseRequiredSet(
        "required_hash_algorithms",
        requiredHashAlgorithmsP,
        SynchronizerCrypto.HashAlgorithm.fromProtoEnum,
      )
      requiredCryptoKeyFormats <- parseRequiredSet(
        "required_crypto_key_formats",
        requiredCryptoKeyFormatsP,
        SynchronizerCrypto.CryptoKeyFormat.fromProtoEnum,
      )
      requiredSignatureFormats <- parseRequiredSet(
        "required_signature_formats",
        requiredSignatureFormatsP,
        SynchronizerCrypto.SignatureFormat.fromProtoEnum,
      )
      topologyChangeDelay <- ProtoConverter
        .required("topology_change_delay", topologyChangeDelayP)
        .flatMap(
          config.NonNegativeFiniteDuration.fromProtoPrimitive(
            ProtocolVersionValidation.AlwaysValidation,
            "topology_change_delay",
            _,
          )
        )
      // Data in the console is not really validated, so we allow for deleted
      protocolVersion <- ProtocolVersion.fromProtoPrimitive(protocolVersionP, allowDeleted = true)
      serial <- ProtoConverter.parseNonNegativeInt("serial", serialP)
      synchronizerLimits <- parseRequired(
        InternalSynchronizerLimits.fromProtoV31,
        "synchronizer_limits",
        synchronizerLimitsP,
      )

      staticSynchronizerParameters <- StaticSynchronizerParametersInternal
        .create(
          SynchronizerCrypto
            .RequiredSigningSpecs(requiredSigningAlgorithmSpecs, requiredSigningKeySpecs),
          SynchronizerCrypto
            .RequiredEncryptionSpecs(requiredEncryptionAlgorithmSpecs, requiredEncryptionKeySpecs),
          requiredSymmetricKeySchemes,
          requiredHashAlgorithms,
          requiredCryptoKeyFormats,
          requiredSignatureFormats,
          topologyChangeDelay.toInternal,
          enableTransparencyChecks,
          protocolVersion,
          serial,
          synchronizerLimits,
        )
        .leftMap(_.toProtoDeserializationError)
    } yield StaticSynchronizerParameters(staticSynchronizerParameters)
  }

  def fromProtoV32(
      synchronizerParametersP: v32.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] = {
    val v32.StaticSynchronizerParameters(
      requiredSigningSpecsOP,
      requiredEncryptionSpecsOP,
      requiredSymmetricKeySchemesP,
      requiredHashAlgorithmsP,
      requiredCryptoKeyFormatsP,
      requiredSignatureFormatsP,
      protocolVersionP,
      serialP,
      enableTransparencyChecks,
      topologyChangeDelayP,
      synchronizerLimitsP,
    ) = synchronizerParametersP

    for {
      requiredSigningSpecsP <- requiredSigningSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_signing_specs"
        )
      )
      requiredSigningAlgorithmSpecs <- parseRequiredSet(
        "required_signing_algorithm_specs",
        requiredSigningSpecsP.algorithms,
        SynchronizerCrypto.SigningAlgorithmSpec.fromProtoEnum,
      )
      requiredSigningKeySpecs <- parseRequiredSet(
        "required_signing_key_specs",
        requiredSigningSpecsP.keys,
        SynchronizerCrypto.SigningKeySpec.fromProtoEnum,
      )
      requiredEncryptionSpecsP <- requiredEncryptionSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_encryption_specs"
        )
      )
      requiredEncryptionAlgorithmSpecs <- parseRequiredSet(
        "required_encryption_algorithm_specs",
        requiredEncryptionSpecsP.algorithms,
        SynchronizerCrypto.EncryptionAlgorithmSpec.fromProtoEnum,
      )
      requiredEncryptionKeySpecs <- parseRequiredSet(
        "required_encryption_key_specs",
        requiredEncryptionSpecsP.keys,
        SynchronizerCrypto.EncryptionKeySpec.fromProtoEnum,
      )
      requiredSymmetricKeySchemes <- parseRequiredSet(
        "required_symmetric_key_schemes",
        requiredSymmetricKeySchemesP,
        SynchronizerCrypto.SymmetricKeyScheme.fromProtoEnum,
      )
      requiredHashAlgorithms <- parseRequiredSet(
        "required_hash_algorithms",
        requiredHashAlgorithmsP,
        SynchronizerCrypto.HashAlgorithm.fromProtoEnum,
      )
      requiredCryptoKeyFormats <- parseRequiredSet(
        "required_crypto_key_formats",
        requiredCryptoKeyFormatsP,
        SynchronizerCrypto.CryptoKeyFormat.fromProtoEnum,
      )
      requiredSignatureFormats <- parseRequiredSet(
        "required_signature_formats",
        requiredSignatureFormatsP,
        SynchronizerCrypto.SignatureFormat.fromProtoEnum,
      )
      topologyChangeDelay <- ProtoConverter
        .required("topology_change_delay", topologyChangeDelayP)
        .flatMap(
          config.NonNegativeFiniteDuration.fromProtoPrimitive(
            ProtocolVersionValidation.AlwaysValidation,
            "topology_change_delay",
            _,
          )
        )
      // Data in the console is not really validated, so we allow for deleted
      protocolVersion <- ProtocolVersion.fromProtoPrimitive(protocolVersionP, allowDeleted = true)
      serial <- ProtoConverter.parseNonNegativeInt("serial", serialP)
      synchronizerLimits <- parseRequired(
        InternalSynchronizerLimits.fromProtoV32,
        "synchronizer_limits",
        synchronizerLimitsP,
      )

      staticSynchronizerParameters <- StaticSynchronizerParametersInternal
        .create(
          SynchronizerCrypto
            .RequiredSigningSpecs(requiredSigningAlgorithmSpecs, requiredSigningKeySpecs),
          SynchronizerCrypto
            .RequiredEncryptionSpecs(requiredEncryptionAlgorithmSpecs, requiredEncryptionKeySpecs),
          requiredSymmetricKeySchemes,
          requiredHashAlgorithms,
          requiredCryptoKeyFormats,
          requiredSignatureFormats,
          topologyChangeDelay.toInternal,
          enableTransparencyChecks,
          protocolVersion,
          serial,
          synchronizerLimits,
        )
        .leftMap(_.toProtoDeserializationError)
    } yield StaticSynchronizerParameters(staticSynchronizerParameters)
  }

  def fromProtoV33(
      synchronizerParametersP: v33.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] = {
    val v33.StaticSynchronizerParameters(
      requiredSigningSpecsOP,
      requiredEncryptionSpecsOP,
      requiredSymmetricKeySchemesP,
      requiredHashAlgorithmsP,
      requiredCryptoKeyFormatsP,
      requiredSignatureFormatsP,
      protocolVersionP,
      serialP,
      enableTransparencyChecks,
      topologyChangeDelayP,
      synchronizerLimitsP,
    ) = synchronizerParametersP

    for {
      requiredSigningSpecsP <- requiredSigningSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_signing_specs"
        )
      )
      requiredSigningAlgorithmSpecs <- parseRequiredSet(
        "required_signing_algorithm_specs",
        requiredSigningSpecsP.algorithms,
        SynchronizerCrypto.SigningAlgorithmSpec.fromProtoEnum,
      )
      requiredSigningKeySpecs <- parseRequiredSet(
        "required_signing_key_specs",
        requiredSigningSpecsP.keys,
        SynchronizerCrypto.SigningKeySpec.fromProtoEnum,
      )
      requiredEncryptionSpecsP <- requiredEncryptionSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_encryption_specs"
        )
      )
      requiredEncryptionAlgorithmSpecs <- parseRequiredSet(
        "required_encryption_algorithm_specs",
        requiredEncryptionSpecsP.algorithms,
        SynchronizerCrypto.EncryptionAlgorithmSpec.fromProtoEnum,
      )
      requiredEncryptionKeySpecs <- parseRequiredSet(
        "required_encryption_key_specs",
        requiredEncryptionSpecsP.keys,
        SynchronizerCrypto.EncryptionKeySpec.fromProtoEnum,
      )
      requiredSymmetricKeySchemes <- parseRequiredSet(
        "required_symmetric_key_schemes",
        requiredSymmetricKeySchemesP,
        SynchronizerCrypto.SymmetricKeyScheme.fromProtoEnum,
      )
      requiredHashAlgorithms <- parseRequiredSet(
        "required_hash_algorithms",
        requiredHashAlgorithmsP,
        SynchronizerCrypto.HashAlgorithm.fromProtoEnum,
      )
      requiredCryptoKeyFormats <- parseRequiredSet(
        "required_crypto_key_formats",
        requiredCryptoKeyFormatsP,
        SynchronizerCrypto.CryptoKeyFormat.fromProtoEnum,
      )
      requiredSignatureFormats <- parseRequiredSet(
        "required_signature_formats",
        requiredSignatureFormatsP,
        SynchronizerCrypto.SignatureFormat.fromProtoEnum,
      )
      topologyChangeDelay <- ProtoConverter
        .required("topology_change_delay", topologyChangeDelayP)
        .flatMap(
          config.NonNegativeFiniteDuration.fromProtoPrimitive(
            ProtocolVersionValidation.AlwaysValidation,
            "topology_change_delay",
            _,
          )
        )
      // Data in the console is not really validated, so we allow for deleted
      protocolVersion <- ProtocolVersion.fromProtoPrimitive(protocolVersionP, allowDeleted = true)
      serial <- ProtoConverter.parseNonNegativeInt("serial", serialP)
      synchronizerLimits <- parseRequired(
        InternalSynchronizerLimits.fromProtoV33,
        "synchronizer_limits",
        synchronizerLimitsP,
      )

      staticSynchronizerParameters <- StaticSynchronizerParametersInternal
        .create(
          SynchronizerCrypto
            .RequiredSigningSpecs(requiredSigningAlgorithmSpecs, requiredSigningKeySpecs),
          SynchronizerCrypto
            .RequiredEncryptionSpecs(requiredEncryptionAlgorithmSpecs, requiredEncryptionKeySpecs),
          requiredSymmetricKeySchemes,
          requiredHashAlgorithms,
          requiredCryptoKeyFormats,
          requiredSignatureFormats,
          topologyChangeDelay.toInternal,
          enableTransparencyChecks,
          protocolVersion,
          serial,
          synchronizerLimits,
        )
        .leftMap(_.toProtoDeserializationError)
    } yield StaticSynchronizerParameters(staticSynchronizerParameters)
  }
}

// TODO(#15650) Properly expose new BFT parameters and synchronizer limits
final case class DynamicSynchronizerParameters(
    confirmationResponseTimeout: config.NonNegativeFiniteDuration,
    mediatorReactionTimeout: config.NonNegativeFiniteDuration,
    assignmentExclusivityTimeout: config.NonNegativeFiniteDuration,
    ledgerTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
    mediatorDeduplicationTimeout: config.NonNegativeFiniteDuration,
    reconciliationInterval: config.PositiveDurationSeconds,
    maxRequestSize: NonNegativeInt,
    sequencerAggregateSubmissionTimeout: config.NonNegativeFiniteDuration,
    trafficControl: Option[TrafficControlParameters],
    onboardingRestriction: OnboardingRestriction,
    acsCommitmentsCatchUp: Option[AcsCommitmentsCatchUpParameters],
    participantSynchronizerLimits: ParticipantSynchronizerLimits,
    preparationTimeRecordTimeTolerance: config.NonNegativeFiniteDuration,
) extends PrettyPrintingFromCompanion {

  def decisionTimeout: config.NonNegativeFiniteDuration =
    confirmationResponseTimeout + mediatorReactionTimeout

  @inline def confirmationRequestsMaxRate: NonNegativeInt =
    participantSynchronizerLimits.confirmationRequestsMaxRate

  if (preparationTimeRecordTimeTolerance * 2 > mediatorDeduplicationTimeout)
    throw new InvalidDynamicSynchronizerParameters(
      s"The preparationTimeRecordTimeTolerance ($preparationTimeRecordTimeTolerance) must be at most half of the " +
        s"mediatorDeduplicationTimeout ($mediatorDeduplicationTimeout)."
    )

  // https://docs.google.com/document/d/1tpPbzv2s6bjbekVGBn6X5VZuw0oOTHek5c30CBo4UkI/edit#bookmark=id.1dzc6dxxlpca
  // Originally the validation was done on ledgerTimeRecordTimeTolerance, but was moved to preparationTimeRecordTimeTolerance
  // instead when the parameter was introduced
  private[canton] def compatibleWithNewPreparationTimeRecordTimeTolerance(
      newPreparationTimeRecordTimeTolerance: config.NonNegativeFiniteDuration
  ): Boolean =
    // If false, a new request may receive the same submission time as a previous request and the previous
    // request may be evicted too early from the mediator's deduplication store.
    // Thus, an attacker may assign the same UUID to both requests.
    // See i9028 for a detailed design. (This is the second clause of item 2 of Lemma 2).
    preparationTimeRecordTimeTolerance + newPreparationTimeRecordTimeTolerance <= mediatorDeduplicationTimeout

  override def prettyCompanion: PrettyPrintingCompanion[DynamicSynchronizerParameters] =
    DynamicSynchronizerParameters

  def update(
      confirmationResponseTimeout: config.NonNegativeFiniteDuration = confirmationResponseTimeout,
      mediatorReactionTimeout: config.NonNegativeFiniteDuration = mediatorReactionTimeout,
      assignmentExclusivityTimeout: config.NonNegativeFiniteDuration = assignmentExclusivityTimeout,
      ledgerTimeRecordTimeTolerance: config.NonNegativeFiniteDuration =
        ledgerTimeRecordTimeTolerance,
      mediatorDeduplicationTimeout: config.NonNegativeFiniteDuration = mediatorDeduplicationTimeout,
      reconciliationInterval: config.PositiveDurationSeconds = reconciliationInterval,
      confirmationRequestsMaxRate: NonNegativeInt = confirmationRequestsMaxRate,
      maxRequestSize: NonNegativeInt = maxRequestSize,
      sequencerAggregateSubmissionTimeout: config.NonNegativeFiniteDuration =
        sequencerAggregateSubmissionTimeout,
      trafficControl: Option[TrafficControlParameters] = trafficControl,
      onboardingRestriction: OnboardingRestriction = onboardingRestriction,
      acsCommitmentsCatchUpParameters: Option[AcsCommitmentsCatchUpParameters] =
        acsCommitmentsCatchUp,
      preparationTimeRecordTimeTolerance: config.NonNegativeFiniteDuration =
        preparationTimeRecordTimeTolerance,
  ): DynamicSynchronizerParameters = this.copy(
    confirmationResponseTimeout = confirmationResponseTimeout,
    mediatorReactionTimeout = mediatorReactionTimeout,
    assignmentExclusivityTimeout = assignmentExclusivityTimeout,
    ledgerTimeRecordTimeTolerance = ledgerTimeRecordTimeTolerance,
    mediatorDeduplicationTimeout = mediatorDeduplicationTimeout,
    reconciliationInterval = reconciliationInterval,
    maxRequestSize = maxRequestSize,
    sequencerAggregateSubmissionTimeout = sequencerAggregateSubmissionTimeout,
    trafficControl = trafficControl,
    onboardingRestriction = onboardingRestriction,
    acsCommitmentsCatchUp = acsCommitmentsCatchUpParameters,
    participantSynchronizerLimits = ParticipantSynchronizerLimits(confirmationRequestsMaxRate),
    preparationTimeRecordTimeTolerance = preparationTimeRecordTimeTolerance,
  )

  private[canton] def toInternal(
      protocolVersion: ProtocolVersion
  ): Either[String, DynamicSynchronizerParametersInternal] = {
    val rpv = DynamicSynchronizerParametersInternal
      .protocolVersionRepresentativeFor(protocolVersion)
    for {
      // cannot use chimney here: the internal constructor is private to enforce its invariants
      acsCommitmentsCatchUpInternal <- acsCommitmentsCatchUp.traverse(_.toInternal)
      internalDynamicSynchronizerParameters <- DynamicSynchronizerParametersInternal
        .create(
          confirmationResponseTimeout =
            InternalNonNegativeFiniteDuration.fromConfig(confirmationResponseTimeout),
          mediatorReactionTimeout =
            InternalNonNegativeFiniteDuration.fromConfig(mediatorReactionTimeout),
          assignmentExclusivityTimeout =
            InternalNonNegativeFiniteDuration.fromConfig(assignmentExclusivityTimeout),
          ledgerTimeRecordTimeTolerance =
            InternalNonNegativeFiniteDuration.fromConfig(ledgerTimeRecordTimeTolerance),
          mediatorDeduplicationTimeout =
            InternalNonNegativeFiniteDuration.fromConfig(mediatorDeduplicationTimeout),
          reconciliationInterval = PositiveSeconds.fromConfig(reconciliationInterval),
          maxRequestSize = MaxRequestSize(maxRequestSize),
          sequencerAggregateSubmissionTimeout =
            InternalNonNegativeFiniteDuration.fromConfig(sequencerAggregateSubmissionTimeout),
          trafficControl = trafficControl.map(_.toInternal),
          onboardingRestriction =
            onboardingRestriction.transformInto[OnboardingRestrictionInternal],
          acsCommitmentsCatchUpParameters = acsCommitmentsCatchUpInternal,
          participantSynchronizerLimits = participantSynchronizerLimits.toInternal,
          preparationTimeRecordTimeTolerance =
            InternalNonNegativeFiniteDuration.fromConfig(preparationTimeRecordTimeTolerance),
        )(rpv)
        .leftMap(_.toString)
    } yield internalDynamicSynchronizerParameters
  }
}

object DynamicSynchronizerParameters
    extends PrettyPrintingCompanion[DynamicSynchronizerParameters] {
  override protected val pretty: Pretty[DynamicSynchronizerParameters] =
    prettyOfClass(
      param("confirmation response timeout", _.confirmationResponseTimeout),
      param("mediator reaction timeout", _.mediatorReactionTimeout),
      param("assignment exclusivity timeout", _.assignmentExclusivityTimeout),
      param("ledger time record time tolerance", _.ledgerTimeRecordTimeTolerance),
      param("mediator deduplication timeout", _.mediatorDeduplicationTimeout),
      param("reconciliation interval", _.reconciliationInterval),
      param("confirmation requests max rate", _.confirmationRequestsMaxRate),
      param("max request size", _.maxRequestSize.value),
      param("sequencer aggregate submission timeout", _.sequencerAggregateSubmissionTimeout),
      paramIfDefined("traffic control", _.trafficControl),
      paramIfDefined("ACS commitment catchup", _.acsCommitmentsCatchUp),
      param("participant synchronizer limits", _.participantSynchronizerLimits),
      param("preparation time record time tolerance", _.preparationTimeRecordTimeTolerance),
      param("onboarding restriction", _.onboardingRestriction),
    )

  private[canton] def initialValues(protocolVersion: ProtocolVersion) =
    DynamicSynchronizerParameters(
      DynamicSynchronizerParametersInternal.initialValues(protocolVersion)
    )

  def apply(
      synchronizer: DynamicSynchronizerParametersInternal
  ): DynamicSynchronizerParameters =
    synchronizer.transformInto[DynamicSynchronizerParameters]
}

sealed trait OnboardingRestriction
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def toProtoV30: v30.OnboardingRestriction
  def isLocked: Boolean
  def isRestricted: Boolean
  final def isOpen: Boolean = !isLocked

  override def prettyCompanion: PrettyPrintingCompanion[OnboardingRestriction] =
    OnboardingRestriction
}

object OnboardingRestriction extends PrettyPrintingCompanion[OnboardingRestriction] {
  override protected val pretty: Pretty[OnboardingRestriction] =
    prettyOfObject[OnboardingRestriction]

  def fromProtoV30(
      onboardingRestrictionP: v30.OnboardingRestriction
  ): ParsingResult[OnboardingRestriction] = onboardingRestrictionP match {
    case v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNRESTRICTED_OPEN =>
      Right(UnrestrictedOpen)
    case v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNRESTRICTED_LOCKED =>
      Right(UnrestrictedLocked)
    case v30.OnboardingRestriction.ONBOARDING_RESTRICTION_RESTRICTED_OPEN => Right(RestrictedOpen)
    case v30.OnboardingRestriction.ONBOARDING_RESTRICTION_RESTRICTED_LOCKED =>
      Right(RestrictedLocked)
    case v30.OnboardingRestriction.Unrecognized(value) =>
      Left(ProtoDeserializationError.UnrecognizedEnum("onboarding_restriction", value))
    case v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNSPECIFIED =>
      Left(ProtoDeserializationError.FieldNotSet("onboarding_restriction"))
  }

  /** Anyone can join */
  final case object UnrestrictedOpen extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNRESTRICTED_OPEN

    override def isLocked: Boolean = false
    override def isRestricted: Boolean = false
  }

  /** In theory, anyone can join, except now, the registration procedure is closed */
  final case object UnrestrictedLocked extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNRESTRICTED_LOCKED

    override def isLocked: Boolean = true
    override def isRestricted: Boolean = false
  }

  /** Only participants on the allowlist can join
    *
    * Requires the synchronizer owners to issue a valid ParticipantSynchronizerPermission
    * transaction
    */
  final case object RestrictedOpen extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_RESTRICTED_OPEN

    override def isLocked: Boolean = false
    override def isRestricted: Boolean = true
  }

  /** Only participants on the allowlist can join in theory, except now, the registration procedure
    * is closed
    */
  final case object RestrictedLocked extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_RESTRICTED_LOCKED

    override def isLocked: Boolean = true
    override def isRestricted: Boolean = true
  }
}

final case class AcsCommitmentsCatchUpParameters(
    catchUpIntervalSkip: PositiveInt,
    nrIntervalsToTriggerCatchUp: PositiveInt,
) extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[AcsCommitmentsCatchUpParameters] =
    AcsCommitmentsCatchUpParameters

  /** The internal representation enforces invariants on these values, so the conversion can fail.
    */
  private[canton] def toInternal: Either[String, AcsCommitmentsCatchUpParametersInternal] =
    AcsCommitmentsCatchUpParametersInternal.create(catchUpIntervalSkip, nrIntervalsToTriggerCatchUp)
}

object AcsCommitmentsCatchUpParameters
    extends PrettyPrintingCompanion[AcsCommitmentsCatchUpParameters] {
  override protected val pretty: Pretty[AcsCommitmentsCatchUpParameters] =
    prettyOfClass(
      param("catch up interval skip", _.catchUpIntervalSkip),
      param("number of intervals to trigger catch up", _.nrIntervalsToTriggerCatchUp),
    )
}
