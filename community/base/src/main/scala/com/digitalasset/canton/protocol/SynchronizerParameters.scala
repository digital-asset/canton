// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.protocol

import cats.Eq
import cats.instances.option.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError.{InvariantViolation, OtherError}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{v30 as cryptoV30, *}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters.InvalidDynamicSynchronizerParameters
import com.digitalasset.canton.protocol.StaticSynchronizerParameters.InvalidStaticSynchronizerParameters
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.sequencing.TrafficControlParameters
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.{ParsingResult, parseRequired}
import com.digitalasset.canton.time.{NonNegativeFiniteDuration, PositiveSeconds}
import com.digitalasset.canton.topology.transaction.ParticipantSynchronizerLimits
import com.digitalasset.canton.util.EitherUtil.RichEither
import com.digitalasset.canton.util.{EitherUtil, MonadUtil}
import com.digitalasset.canton.validation.{
  ProtoUnvalidatedDuration,
  ProtoUnvalidatedSeq,
  ProtoValidation,
}
import com.digitalasset.canton.version.*
import com.digitalasset.canton.{ProtoDeserializationError, checked}
import com.digitalasset.nonempty.NonEmpty

object SynchronizerParameters {

  /** This class is used to represent synchronizer parameter(s) that can come from static
    * synchronizer parameters or dynamic ones, depending on the protocol version.
    * @param validFrom
    *   If the parameter comes from dynamic parameters, exclusive timestamp coming from the topology
    *   transaction, otherwise, CantonTimestamp.MinValue
    * @param validUntil
    *   If the parameter comes from dynamic parameters, timestamp coming from the topology
    *   transaction, otherwise None
    */
  final case class WithValidity[+P](
      validFrom: CantonTimestamp,
      validUntil: Option[CantonTimestamp],
      parameter: P,
  ) {
    def map[T](f: P => T): WithValidity[T] =
      WithValidity(validFrom, validUntil, f(parameter))
    def isValidAt(ts: CantonTimestamp) = validFrom < ts && validUntil.forall(ts <= _)

    def emptyInterval: Boolean = validUntil.contains(validFrom)
  }

  final case class MaxRequestSize(value: NonNegativeInt) extends AnyVal {
    def unwrap: Int = value.unwrap

    /** Checks that `sizes` sum to at most this size. The error gives the sum, or the operands of
      * the addition that overflows.
      */
    def checkSum(sizes: Iterable[NonNegativeInt]): Either[String, Unit] =
      for {
        sum <- MonadUtil.foldLeftM(0L, sizes.iterator)((sum, size: NonNegativeInt) =>
          Either
            .catchOnly[ArithmeticException](Math.addExact(sum, size.unwrap.toLong))
            .leftMap(_ =>
              s"decompressed sizes that overflow a Long after adding ${size.unwrap} bytes to $sum bytes"
            )
        )
        _ <- Either.cond(
          sum <= unwrap.toLong,
          (),
          s"a decompressed size of $sum bytes, which exceeds the maximum request size of $unwrap bytes",
        )
      } yield ()
  }
}

/** @param requiredSigningSpecs
  *   Required signing algorithms and keys specifications to be supported by all synchronizer
  *   members.
  * @param requiredEncryptionSpecs
  *   Required encryption algorithms and keys specifications for asymmetric/hybrid encryption to be
  *   supported by all synchronizer members.
  * @param requiredSymmetricKeySchemes
  *   Required key schemes for symmetric encryption to be supported by all synchronizer members.
  * @param requiredHashAlgorithms
  *   Required hash algorithms to be supported by all synchronizer members.
  * @param requiredCryptoKeyFormats
  *   Required key formats to be supported by all synchronizer members.
  * @param requiredSignatureFormats
  *   Required signature formats to be supported by all synchronizer members.
  * @param topologyChangeDelay
  *   Delay between the time a topology transaction is sequenced until it becomes effective.
  * @param enableTransparencyChecks
  *   Flag to enable transparency checks.
  * @param protocolVersion
  *   Protocol version of the synchronizer.
  * @param serial
  *   Serial of the synchronizer.
  * @param synchronizerLimits
  *   Size limits on various collections, globally enforced on this synchronizer.
  */
final case class StaticSynchronizerParameters private (
    requiredSigningSpecs: RequiredSigningSpecs,
    requiredEncryptionSpecs: RequiredEncryptionSpecs,
    requiredSymmetricKeySchemes: NonEmpty[Set[SymmetricKeyScheme]],
    requiredHashAlgorithms: NonEmpty[Set[HashAlgorithm]],
    requiredCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]],
    requiredSignatureFormats: NonEmpty[Set[SignatureFormat]],
    topologyChangeDelay: NonNegativeFiniteDuration,
    enableTransparencyChecks: Boolean,
    protocolVersion: ProtocolVersion,
    serial: NonNegativeInt,
    synchronizerLimits: SynchronizerLimits,
) extends HasProtocolVersionedWrapper[StaticSynchronizerParameters]
    with PrettyPrintingFromCompanion {

  override val representativeProtocolVersion: RepresentativeProtocolVersion[
    StaticSynchronizerParameters.type
  ] = StaticSynchronizerParameters.protocolVersionRepresentativeFor(protocolVersion)

  // Ensure the invariant related to default values holds
  validateInstance().valueOr(err =>
    throw new InvalidStaticSynchronizerParameters(
      s"Invalid static synchronizer parameters for protocol version $protocolVersion: $err"
    )
  )

  @transient override protected lazy val companionObj: StaticSynchronizerParameters.type =
    StaticSynchronizerParameters

  def toProtoV30: v30.StaticSynchronizerParameters =
    v30.StaticSynchronizerParameters(
      requiredSigningSpecs = Some(requiredSigningSpecs.toProtoV30),
      requiredEncryptionSpecs = Some(requiredEncryptionSpecs.toProtoV30),
      requiredSymmetricKeySchemes = requiredSymmetricKeySchemes.toSeq.map(_.toProtoEnum),
      requiredHashAlgorithms = requiredHashAlgorithms.toSeq.map(_.toProtoEnum),
      requiredCryptoKeyFormats = requiredCryptoKeyFormats.toSeq.map(_.toProtoEnum),
      requiredSignatureFormats = requiredSignatureFormats.toSeq.map(_.toProtoEnum),
      topologyChangeDelay = Some(topologyChangeDelay.toProtoPrimitive),
      enableTransparencyChecks = enableTransparencyChecks,
      protocolVersion = protocolVersion.toProtoPrimitive,
      serial = serial.value,
    )

  def toProtoV31: v31.StaticSynchronizerParameters =
    v31.StaticSynchronizerParameters(
      requiredSigningSpecs = Some(requiredSigningSpecs.toProtoV30),
      requiredEncryptionSpecs = Some(requiredEncryptionSpecs.toProtoV30),
      requiredSymmetricKeySchemes = requiredSymmetricKeySchemes.toSeq.map(_.toProtoEnum),
      requiredHashAlgorithms = requiredHashAlgorithms.toSeq.map(_.toProtoEnum),
      requiredCryptoKeyFormats = requiredCryptoKeyFormats.toSeq.map(_.toProtoEnum),
      requiredSignatureFormats = requiredSignatureFormats.toSeq.map(_.toProtoEnum),
      topologyChangeDelay = Some(topologyChangeDelay.toProtoPrimitive),
      enableTransparencyChecks = enableTransparencyChecks,
      protocolVersion = protocolVersion.toProtoPrimitive,
      serial = serial.value,
      synchronizerLimits = Some(synchronizerLimits.toProtoV31),
    )

  def toProtoV32: v32.StaticSynchronizerParameters =
    v32.StaticSynchronizerParameters(
      requiredSigningSpecs = Some(requiredSigningSpecs.toProtoV30),
      requiredEncryptionSpecs = Some(requiredEncryptionSpecs.toProtoV30),
      requiredSymmetricKeySchemes = requiredSymmetricKeySchemes.toSeq.map(_.toProtoEnum),
      requiredHashAlgorithms = requiredHashAlgorithms.toSeq.map(_.toProtoEnum),
      requiredCryptoKeyFormats = requiredCryptoKeyFormats.toSeq.map(_.toProtoEnum),
      requiredSignatureFormats = requiredSignatureFormats.toSeq.map(_.toProtoEnum),
      topologyChangeDelay = Some(topologyChangeDelay.toProtoPrimitive),
      enableTransparencyChecks = enableTransparencyChecks,
      protocolVersion = protocolVersion.toProtoPrimitive,
      serial = serial.value,
      synchronizerLimits = Some(synchronizerLimits.toProtoV32),
    )

  def toProtoV33: v33.StaticSynchronizerParameters =
    v33.StaticSynchronizerParameters(
      requiredSigningSpecs = Some(requiredSigningSpecs.toProtoV30),
      requiredEncryptionSpecs = Some(requiredEncryptionSpecs.toProtoV30),
      requiredSymmetricKeySchemes = requiredSymmetricKeySchemes.toSeq.map(_.toProtoEnum),
      requiredHashAlgorithms = requiredHashAlgorithms.toSeq.map(_.toProtoEnum),
      requiredCryptoKeyFormats = requiredCryptoKeyFormats.toSeq.map(_.toProtoEnum),
      requiredSignatureFormats = requiredSignatureFormats.toSeq.map(_.toProtoEnum),
      topologyChangeDelay = Some(topologyChangeDelay.toProtoPrimitive),
      enableTransparencyChecks = enableTransparencyChecks,
      protocolVersion = protocolVersion.toProtoPrimitive,
      serial = serial.value,
      synchronizerLimits = Some(synchronizerLimits.toProtoV33),
    )

  override def prettyCompanion: PrettyPrintingCompanion[StaticSynchronizerParameters] =
    StaticSynchronizerParameters
}

object StaticSynchronizerParameters
    extends VersioningCompanion[StaticSynchronizerParameters]
    with ProtocolVersionedCompanionDbHelpers[StaticSynchronizerParameters]
    with PrettyPrintingCompanion[StaticSynchronizerParameters] {
  implicit val eqStaticSynchronizerParameters: Eq[StaticSynchronizerParameters] =
    Eq.fromUniversalEquals

  override protected val pretty: Pretty[StaticSynchronizerParameters] = prettyOfClass(
    param("required signing specs", _.requiredSigningSpecs),
    param("required encryption specs", _.requiredEncryptionSpecs),
    param("required symmetric key schemes", _.requiredSymmetricKeySchemes),
    param("required hash algorithms", _.requiredHashAlgorithms),
    param("required crypto key formats", _.requiredCryptoKeyFormats),
    param("topology change delay", _.topologyChangeDelay),
    param("enable transparency checks", _.enableTransparencyChecks),
    param("protocol version", _.protocolVersion),
    param("serial", _.serial),
    param("synchronizer limits", _.synchronizerLimits),
  )

  // Note: if you need static synchronizer parameters for testing, look at BaseTest.defaultStaticSynchronizerParametersWith

  val defaultTopologyChangeDelay: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfMillis(250)
  val defaultTopologyChangeDelayNonStandardClock: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.Zero // SimClock, RemoteClock

  // TODO(#36696): Only needed to read the static parameters of pv34 predecessors
  val versioningTable: VersioningTable = VersioningTable.withMinimumPvOverride(
    minimumPvOverride = ProtocolVersion.v34,
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.v34)(
      v30.StaticSynchronizerParameters
    )(
      supportedProtoVersion(_)(fromProtoV30),
      _.toProtoV30,
    ),
    ProtoVersion(31) -> VersionedProtoCodec(ProtocolVersion.v36)(
      v31.StaticSynchronizerParameters
    )(
      supportedProtoVersion(_)(fromProtoV31),
      _.toProtoV31,
    ),
    ProtoVersion(32) -> VersionedProtoCodec(ProtocolVersion.v37)(
      v32.StaticSynchronizerParameters
    )(
      supportedProtoVersion(_)(fromProtoV32),
      _.toProtoV32,
    ),
    ProtoVersion(33) -> VersionedProtoCodec(ProtocolVersion.v38)(
      v33.StaticSynchronizerParameters
    )(
      supportedProtoVersion(_)(fromProtoV33),
      _.toProtoV33,
    ),
  )

  private lazy val rpvForPv36: RepresentativeProtocolVersion[StaticSynchronizerParameters.type] =
    protocolVersionRepresentativeFor(ProtocolVersion.v36)

  // v32 of the proto (used from PV37 onwards, see versioningTable above) introduced
  // topology_limits, acs_commitment_limits, max_signatures_per_envelope and max_quorum_size; v33
  // carries them too, so PV37 is the boundary from which these fields can be configured.
  private lazy val rpvForNewBoundsOnPV37
      : RepresentativeProtocolVersion[StaticSynchronizerParameters.type] =
    protocolVersionRepresentativeFor(ProtocolVersion.v37)

  private lazy val rpvForNextValidationBoundPV
      : RepresentativeProtocolVersion[StaticSynchronizerParameters.type] =
    protocolVersionRepresentativeFor(ProtocolVersion.v38)

  // Proto v30 carries no limits: before PV36 they are the default that fromProtoV30 fills in,
  // so a configured value cannot be silently dropped.
  private[protocol] val defaultSynchronizerLimitsUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    SynchronizerLimits,
  ](_.synchronizerLimits, "synchronizerLimits", rpvForPv36, SynchronizerLimits.default)

  // Only v32 (and later) of the proto carries topology_limits and acs_commitment_limits, so before they cannot be configured. Pinning
  // them to the default keeps a configured value from being silently dropped on the way to the wire.
  private[protocol] val defaultTopologyLimitsUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    TopologyLimits,
  ](
    _.synchronizerLimits.topologyLimits,
    "synchronizerLimits.topologyLimits",
    rpvForNewBoundsOnPV37,
    TopologyLimits.default,
  )

  private[protocol] val defaultAcsCommitmentLimitsUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    AcsCommitmentLimits,
  ](
    _.synchronizerLimits.acsCommitmentLimits,
    "acsCommitmentLimits",
    rpvForNewBoundsOnPV37,
    AcsCommitmentLimits.default,
  )

  // Only v32 (and later) of the proto carries max_signatures_per_envelope
  private[protocol] val defaultMaxSignaturesPerEnvelopeLimitUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.transactionProtocolLimits.maxSignaturesPerEnvelope,
    "synchronizerLimits.transactionProtocolLimits.maxSignaturesPerEnvelope",
    rpvForNewBoundsOnPV37,
    TransactionProtocolLimits.default.maxSignaturesPerEnvelope,
  )

  // Only v32 (and later) of the proto carries max_quorum_size
  private[protocol] val defaultMaxQuorumSizeUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.transactionProtocolLimits.maxQuorumSize,
    "synchronizerLimits.transactionProtocolLimits.maxQuorumSize",
    rpvForNewBoundsOnPV37,
    TransactionProtocolLimits.default.maxQuorumSize,
  )

  // Only v33 (and later) of the proto carries bft_orderer_limits
  private[protocol] val defaultBftOrdererLimitsUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    BftOrdererLimits,
  ](
    _.synchronizerLimits.bftOrdererLimits,
    "synchronizerLimits.bftOrdererLimits",
    rpvForNextValidationBoundPV,
    BftOrdererLimits.default,
  )

  // Only v33 (and later) of the proto carries max_sequencers_per_synchronizer
  private[protocol] val defaultMaxSequencersPerSynchronizerUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.maxSequencersPerSynchronizer,
    "synchronizerLimits.maxSequencersPerSynchronizer",
    rpvForNextValidationBoundPV,
    SynchronizerLimits.DefaultMaxSequencersPerSynchronizer,
  )

  // Only v33 (and later) of the proto carries max_vetted_packages_per_participant
  private[protocol] val defaultMaxVettedPackagesPerParticipantUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.topologyLimits.maxVettedPackagesPerParticipant,
    "synchronizerLimits.topologyLimits.maxVettedPackagesPerParticipant",
    rpvForNextValidationBoundPV,
    TopologyLimits.default.maxVettedPackagesPerParticipant,
  )

  // Only v33 (and later) of the proto carries max_mediators_per_group
  private[protocol] val defaultMaxMediatorsPerGroupUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.topologyLimits.maxMediatorsPerGroup,
    "synchronizerLimits.topologyLimits.maxMediatorsPerGroup",
    rpvForNextValidationBoundPV,
    TopologyLimits.default.maxMediatorsPerGroup,
  )

  // Only v33 (and later) of the proto carries max_signatures_per_transaction
  private[protocol] val defaultMaxSignaturesPerTransactionUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.topologyLimits.maxSignaturesPerTransaction,
    "synchronizerLimits.topologyLimits.maxSignaturesPerTransaction",
    rpvForNextValidationBoundPV,
    TopologyLimits.default.maxSignaturesPerTransaction,
  )

  // Only v33 (and later) of the proto carries max_transaction_hashes_per_multi_signature
  private[protocol] val defaultMaxTransactionHashesPerMultiSignatureUntil =
    DefaultValueUntilExclusive[
      StaticSynchronizerParameters,
      StaticSynchronizerParameters.type,
      PositiveInt,
    ](
      _.synchronizerLimits.topologyLimits.maxTransactionHashesPerMultiSignature,
      "synchronizerLimits.topologyLimits.maxTransactionHashesPerMultiSignature",
      rpvForNextValidationBoundPV,
      TopologyLimits.default.maxTransactionHashesPerMultiSignature,
    )

  // Only v33 (and later) of the proto carries max_transactions_per_broadcast
  private[protocol] val defaultMaxTransactionsPerBroadcastUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.topologyLimits.maxTransactionsPerBroadcast,
    "synchronizerLimits.topologyLimits.maxTransactionsPerBroadcast",
    rpvForNextValidationBoundPV,
    TopologyLimits.default.maxTransactionsPerBroadcast,
  )

  // Only v33 (and later) of the proto carries max_endpoints_per_sequencer_connection
  private[protocol] val defaultMaxEndpointsPerSequencerConnectionUntil =
    DefaultValueUntilExclusive[
      StaticSynchronizerParameters,
      StaticSynchronizerParameters.type,
      PositiveInt,
    ](
      _.synchronizerLimits.topologyLimits.maxEndpointsPerSequencerConnection,
      "synchronizerLimits.topologyLimits.maxEndpointsPerSequencerConnection",
      rpvForNextValidationBoundPV,
      TopologyLimits.default.maxEndpointsPerSequencerConnection,
    )

  // Only v33 (and later) of the proto carries max_views_per_message
  private[protocol] val defaultMaxViewsPerMessageUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.transactionProtocolLimits.maxViewsPerMessage,
    "synchronizerLimits.transactionProtocolLimits.maxViewsPerMessage",
    rpvForNextValidationBoundPV,
    TransactionProtocolLimits.default.maxViewsPerMessage,
  )

  // Only v33 (and later) of the proto carries max_contracts_per_view
  private[protocol] val defaultMaxContractsPerViewUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.transactionProtocolLimits.maxContractsPerView,
    "synchronizerLimits.transactionProtocolLimits.maxContractsPerView",
    rpvForNextValidationBoundPV,
    TransactionProtocolLimits.default.maxContractsPerView,
  )

  // Only v33 (and later) of the proto carries max_external_call_results_per_view
  private[protocol] val defaultMaxExternalCallResultsPerViewUntil = DefaultValueUntilExclusive[
    StaticSynchronizerParameters,
    StaticSynchronizerParameters.type,
    PositiveInt,
  ](
    _.synchronizerLimits.transactionProtocolLimits.maxExternalCallResultsPerView,
    "synchronizerLimits.transactionProtocolLimits.maxExternalCallResultsPerView",
    rpvForNextValidationBoundPV,
    TransactionProtocolLimits.default.maxExternalCallResultsPerView,
  )

  override val invariants = Seq(
    defaultSynchronizerLimitsUntil,
    defaultTopologyLimitsUntil,
    defaultAcsCommitmentLimitsUntil,
    defaultMaxSignaturesPerEnvelopeLimitUntil,
    defaultMaxQuorumSizeUntil,
    defaultBftOrdererLimitsUntil,
    defaultMaxSequencersPerSynchronizerUntil,
    defaultMaxVettedPackagesPerParticipantUntil,
    defaultMaxMediatorsPerGroupUntil,
    defaultMaxSignaturesPerTransactionUntil,
    defaultMaxTransactionHashesPerMultiSignatureUntil,
    defaultMaxTransactionsPerBroadcastUntil,
    defaultMaxEndpointsPerSequencerConnectionUntil,
    defaultMaxViewsPerMessageUntil,
    defaultMaxContractsPerViewUntil,
    defaultMaxExternalCallResultsPerViewUntil,
  )

  override def name: String = "static synchronizer parameters"

  private[canton] def create(
      requiredSigningSpecs: RequiredSigningSpecs,
      requiredEncryptionSpecs: RequiredEncryptionSpecs,
      requiredSymmetricKeySchemes: NonEmpty[Set[SymmetricKeyScheme]],
      requiredHashAlgorithms: NonEmpty[Set[HashAlgorithm]],
      requiredCryptoKeyFormats: NonEmpty[Set[CryptoKeyFormat]],
      requiredSignatureFormats: NonEmpty[Set[SignatureFormat]],
      topologyChangeDelay: NonNegativeFiniteDuration,
      enableTransparencyChecks: Boolean,
      protocolVersion: ProtocolVersion,
      serial: NonNegativeInt,
      synchronizerLimits: SynchronizerLimits,
  ): Either[InvalidStaticSynchronizerParameters, StaticSynchronizerParameters] =
    Either.catchOnly[InvalidStaticSynchronizerParameters](
      StaticSynchronizerParameters(
        requiredSigningSpecs,
        requiredEncryptionSpecs,
        requiredSymmetricKeySchemes,
        requiredHashAlgorithms,
        requiredCryptoKeyFormats,
        requiredSignatureFormats,
        topologyChangeDelay,
        enableTransparencyChecks,
        protocolVersion,
        serial,
        synchronizerLimits,
      )
    )

  private def parseRequiredSet[P, A](
      pvv: ProtocolVersionValidation,
      field: String,
      content: ProtoUnvalidatedSeq[P],
      parse: (P, String) => ParsingResult[A],
  ): ParsingResult[NonEmpty[Set[A]]] =
    ProtoValidation
      .validateLength(content, field, pvv, ProtoValidation.MaxCollectionSize)
      .flatMap(ProtoConverter.parseRequiredNonEmpty(parse(_, field), field, _))
      .map(_.toSet)

  /** Common parsing logic for all proto versions, which only differ in the way the synchronizer
    * limits are obtained.
    */
  private def fromProtoCommon(
      protoVersion: ProtoVersion,
      requiredSigningSpecsOP: Option[cryptoV30.RequiredSigningSpecs],
      requiredEncryptionSpecsOP: Option[cryptoV30.RequiredEncryptionSpecs],
      requiredSymmetricKeySchemesP: ProtoUnvalidatedSeq[cryptoV30.SymmetricKeyScheme],
      requiredHashAlgorithmsP: ProtoUnvalidatedSeq[cryptoV30.HashAlgorithm],
      requiredCryptoKeyFormatsP: ProtoUnvalidatedSeq[cryptoV30.CryptoKeyFormat],
      requiredSignatureFormatsP: ProtoUnvalidatedSeq[cryptoV30.SignatureFormat],
      protocolVersionP: Int,
      serialP: Int,
      enableTransparencyChecks: Boolean,
      topologyChangeDelayP: Option[ProtoUnvalidatedDuration],
      synchronizerLimitsP: => ParsingResult[SynchronizerLimits],
  ): ParsingResult[StaticSynchronizerParameters] = {

    // The declared protocol version is itself untrusted here, so bound unconditionally.
    val pvv = ProtocolVersionValidation.AlwaysValidation

    for {
      protocolVersion <- ProtocolVersion.fromProtoPrimitive(protocolVersionP, allowDeleted = true)
      _ <- checkProtoVersionCompatibility(protocolVersion, protoVersion)

      requiredSigningSpecsP <- requiredSigningSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_signing_specs"
        )
      )
      requiredSigningSpecs <- RequiredSigningSpecs.fromProtoV30(pvv, requiredSigningSpecsP)
      requiredEncryptionSpecsP <- requiredEncryptionSpecsOP.toRight(
        ProtoDeserializationError.FieldNotSet(
          "required_encryption_specs"
        )
      )
      requiredEncryptionSpecs <- RequiredEncryptionSpecs.fromProtoV30(pvv, requiredEncryptionSpecsP)
      requiredSymmetricKeySchemes <- parseRequiredSet(
        pvv,
        "required_symmetric_key_schemes",
        requiredSymmetricKeySchemesP,
        SymmetricKeyScheme.fromProtoEnum,
      )
      requiredHashAlgorithms <- parseRequiredSet(
        pvv,
        "required_hash_algorithms",
        requiredHashAlgorithmsP,
        HashAlgorithm.fromProtoEnum,
      )
      requiredCryptoKeyFormats <- parseRequiredSet(
        pvv,
        "required_crypto_key_formats",
        requiredCryptoKeyFormatsP,
        CryptoKeyFormat.fromProtoEnum,
      )
      requiredSignatureFormats <- parseRequiredSet(
        pvv,
        "required_signature_formats",
        requiredSignatureFormatsP,
        SignatureFormat.fromProtoEnum,
      )
      topologyChangeDelay <- ProtoConverter
        .required("topology_change_delay", topologyChangeDelayP)
        .flatMap(NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "topology_change_delay", _))
      serial <- ProtoConverter.parseNonNegativeInt("serial", serialP)
      synchronizerLimits <- synchronizerLimitsP

      staticSynchronizerParameters <- create(
        requiredSigningSpecs,
        requiredEncryptionSpecs,
        requiredSymmetricKeySchemes,
        requiredHashAlgorithms,
        requiredCryptoKeyFormats,
        requiredSignatureFormats,
        topologyChangeDelay,
        enableTransparencyChecks,
        protocolVersion,
        serial,
        synchronizerLimits,
      ).leftMap(_.toProtoDeserializationError)
    } yield staticSynchronizerParameters
  }

  def fromProtoV30(
      synchronizerParametersP: v30.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] =
    fromProtoCommon(
      ProtoVersion(30),
      synchronizerParametersP.requiredSigningSpecs,
      synchronizerParametersP.requiredEncryptionSpecs,
      synchronizerParametersP.requiredSymmetricKeySchemes,
      synchronizerParametersP.requiredHashAlgorithms,
      synchronizerParametersP.requiredCryptoKeyFormats,
      synchronizerParametersP.requiredSignatureFormats,
      synchronizerParametersP.protocolVersion,
      synchronizerParametersP.serial,
      synchronizerParametersP.enableTransparencyChecks,
      synchronizerParametersP.topologyChangeDelay,
      Right(SynchronizerLimits.default),
    )

  def fromProtoV31(
      synchronizerParametersP: v31.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] =
    fromProtoCommon(
      ProtoVersion(31),
      synchronizerParametersP.requiredSigningSpecs,
      synchronizerParametersP.requiredEncryptionSpecs,
      synchronizerParametersP.requiredSymmetricKeySchemes,
      synchronizerParametersP.requiredHashAlgorithms,
      synchronizerParametersP.requiredCryptoKeyFormats,
      synchronizerParametersP.requiredSignatureFormats,
      synchronizerParametersP.protocolVersion,
      synchronizerParametersP.serial,
      synchronizerParametersP.enableTransparencyChecks,
      synchronizerParametersP.topologyChangeDelay,
      parseRequired(
        SynchronizerLimits.fromProtoV31,
        "synchronizer_limits",
        synchronizerParametersP.synchronizerLimits,
      ),
    )

  def fromProtoV32(
      synchronizerParametersP: v32.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] =
    fromProtoCommon(
      ProtoVersion(32),
      synchronizerParametersP.requiredSigningSpecs,
      synchronizerParametersP.requiredEncryptionSpecs,
      synchronizerParametersP.requiredSymmetricKeySchemes,
      synchronizerParametersP.requiredHashAlgorithms,
      synchronizerParametersP.requiredCryptoKeyFormats,
      synchronizerParametersP.requiredSignatureFormats,
      synchronizerParametersP.protocolVersion,
      synchronizerParametersP.serial,
      synchronizerParametersP.enableTransparencyChecks,
      synchronizerParametersP.topologyChangeDelay,
      parseRequired(
        SynchronizerLimits.fromProtoV32,
        "synchronizer_limits",
        synchronizerParametersP.synchronizerLimits,
      ),
    )

  def fromProtoV33(
      synchronizerParametersP: v33.StaticSynchronizerParameters
  ): ParsingResult[StaticSynchronizerParameters] =
    fromProtoCommon(
      ProtoVersion(33),
      synchronizerParametersP.requiredSigningSpecs,
      synchronizerParametersP.requiredEncryptionSpecs,
      synchronizerParametersP.requiredSymmetricKeySchemes,
      synchronizerParametersP.requiredHashAlgorithms,
      synchronizerParametersP.requiredCryptoKeyFormats,
      synchronizerParametersP.requiredSignatureFormats,
      synchronizerParametersP.protocolVersion,
      synchronizerParametersP.serial,
      synchronizerParametersP.enableTransparencyChecks,
      synchronizerParametersP.topologyChangeDelay,
      parseRequired(
        SynchronizerLimits.fromProtoV33,
        "synchronizer_limits",
        synchronizerParametersP.synchronizerLimits,
      ),
    )

  private def checkProtoVersionCompatibility(
      protocolVersion: ProtocolVersion,
      protoVersion: ProtoVersion,
  ): ParsingResult[Unit] =
    for {
      expectedProtoVersion <- protoVersionFor(protocolVersion).leftMap(OtherError(_))

      _ <- EitherUtil.condUnit(
        expectedProtoVersion === protoVersion,
        InvariantViolation(
          "protocol_version",
          s"Synchronizer parameters with PV $protocolVersion cannot be deserialized from $protoVersion",
        ),
      )
    } yield ()

  class InvalidStaticSynchronizerParameters(message: String) extends RuntimeException(message) {
    lazy val toProtoDeserializationError: ProtoDeserializationError.InvariantViolation =
      ProtoDeserializationError.InvariantViolation(field = None, error = message)
  }
}

/** Onboarding restrictions for new participants joining a synchronizer
  *
  * The synchronizer administrators can set onboarding restrictions to control which participant can
  * join the synchronizer.
  */
sealed trait OnboardingRestriction
    extends Product
    with Serializable
    with PrettyPrintingFromCompanion {
  def toProtoV30: v30.OnboardingRestriction
  def isLocked: Boolean
  def isRestricted: Boolean
  final def isOpen: Boolean = !isLocked
  final def isUnrestricted: Boolean = !isRestricted

  def name: String

  override def prettyCompanion: PrettyPrintingCompanion[OnboardingRestriction] =
    OnboardingRestriction
}
object OnboardingRestriction extends PrettyPrintingCompanion[OnboardingRestriction] {

  override protected val pretty: Pretty[OnboardingRestriction] = prettyOfString(_.name)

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

    override def name: String = "UnrestrictedOpen"
  }

  /** In theory, anyone can join, except now, the registration procedure is closed */
  final case object UnrestrictedLocked extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_UNRESTRICTED_LOCKED

    override def isLocked: Boolean = true
    override def isRestricted: Boolean = false

    override def name: String = "UnrestrictedLocked"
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

    override def name: String = "RestrictedOpen"
  }

  /** Only participants on the allowlist can join in theory, except now, the registration procedure
    * is closed
    */
  final case object RestrictedLocked extends OnboardingRestriction {
    override def toProtoV30: v30.OnboardingRestriction =
      v30.OnboardingRestriction.ONBOARDING_RESTRICTION_RESTRICTED_LOCKED

    override def isLocked: Boolean = true
    override def isRestricted: Boolean = true

    override def name: String = "RestrictedLocked"
  }

}

/** @param confirmationResponseTimeout
  *   the amount of time (w.r.t. the sequencer clock) that a participant may take to validate a
  *   command and send a response. Once the timeout has elapsed for a request, the mediator will
  *   discard all responses for that request. Choose a lower value to reduce the time to reject a
  *   command in case one of the involved participants has high load / operational problems. Choose
  *   a higher value to reduce the likelihood of commands being rejected due to timeouts.
  * @param mediatorReactionTimeout
  *   the maximum amount of time (w.r.t. the sequencer clock) that the mediator may take to validate
  *   the responses for a request and broadcast the result message. The mediator reaction timeout
  *   starts when the confirmation response timeout has elapsed. If the mediator does not send a
  *   result message within that timeout, participants must rollback the transaction underlying the
  *   request. Also applies to determine the max-sequencing-time of daml 3.x topology transactions
  *   governed by mediator group. Choose a lower value to reduce the time to learn whether a command
  *   has been accepted. Choose a higher value to reduce the likelihood of commands being rejected
  *   due to timeouts.
  * @param assignmentExclusivityTimeout
  *   this timeout affects who can initiate the assignment. Before the timeout, only the submitter
  *   of the unassignment can initiate the corresponding assignment. From the timeout onwards, every
  *   stakeholder of the contract can initiate the assignment, if it has not yet happened. Moreover,
  *   if this timeout is zero, no automatic assignments will occur. Choose a low value, if you want
  *   to lower the time that contracts can be inactive due to ongoing reassignments. Choosing a high
  *   value currently has no practical benefit. This timeout only applies up to protocol version 36:
  *   from protocol version 37, every stakeholder can initiate the assignment as soon as the
  *   unassignment is completed, and automatic assignments are configured on the participant.
  * @param topologyChangeDelay
  *   determines the offset applied to the topology transactions before they become active, in order
  *   to support parallel transaction processing
  * @param ledgerTimeRecordTimeTolerance
  *   the maximum absolute difference between the ledger time and the record time of a command. If
  *   the absolute difference would be larger for a command, then the command must be rejected.
  * @param mediatorDeduplicationTimeout
  *   the time for how long a request will be stored at the mediator for deduplication purposes.
  *   This must be at least twice the `preparationTimeRecordTimeTolerance`. It is fine to choose the
  *   minimal value, unless you plan to subsequently increase `preparationTimeRecordTimeTolerance.`
  * @param reconciliationInterval
  *   The size of the reconciliation interval (minimum duration between two ACS commitments). Note:
  *   default to [[DynamicSynchronizerParameters.defaultReconciliationInterval]] for backward
  *   compatibility. Should be significantly longer than the period of time it takes to compute the
  *   commitment and have it sequenced of the synchronizer. Otherwise, ACS commitments will keep
  *   being exchanged continuously on an idle synchronizer.
  * @param maxRequestSize
  *   maximum size of messages (in bytes) that the synchronizer can receive through the public API
  * @param sequencerAggregateSubmissionTimeout
  *   the maximum time for how long an incomplete aggregate submission request is allowed to stay
  *   pending in the sequencer's state before it's removed. Must be at least
  *   `confirmationResponseTimeout` + `mediatorReactionTimeout` in a practical system. Must be
  *   greater than `maxSequencingTime` specified by a participant, practically also requires extra
  *   slack to allow clock skew between participant and sequencer.
  * @param onboardingRestriction
  *   current onboarding restrictions for participants
  * @param acsCommitmentsCatchUp
  *   Optional parameters of type
  *   [[com.digitalasset.canton.protocol.AcsCommitmentsCatchUpParameters]]. Defined starting with
  *   protobuf version v2 and protocol version v30. If None, the catch-up mode is disabled: the
  *   participant does not trigger the catch-up mode when lagging behind. If not None, it specifies
  *   the number of reconciliation intervals that the participant skips in catch-up mode, and the
  *   number of catch-up intervals a participant should lag behind in order to enter catch-up mode.
  * @param preparationTimeRecordTimeTolerance
  *   the maximum absolute difference between the preparation time and the record time of a command.
  *   If the absolute difference would be larger for a command, then the command must be rejected.
  *   Defaults to [[ledgerTimeRecordTimeTolerance]] if not set when deserializing from proto.
  * @throws DynamicSynchronizerParameters$.InvalidDynamicSynchronizerParameters
  *   if `mediatorDeduplicationTimeout` is less than twice of `preparationTimeRecordTimeTolerance`.
  */
final case class DynamicSynchronizerParameters private (
    confirmationResponseTimeout: NonNegativeFiniteDuration,
    mediatorReactionTimeout: NonNegativeFiniteDuration,
    assignmentExclusivityTimeout: NonNegativeFiniteDuration,
    ledgerTimeRecordTimeTolerance: NonNegativeFiniteDuration,
    mediatorDeduplicationTimeout: NonNegativeFiniteDuration,
    reconciliationInterval: PositiveSeconds,
    maxRequestSize: MaxRequestSize,
    sequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration,
    trafficControl: Option[TrafficControlParameters],
    onboardingRestriction: OnboardingRestriction,
    acsCommitmentsCatchUp: Option[AcsCommitmentsCatchUpParameters],
    participantSynchronizerLimits: ParticipantSynchronizerLimits,
    preparationTimeRecordTimeTolerance: NonNegativeFiniteDuration,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      DynamicSynchronizerParameters.type
    ]
) extends HasProtocolVersionedWrapper[DynamicSynchronizerParameters]
    with PrettyPrintingFromCompanion {

  @transient override protected lazy val companionObj: DynamicSynchronizerParameters.type =
    DynamicSynchronizerParameters

  @inline def confirmationRequestsMaxRate: NonNegativeInt =
    participantSynchronizerLimits.confirmationRequestsMaxRate

  validateInstance().valueOr(err => throw new InvalidDynamicSynchronizerParameters(err))

  /** In some situations, the sequencer processes submission requests with a slightly outdated
    * topology snapshot. This is to allow recipients to verify sequencer signatures when the
    * sequencer keys have been rolled over and they have not yet received the new keys, and to
    * resolve group addresses using a sender-specified snapshot. This parameter determines how much
    * outdated the signing key or the group address resolution can be. Choose a higher value to
    * avoid that the sequencer refuses to sign and send messages. Choose a lower value to reduce the
    * latency of sequencer key rollovers and updates of group addresses. The sequencer topology
    * tolerance must be at least `confirmationResponseTimeout + mediatorReactionTimeout`.
    */
  def sequencerTopologyTimestampTolerance: NonNegativeFiniteDuration =
    (confirmationResponseTimeout + mediatorReactionTimeout) * NonNegativeInt.tryCreate(2)

  /** Submitters compute the submission cost of their request before sending it, using the same
    * topology used to sign the SubmissionRequest. This is to provide an upper bound to the
    * synchronizer on how much they commit to spend for the sequencing and delivery of the
    * submission. Concurrent topology changes to the submission can result in the cost computed by
    * the submitter being wrong at sequencing time. This parameter determines how outdated the
    * topology used to compute the cost can be. If within the tolerance window, the submitted cost
    * will be deducted (pending enough traffic is available) and the event will be delivered. If
    * outside the tolerance window, no cost will be deducted but the event will not be delivered. It
    * is the responsibility of the sequencer that received the request to do this check ahead of
    * time and not let outdated requests be sequenced. After sequencing, such events will be
    * reported via metrics as "wasted" traffic and tied to the sequencer who processed the request
    * for tracing and accountability. The timestamp checked against this parameter will be the one
    * used to sign the submission request, not the one in the submission request itself.
    *
    * Note: Current value is equal to [[sequencerTopologyTimestampTolerance]] to get the same
    * behavior in terms of tolerance as senders get for the topology timestamp specified in the
    * SubmissionRequest.
    */
  def submissionCostTimestampTopologyTolerance: NonNegativeFiniteDuration =
    sequencerTopologyTimestampTolerance

  /** Participants will time out confirmation requests after this period has elapsed past the
    * observed sequencing time of the confirmation request.
    */
  def decisionTimeout: NonNegativeFiniteDuration =
    confirmationResponseTimeout + mediatorReactionTimeout

  def automaticAssignmentEnabled: Boolean =
    assignmentExclusivityTimeout > NonNegativeFiniteDuration.Zero

  def update(
      assignmentExclusivityTimeout: NonNegativeFiniteDuration = assignmentExclusivityTimeout,
      reconciliationInterval: PositiveSeconds = reconciliationInterval,
      confirmationRequestsMaxRate: NonNegativeInt = confirmationRequestsMaxRate,
      maxRequestSize: MaxRequestSize = maxRequestSize,
  ): DynamicSynchronizerParameters =
    this.copy(
      assignmentExclusivityTimeout = assignmentExclusivityTimeout,
      reconciliationInterval = reconciliationInterval,
      maxRequestSize = maxRequestSize,
      participantSynchronizerLimits =
        ParticipantSynchronizerLimits(confirmationRequestsMaxRate = confirmationRequestsMaxRate),
    )(representativeProtocolVersion)

  def tryUpdate(
      confirmationResponseTimeout: NonNegativeFiniteDuration = confirmationResponseTimeout,
      mediatorReactionTimeout: NonNegativeFiniteDuration = mediatorReactionTimeout,
      assignmentExclusivityTimeout: NonNegativeFiniteDuration = assignmentExclusivityTimeout,
      ledgerTimeRecordTimeTolerance: NonNegativeFiniteDuration = ledgerTimeRecordTimeTolerance,
      mediatorDeduplicationTimeout: NonNegativeFiniteDuration = mediatorDeduplicationTimeout,
      reconciliationInterval: PositiveSeconds = reconciliationInterval,
      confirmationRequestsMaxRate: NonNegativeInt = confirmationRequestsMaxRate,
      maxRequestSize: MaxRequestSize = maxRequestSize,
      sequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration =
        sequencerAggregateSubmissionTimeout,
      trafficControlParameters: Option[TrafficControlParameters] = trafficControl,
      onboardingRestriction: OnboardingRestriction = onboardingRestriction,
      acsCommitmentsCatchUp: Option[AcsCommitmentsCatchUpParameters] = acsCommitmentsCatchUp,
      preparationTimeRecordTimeTolerance: NonNegativeFiniteDuration =
        preparationTimeRecordTimeTolerance,
  ): DynamicSynchronizerParameters = DynamicSynchronizerParameters.tryCreate(
    confirmationResponseTimeout = confirmationResponseTimeout,
    mediatorReactionTimeout = mediatorReactionTimeout,
    assignmentExclusivityTimeout = assignmentExclusivityTimeout,
    ledgerTimeRecordTimeTolerance = ledgerTimeRecordTimeTolerance,
    mediatorDeduplicationTimeout = mediatorDeduplicationTimeout,
    reconciliationInterval = reconciliationInterval,
    maxRequestSize = maxRequestSize,
    sequencerAggregateSubmissionTimeout = sequencerAggregateSubmissionTimeout,
    trafficControl = trafficControlParameters,
    onboardingRestriction = onboardingRestriction,
    acsCommitmentsCatchUpParameters = acsCommitmentsCatchUp,
    participantSynchronizerLimits = ParticipantSynchronizerLimits(confirmationRequestsMaxRate),
    preparationTimeRecordTimeTolerance = preparationTimeRecordTimeTolerance,
  )(representativeProtocolVersion)

  def toProtoV30: v30.DynamicSynchronizerParameters = v30.DynamicSynchronizerParameters(
    confirmationResponseTimeout = Some(confirmationResponseTimeout.toProtoPrimitive),
    mediatorReactionTimeout = Some(mediatorReactionTimeout.toProtoPrimitive),
    assignmentExclusivityTimeout = Some(assignmentExclusivityTimeout.toProtoPrimitive),
    ledgerTimeRecordTimeTolerance = Some(ledgerTimeRecordTimeTolerance.toProtoPrimitive),
    mediatorDeduplicationTimeout = Some(mediatorDeduplicationTimeout.toProtoPrimitive),
    reconciliationInterval = Some(reconciliationInterval.toProtoPrimitive),
    maxRequestSize = maxRequestSize.unwrap,
    onboardingRestriction = onboardingRestriction.toProtoV30,
    participantSynchronizerLimits = Some(participantSynchronizerLimits.toProto),
    sequencerAggregateSubmissionTimeout =
      Some(sequencerAggregateSubmissionTimeout.toProtoPrimitive),
    trafficControl = trafficControl.map(_.toProtoV30),
    acsCommitmentsCatchup = acsCommitmentsCatchUp.map(_.toProtoV30),
    preparationTimeRecordTimeTolerance = Some(preparationTimeRecordTimeTolerance.toProtoPrimitive),
  )

  override def prettyCompanion: PrettyPrintingCompanion[DynamicSynchronizerParameters] =
    DynamicSynchronizerParameters
}

object DynamicSynchronizerParameters
    extends VersioningCompanion[DynamicSynchronizerParameters]
    with PrettyPrintingCompanion[DynamicSynchronizerParameters] {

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

  val versioningTable: VersioningTable = VersioningTable(
    ProtoVersion(30) -> VersionedProtoCodec(ProtocolVersion.minimum)(
      v30.DynamicSynchronizerParameters
    )(
      supportedProtoVersionPVV(_)(fromProtoV30),
      _.toProtoV30,
    )
  )

  // https://docs.google.com/document/d/1tpPbzv2s6bjbekVGBn6X5VZuw0oOTHek5c30CBo4UkI/edit#bookmark=id.jtqcu52qpf82
  private val preparationTimeRecordTimeToleranceAtMostHalfMediatorDeduplicationTimeout
      : Invariant[DynamicSynchronizerParameters, DynamicSynchronizerParameters.type] =
    (
        v: DynamicSynchronizerParameters,
        _: RepresentativeProtocolVersion[DynamicSynchronizerParameters.type],
    ) =>
      Either.cond(
        try {
          v.preparationTimeRecordTimeTolerance * NonNegativeInt.tryCreate(
            2
          ) <= v.mediatorDeduplicationTimeout
        } catch {
          case _: ArithmeticException => false
        },
        (),
        s"The preparationTimeRecordTimeTolerance (${v.preparationTimeRecordTimeTolerance}) must be at most half of the " +
          s"mediatorDeduplicationTimeout (${v.mediatorDeduplicationTimeout}).",
      )

  override val invariants
      : Seq[Invariant[DynamicSynchronizerParameters, DynamicSynchronizerParameters.this.type]] =
    Seq(
      preparationTimeRecordTimeToleranceAtMostHalfMediatorDeduplicationTimeout
    )

  override def name: String = "dynamic synchronizer parameters"

  lazy val defaultReconciliationInterval: PositiveSeconds = PositiveSeconds.tryOfSeconds(60)
  lazy val defaultConfirmationRequestsMaxRate: NonNegativeInt = NonNegativeInt.tryCreate(1000000)
  lazy val defaultParticipantSynchronizerLimits: ParticipantSynchronizerLimits =
    ParticipantSynchronizerLimits(
      defaultConfirmationRequestsMaxRate
    )
  lazy val defaultMaxRequestSize: MaxRequestSize = MaxRequestSize(
    NonNegativeInt.tryCreate(10 * 1024 * 1024)
  )
  private val defaultConfirmationResponseTimeout: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfSeconds(30)
  private val defaultMediatorReactionTimeout: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfSeconds(30)

  private val defaultAssignmentExclusivityTimeout: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfSeconds(60)

  private val defaultTrafficControlParameters: Option[TrafficControlParameters] =
    Option.empty[TrafficControlParameters]

  private val defaultLedgerTimeRecordTimeTolerance: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfSeconds(60)

  private val defaultPreparationTimeRecordTimeTolerance: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfHours(24)

  private val defaultMediatorDeduplicationTimeout: NonNegativeFiniteDuration =
    defaultPreparationTimeRecordTimeTolerance * NonNegativeInt.tryCreate(2)

  // Based on SequencerClientConfig.defaultMaxSequencingTimeOffset + 1 minute of slack for the clock drift
  private val defaultSequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryOfMinutes(6)

  private val defaultOnboardingRestriction: OnboardingRestriction =
    OnboardingRestriction.UnrestrictedOpen

  private val defaultAcsCommitmentsCatchUp: Option[AcsCommitmentsCatchUpParameters] = Some(
    AcsCommitmentsCatchUpParameters
      .create(PositiveInt.tryCreate(5), PositiveInt.tryCreate(2))
      .valueOr(err => throw new IllegalArgumentException(s"requirement failed: $err"))
  )

  val confirmationResponseTimeoutBounds =
    (NonNegativeFiniteDuration.tryOfSeconds(1), NonNegativeFiniteDuration.tryOfMinutes(5))

  val mediatorReactionTimeoutBounds =
    (NonNegativeFiniteDuration.tryOfSeconds(1), NonNegativeFiniteDuration.tryOfMinutes(5))

  /** Safely creates DynamicSynchronizerParameters.
    *
    * @return
    *   `Left(...)` if `mediatorDeduplicationTimeout` is less than twice of
    *   `preparationTimeRecordTimeTolerance`.
    */
  private[canton] def create(
      confirmationResponseTimeout: NonNegativeFiniteDuration,
      mediatorReactionTimeout: NonNegativeFiniteDuration,
      assignmentExclusivityTimeout: NonNegativeFiniteDuration,
      ledgerTimeRecordTimeTolerance: NonNegativeFiniteDuration,
      mediatorDeduplicationTimeout: NonNegativeFiniteDuration,
      reconciliationInterval: PositiveSeconds,
      maxRequestSize: MaxRequestSize,
      sequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration,
      trafficControl: Option[TrafficControlParameters],
      onboardingRestriction: OnboardingRestriction,
      acsCommitmentsCatchUpParameters: Option[AcsCommitmentsCatchUpParameters],
      participantSynchronizerLimits: ParticipantSynchronizerLimits,
      preparationTimeRecordTimeTolerance: NonNegativeFiniteDuration,
  )(
      representativeProtocolVersion: RepresentativeProtocolVersion[
        DynamicSynchronizerParameters.type
      ]
  ): Either[InvalidDynamicSynchronizerParameters, DynamicSynchronizerParameters] =
    Either.catchOnly[InvalidDynamicSynchronizerParameters](
      tryCreate(
        confirmationResponseTimeout,
        mediatorReactionTimeout,
        assignmentExclusivityTimeout,
        ledgerTimeRecordTimeTolerance,
        mediatorDeduplicationTimeout,
        reconciliationInterval,
        maxRequestSize,
        sequencerAggregateSubmissionTimeout,
        trafficControl,
        onboardingRestriction,
        acsCommitmentsCatchUpParameters,
        participantSynchronizerLimits,
        preparationTimeRecordTimeTolerance,
      )(representativeProtocolVersion)
    )

  /** Creates DynamicSynchronizerParameters
    *
    * @throws InvalidDynamicSynchronizerParameters
    *   if `mediatorDeduplicationTimeout` is less than twice of `submissionTimeRecordTimeTolerance`.
    */
  def tryCreate(
      confirmationResponseTimeout: NonNegativeFiniteDuration,
      mediatorReactionTimeout: NonNegativeFiniteDuration,
      assignmentExclusivityTimeout: NonNegativeFiniteDuration,
      ledgerTimeRecordTimeTolerance: NonNegativeFiniteDuration,
      mediatorDeduplicationTimeout: NonNegativeFiniteDuration,
      reconciliationInterval: PositiveSeconds,
      maxRequestSize: MaxRequestSize,
      sequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration,
      trafficControl: Option[TrafficControlParameters],
      onboardingRestriction: OnboardingRestriction,
      acsCommitmentsCatchUpParameters: Option[AcsCommitmentsCatchUpParameters],
      participantSynchronizerLimits: ParticipantSynchronizerLimits,
      preparationTimeRecordTimeTolerance: NonNegativeFiniteDuration,
  )(
      representativeProtocolVersion: RepresentativeProtocolVersion[
        DynamicSynchronizerParameters.type
      ]
  ): DynamicSynchronizerParameters =
    DynamicSynchronizerParameters(
      confirmationResponseTimeout,
      mediatorReactionTimeout,
      assignmentExclusivityTimeout,
      ledgerTimeRecordTimeTolerance,
      mediatorDeduplicationTimeout,
      reconciliationInterval,
      maxRequestSize,
      sequencerAggregateSubmissionTimeout,
      trafficControl,
      onboardingRestriction,
      acsCommitmentsCatchUpParameters,
      participantSynchronizerLimits,
      preparationTimeRecordTimeTolerance,
    )(representativeProtocolVersion)

  /** Default dynamic synchronizer parameters for non-static clocks */
  def defaultValues(protocolVersion: ProtocolVersion): DynamicSynchronizerParameters =
    initialValues(protocolVersion)

  def initialValues(
      protocolVersion: ProtocolVersion,
      mediatorReactionTimeout: NonNegativeFiniteDuration = defaultMediatorReactionTimeout,
  ): DynamicSynchronizerParameters = checked( // safe because default values are safe
    DynamicSynchronizerParameters.tryCreate(
      confirmationResponseTimeout = defaultConfirmationResponseTimeout,
      mediatorReactionTimeout = mediatorReactionTimeout,
      assignmentExclusivityTimeout = defaultAssignmentExclusivityTimeout,
      ledgerTimeRecordTimeTolerance = defaultLedgerTimeRecordTimeTolerance,
      mediatorDeduplicationTimeout = defaultMediatorDeduplicationTimeout,
      reconciliationInterval = DynamicSynchronizerParameters.defaultReconciliationInterval,
      maxRequestSize = DynamicSynchronizerParameters.defaultMaxRequestSize,
      sequencerAggregateSubmissionTimeout = defaultSequencerAggregateSubmissionTimeout,
      trafficControl = defaultTrafficControlParameters,
      onboardingRestriction = defaultOnboardingRestriction,
      acsCommitmentsCatchUpParameters = defaultAcsCommitmentsCatchUp,
      participantSynchronizerLimits =
        DynamicSynchronizerParameters.defaultParticipantSynchronizerLimits,
      preparationTimeRecordTimeTolerance = defaultPreparationTimeRecordTimeTolerance,
    )(
      protocolVersionRepresentativeFor(protocolVersion)
    )
  )

  def tryInitialValues(
      protocolVersion: ProtocolVersion,
      confirmationRequestsMaxRate: NonNegativeInt =
        DynamicSynchronizerParameters.defaultConfirmationRequestsMaxRate,
      maxRequestSize: MaxRequestSize = DynamicSynchronizerParameters.defaultMaxRequestSize,
      mediatorReactionTimeout: NonNegativeFiniteDuration = defaultMediatorReactionTimeout,
      reconciliationInterval: PositiveSeconds =
        DynamicSynchronizerParameters.defaultReconciliationInterval,
      sequencerAggregateSubmissionTimeout: NonNegativeFiniteDuration =
        defaultSequencerAggregateSubmissionTimeout,
      preparationTimeRecordTimeTolerance: NonNegativeFiniteDuration =
        defaultPreparationTimeRecordTimeTolerance,
      confirmationResponseTimeout: NonNegativeFiniteDuration = defaultConfirmationResponseTimeout,
  ): DynamicSynchronizerParameters =
    DynamicSynchronizerParameters.tryCreate(
      confirmationResponseTimeout = confirmationResponseTimeout,
      mediatorReactionTimeout = mediatorReactionTimeout,
      assignmentExclusivityTimeout = defaultAssignmentExclusivityTimeout,
      ledgerTimeRecordTimeTolerance = defaultLedgerTimeRecordTimeTolerance,
      mediatorDeduplicationTimeout = defaultMediatorDeduplicationTimeout,
      reconciliationInterval = reconciliationInterval,
      maxRequestSize = maxRequestSize,
      sequencerAggregateSubmissionTimeout = sequencerAggregateSubmissionTimeout,
      trafficControl = defaultTrafficControlParameters,
      onboardingRestriction = defaultOnboardingRestriction,
      acsCommitmentsCatchUpParameters = defaultAcsCommitmentsCatchUp,
      participantSynchronizerLimits = ParticipantSynchronizerLimits(confirmationRequestsMaxRate),
      preparationTimeRecordTimeTolerance = preparationTimeRecordTimeTolerance,
    )(
      protocolVersionRepresentativeFor(protocolVersion)
    )

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      synchronizerParametersP: v30.DynamicSynchronizerParameters,
  ): ParsingResult[DynamicSynchronizerParameters] = {
    val v30.DynamicSynchronizerParameters(
      confirmationResponseTimeoutP,
      mediatorReactionTimeoutP,
      assignmentExclusivityTimeoutP,
      ledgerTimeRecordTimeToleranceP,
      reconciliationIntervalP,
      mediatorDeduplicationTimeoutP,
      maxRequestSizeP,
      onboardingRestrictionP,
      defaultLimitsP,
      sequencerAggregateSubmissionTimeoutP,
      trafficControlConfigP,
      acsCommitmentCatchupConfigP,
      preparationTimeRecordTimeToleranceP,
    ) = synchronizerParametersP

    for {
      confirmationResponseTimeout <- ProtoConverter
        .required("confirmationResponseTimeout", confirmationResponseTimeoutP)
        .flatMap(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "confirmationResponseTimeout", _)
        )
      mediatorReactionTimeout <- ProtoConverter
        .required("mediatorReactionTimeout", mediatorReactionTimeoutP)
        .flatMap(NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "mediatorReactionTimeout", _))
      assignmentExclusivityTimeout <- ProtoConverter
        .required("assignmentExclusivityTimeout", assignmentExclusivityTimeoutP)
        .flatMap(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "assignmentExclusivityTimeout", _)
        )
      ledgerTimeRecordTimeTolerance <- ProtoConverter
        .required("ledgerTimeRecordTimeTolerance", ledgerTimeRecordTimeToleranceP)
        .flatMap(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "ledgerTimeRecordTimeTolerance", _)
        )

      reconciliationInterval <- ProtoConverter
        .required("reconciliationInterval", reconciliationIntervalP)
        .flatMap(PositiveSeconds.fromProtoPrimitive(pvv, "reconciliationInterval", _))
      mediatorDeduplicationTimeout <- ProtoConverter
        .required("mediatorDeduplicationTimeout", mediatorDeduplicationTimeoutP)
        .flatMap(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "mediatorDeduplicationTimeout", _)
        )

      maxRequestSize <- NonNegativeInt
        .create(maxRequestSizeP)
        .map(MaxRequestSize.apply)
        .leftMap(InvariantViolation.toProtoDeserializationError("max_request_size", _))

      sequencerAggregateSubmissionTimeout <- ProtoConverter
        .required("sequencerAggregateSubmissionTimeout", sequencerAggregateSubmissionTimeoutP)
        .flatMap(
          NonNegativeFiniteDuration
            .fromProtoPrimitive(pvv, "sequencerAggregateSubmissionTimeout", _)
        )

      trafficControlConfig <- trafficControlConfigP.traverse(
        TrafficControlParameters.fromProtoV30(pvv, _)
      )

      onboardingRestriction <- OnboardingRestriction.fromProtoV30(onboardingRestrictionP)
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(30))

      acsCommitmentCatchupConfig <- acsCommitmentCatchupConfigP.traverse(
        AcsCommitmentsCatchUpParameters.fromProtoV30
      )

      participantSynchronizerLimits <- ProtoConverter
        .required("participant_synchronizer_limits", defaultLimitsP)
        .flatMap(ParticipantSynchronizerLimits.fromProtoV30)

      preparationTimeRecordTimeTolerance <- preparationTimeRecordTimeToleranceP
        .traverse(
          NonNegativeFiniteDuration.fromProtoPrimitive(
            pvv,
            "preparationTimeRecordTimeTolerance",
            _,
          )
        )
        .map(_.getOrElse(ledgerTimeRecordTimeTolerance))

      synchronizerParameters <-
        create(
          confirmationResponseTimeout = confirmationResponseTimeout,
          mediatorReactionTimeout = mediatorReactionTimeout,
          assignmentExclusivityTimeout = assignmentExclusivityTimeout,
          ledgerTimeRecordTimeTolerance = ledgerTimeRecordTimeTolerance,
          mediatorDeduplicationTimeout = mediatorDeduplicationTimeout,
          reconciliationInterval = reconciliationInterval,
          maxRequestSize = maxRequestSize,
          sequencerAggregateSubmissionTimeout = sequencerAggregateSubmissionTimeout,
          trafficControl = trafficControlConfig,
          onboardingRestriction = onboardingRestriction,
          acsCommitmentsCatchUpParameters = acsCommitmentCatchupConfig,
          participantSynchronizerLimits = participantSynchronizerLimits,
          preparationTimeRecordTimeTolerance = preparationTimeRecordTimeTolerance,
        )(rpv).leftMap(_.toProtoDeserializationError)
    } yield synchronizerParameters
  }

  class InvalidDynamicSynchronizerParameters(message: String) extends RuntimeException(message) {
    lazy val toProtoDeserializationError: ProtoDeserializationError.InvariantViolation =
      ProtoDeserializationError.InvariantViolation(field = None, error = message)
  }
}

/** Dynamic synchronizer parameters and their validity interval. Mostly so that we can perform
  * additional checks.
  *
  * @param validFrom
  *   Start point of the validity interval (exclusive)
  * @param validUntil
  *   End point of the validity interval (inclusive)
  */
final case class DynamicSynchronizerParametersWithValidity(
    parameters: DynamicSynchronizerParameters,
    validFrom: CantonTimestamp,
    validUntil: Option[CantonTimestamp],
) {
  def map[T](f: DynamicSynchronizerParameters => T): SynchronizerParameters.WithValidity[T] =
    SynchronizerParameters.WithValidity(validFrom, validUntil, f(parameters))

  def isValidAt(ts: CantonTimestamp): Boolean =
    validFrom < ts && validUntil.forall(ts <= _)

  private def checkValidity(ts: CantonTimestamp, goal: String): Either[String, Unit] =
    EitherUtil.condUnit(
      isValidAt(ts),
      s"Cannot compute $goal for `$ts` because validity of parameters is ($validFrom, $validUntil]",
    )

  /** Computes the decision time for the given activeness time.
    *
    * @return
    *   Left if the synchronizer parameters are not valid at `activenessTime`, the decision time
    *   otherwise
    */
  def decisionTimeFor(activenessTime: CantonTimestamp): Either[String, CantonTimestamp] =
    checkValidity(activenessTime, "decision time").flatMap(_ =>
      activenessTime
        .safeAdd(parameters.confirmationResponseTimeout)
        .flatMap(_.safeAdd(parameters.mediatorReactionTimeout))
    )

  /** Computes the decision time for the given activeness time.
    *
    * @return
    *   Left if the synchronizer parameters are not valid at `activenessTime`, the decision time
    *   otherwise
    */
  def decisionTimeForF(activenessTime: CantonTimestamp): FutureUnlessShutdown[CantonTimestamp] =
    decisionTimeFor(activenessTime).fold(
      err => FutureUnlessShutdown.failed(new IllegalStateException(err)),
      FutureUnlessShutdown.pure,
    )

  def assignmentExclusivityLimitFor(baseline: CantonTimestamp): Either[String, CantonTimestamp] =
    checkValidity(baseline, "assignment exclusivity limit").flatMap(_ =>
      baseline.safeAdd(assignmentExclusivityTimeout)
    )

  /** Computes the participant response time for the given timestamp.
    *
    * @return
    *   Left if the synchronizer parameters are not valid at `timestamp`.
    */
  def participantResponseDeadlineFor(timestamp: CantonTimestamp): Either[String, CantonTimestamp] =
    checkValidity(timestamp, "participant response deadline").flatMap(_ =>
      timestamp.safeAdd(parameters.confirmationResponseTimeout)
    )

  /** Computes the participant response time for the given timestamp.
    *
    * @throws java.lang.IllegalStateException
    *   if the synchronizer parameters are not valid at `timestamp`.
    */
  def participantResponseDeadlineForF(
      timestamp: CantonTimestamp
  ): FutureUnlessShutdown[CantonTimestamp] =
    participantResponseDeadlineFor(timestamp).toFutureUS(new IllegalStateException(_))

  def automaticAssignmentEnabled: Boolean = parameters.automaticAssignmentEnabled
  def mediatorDeduplicationTimeout: NonNegativeFiniteDuration =
    parameters.mediatorDeduplicationTimeout

  def assignmentExclusivityTimeout: NonNegativeFiniteDuration =
    parameters.assignmentExclusivityTimeout
  def sequencerTopologyTimestampTolerance: NonNegativeFiniteDuration =
    parameters.sequencerTopologyTimestampTolerance
  def submissionCostTimestampTopologyTolerance: NonNegativeFiniteDuration =
    parameters.submissionCostTimestampTopologyTolerance
}

object DynamicSynchronizerParametersWithValidity {
  implicit lazy val ordering: Ordering[DynamicSynchronizerParametersWithValidity] =
    Ordering.by(params =>
      (
        params.validFrom,
        // Sort None last using Boolean which sorts false before true
        params.validUntil.isEmpty,
        params.validUntil,
      )
    )
}

/** Utility functions for operating on a sequence (history) of dynamic synchronizer parameters.
  */
object DynamicSynchronizerParametersHistory {

  /** Computes the latest possible decision deadline based on a history of parameter changes.
    *
    * For each item in the history, a potential deadline is calculated by adding its
    * `decisionTimeout` to its `validUntil` timestamp. This method returns the maximum value among
    * all computed deadlines and the initial `lowerBound`.
    *
    * @param history
    *   The sequence of parameter changes over time.
    * @param lowerBound
    *   The minimum timestamp for the result. It also serves as a fallback for items that have an
    *   undefined `validUntil`.
    * @return
    *   The latest possible decision deadline, guaranteed to be at least `lowerBound`.
    */
  def latestDecisionDeadline(
      history: Seq[DynamicSynchronizerParametersWithValidity],
      lowerBound: CantonTimestamp,
  ): CantonTimestamp =
    history.foldLeft(lowerBound) { case (previousBound, parametersChange) =>
      val parameters = parametersChange.parameters
      val maxTime = parametersChange.validUntil.getOrElse(lowerBound)

      val newBound = maxTime + parameters.decisionTimeout

      newBound.max(previousBound)
    }

  /** Computes the latest possible decision deadline based on a history of parameter changes
    * relative to a given topology effective timestamp as an anchor.
    *
    * Note the special handling of the parameters valid at `effectiveAt` below and the associated
    * need to order the parameters by `validFrom` and `validUntil` in descending order.
    */
  def latestDecisionDeadlineEffectiveAt(
      history: Seq[DynamicSynchronizerParametersWithValidity],
      effectiveAt: CantonTimestamp,
  ): CantonTimestamp = {
    val newestToOldest = NonEmpty
      .from(history.sorted(DynamicSynchronizerParametersWithValidity.ordering.reverse))
      .getOrElse(throw new IllegalStateException("no synchronizer parameters found"))

    // Extract parameters valid at effectiveAt for explicit calculation
    // in case parametersAtEffectiveTs has since been redefined (i.e. validUntil.nonEmpty)
    // as we want to anchor the "effectiveAt" decision timeout valid at effectiveAt
    // rather than at validUntil.
    val parametersAtEffectiveTs = newestToOldest.head1

    // Topology sanity check
    require(
      parametersAtEffectiveTs.validUntil.forall(effectiveAt < _),
      s"Parameters effective at $effectiveAt can only be expired later, but encountered ${parametersAtEffectiveTs.validUntil}",
    )

    val historyExcludingEffectiveTsParams = newestToOldest.tail1
    DynamicSynchronizerParametersHistory.latestDecisionDeadline(
      historyExcludingEffectiveTsParams,
      effectiveAt + parametersAtEffectiveTs.parameters.decisionTimeout,
    )
  }
}

/** The class specifies the catch-up parameters governing the catch-up mode of a participant lagging
  * behind with its ACS commitments computation. ***** Parameter recommendations A high
  * [[catchUpIntervalSkip]] outputs more commitments and is slower to catch-up. For equal
  * [[catchUpIntervalSkip]], a high [[nrIntervalsToTriggerCatchUp]] is less aggressive to trigger
  * the catch-up mode.
  *
  * ***** Examples (5,2) and (2,5) both trigger the catch-up mode when the processor lags behind by
  * at least 10 reconciliation intervals. The former catches up quicker, but computes fewer
  * commitments, whereas the latter computes more commitments but is slower to catch-up.
  *
  * @param catchUpIntervalSkip
  *   The number of reconciliation intervals that the participant skips in catch-up mode. A catch-up
  *   interval thus has a length of reconciliation interval * `catchUpIntervalSkip`. All
  *   participants must catch up to the same timestamp. To ensure this, the interval count starts at
  *   EPOCH and gets incremented in catch-up intervals. For example, a reconciliation interval of 5
  *   seconds, and a catchUpIntervalSkip of 2 (intervals), when a participant receiving a valid
  *   commitment at 15 seconds with timestamp 20 seconds, will perform catch-up from 10 seconds to
  *   20 seconds (skipping 15 seconds commitment).
  * @param nrIntervalsToTriggerCatchUp
  *   The number of intervals a participant should lag behind in order to trigger catch-up mode. If
  *   a participant's current timestamp is behind the timestamp of valid received commitments by
  *   `reconciliationInterval` * `catchUpIntervalSkip` * `nrIntervalsToTriggerCatchUp`, then the
  *   participant triggers catch-up mode.
  *
  * @throws java.lang.IllegalArgumentException
  *   when [[catchUpIntervalSkip]] * [[nrIntervalsToTriggerCatchUp]] overflows.
  */
final case class AcsCommitmentsCatchUpParameters private (
    catchUpIntervalSkip: PositiveInt,
    nrIntervalsToTriggerCatchUp: PositiveInt,
) extends PrettyPrintingFromCompanion {

  AcsCommitmentsCatchUpParameters
    .validate(catchUpIntervalSkip, nrIntervalsToTriggerCatchUp)
    .valueOr(err => throw new IllegalArgumentException(s"requirement failed: $err"))

  override def prettyCompanion: PrettyPrintingCompanion[AcsCommitmentsCatchUpParameters] =
    AcsCommitmentsCatchUpParameters

  def toProtoV30: v30.AcsCommitmentsCatchUpConfig = v30.AcsCommitmentsCatchUpConfig(
    catchUpIntervalSkip.value,
    nrIntervalsToTriggerCatchUp.value,
  )

  // the catch-up mode is effectively disabled when the nr of intervals is Int.MaxValue
  def isCatchUpEnabled(): Boolean =
    !(catchUpIntervalSkip.value === 1 && nrIntervalsToTriggerCatchUp.value === Int.MaxValue)
}

object AcsCommitmentsCatchUpParameters
    extends PrettyPrintingCompanion[AcsCommitmentsCatchUpParameters] {

  override protected val pretty: Pretty[AcsCommitmentsCatchUpParameters] = prettyOfClass(
    param("catchUpIntervalSkip", _.catchUpIntervalSkip),
    param("nrIntervalsToTriggerCatchUp", _.nrIntervalsToTriggerCatchUp),
  )

  /** Checks the invariants of the catch-up parameters, returning errors as a Left.
    */
  private[protocol] def validate(
      catchUpIntervalSkip: PositiveInt,
      nrIntervalsToTriggerCatchUp: PositiveInt,
  ): Either[String, Unit] =
    for {
      _ <- Either.cond(
        Either
          .catchOnly[ArithmeticException](
            Math.multiplyExact(catchUpIntervalSkip.value, nrIntervalsToTriggerCatchUp.value)
          )
          .isRight,
        (),
        s"Catch up parameters ($catchUpIntervalSkip, $nrIntervalsToTriggerCatchUp) are too large and cause overflow when computing the catch-up interval",
      )
      _ <- Either.cond(
        catchUpIntervalSkip.value =!= 1 || nrIntervalsToTriggerCatchUp.value =!= 1,
        (),
        s"Catch up config ($catchUpIntervalSkip, $nrIntervalsToTriggerCatchUp) is ambiguous. " +
          s"It is not possible to catch up with a single interval. Did you intend to disable catch-up " +
          s"(please use AcsCommitmentsCatchUpConfig.disabledCatchUp()) or did you intend a different config?",
      )
    } yield ()

  /** Safely creates catch-up parameters, returning invariant violations as a Left. */
  def create(
      catchUpIntervalSkip: PositiveInt,
      nrIntervalsToTriggerCatchUp: PositiveInt,
  ): Either[String, AcsCommitmentsCatchUpParameters] =
    validate(catchUpIntervalSkip, nrIntervalsToTriggerCatchUp).map(_ =>
      AcsCommitmentsCatchUpParameters(catchUpIntervalSkip, nrIntervalsToTriggerCatchUp)
    )

  def fromProtoV30(
      value: v30.AcsCommitmentsCatchUpConfig
  ): ParsingResult[AcsCommitmentsCatchUpParameters] = {
    val v30.AcsCommitmentsCatchUpConfig(catchUpIntervalSkipP, nrIntervalsToTriggerCatchUpP) = value
    for {
      catchUpIntervalSkip <- ProtoConverter.parsePositiveInt(
        "catchup_interval_skip",
        catchUpIntervalSkipP,
      )
      nrIntervalsToTriggerCatchUp <- ProtoConverter.parsePositiveInt(
        "nr_intervals_to_trigger_catch_up",
        nrIntervalsToTriggerCatchUpP,
      )
      parameters <- create(catchUpIntervalSkip, nrIntervalsToTriggerCatchUp)
        .leftMap[ProtoDeserializationError](err =>
          ProtoDeserializationError
            .InvariantViolation(
              field = Some("acs_commitments_catchup"),
              error = err,
            )
        )
    } yield parameters
  }

  def disabledCatchUp(): AcsCommitmentsCatchUpParameters =
    AcsCommitmentsCatchUpParameters(
      PositiveInt.tryCreate(1),
      PositiveInt.tryCreate(Integer.MAX_VALUE),
    )
}
