// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError.ValueConversionError
import com.digitalasset.canton.config.NonNegativeFiniteDuration
import com.digitalasset.canton.config.RequireTypes.PositiveLong
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.time.BftTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.EpochLength
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.BlacklistLeaderSelectionPolicyConfig.{
  HowLongToBlacklist,
  HowManyCanWeBlacklist,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.SequencingParameters.SegmentLength
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v31
import com.digitalasset.canton.time.PositiveFiniteDuration
import com.digitalasset.canton.version.{
  HasProtocolVersionedWrapper,
  ProtoVersion,
  ProtocolVersion,
  ProtocolVersionValidation,
  RepresentativeProtocolVersion,
  VersionedProtoCodec,
  VersioningCompanion,
}

import java.time.Duration
import scala.util.Try

/** @param pbftViewChangeTimeout
  * @param segmentLength
  * @param blacklistLeaderSelectionPolicyConfig
  * @param maxRequestsInBatch
  *   The maximum number of requests in a batch. Needs to be the same across the network for the BFT
  *   time assumptions to hold.
  * @param maxBatchesPerBlockProposal
  *   The maximum number of batches per block proposal (pre-prepare). Needs to be the same across
  *   the network for the BFT time assumptions to hold.
  */
final case class SequencingParameters private (
    pbftViewChangeTimeout: PositiveFiniteDuration,
    pbftViewChangeTimeoutStep: NonNegativeFiniteDuration,
    pbftViewChangeTimeoutUpperBound: NonNegativeFiniteDuration,
    segmentLength: SegmentLength,
    blacklistLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig,
    maxRequestsInBatch: Short,
    maxBatchesPerBlockProposal: Short,
    stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean,
)(
    override val representativeProtocolVersion: RepresentativeProtocolVersion[
      topology.SequencingParameters.type
    ]
) extends PrettyPrintingFromCompanion
    with HasProtocolVersionedWrapper[SequencingParameters] {

  private val maxRequestsPerBlock = maxBatchesPerBlockProposal * maxRequestsInBatch

  require(
    maxRequestsPerBlock < BftTime.MaxRequestsPerBlock,
    s"Maximum block size too big: $maxRequestsInBatch maximum requests per batch and " +
      s"$maxBatchesPerBlockProposal maximum batches per block proposal means " +
      s"$maxRequestsPerBlock maximum requests per block, " +
      s"but the maximum number allowed of requests per block is ${BftTime.MaxRequestsPerBlock}",
  )

  // TODO(#37082): individual caps are needed in order to always ensure the maximum block size
  //  is below the limit; consider this case:
  //  - Initially maxRequestsInBatch = 32, maxBatchesPerBlockProposal = 16
  //  - Batches are disseminated with 32 requests per batch
  //  - Then maxRequestsInBatch becomes 15 and maxBatchesPerBlockProposal becomes 64
  //  - Previously disseminated batches are used in a block proposal,
  //    which would then have 32 * 64 = 2048 requests, exceeding the limit of 1024.
  //  We cannot at the moment enforcing the limit at validation time because the batch size
  //  is not part of the PoA, and changing the PoA requires a Canton protocol change.

  require(
    maxRequestsInBatch <= 32,
    s"Max request in batch too big: $maxRequestsInBatch exceeds maximum allowed of 32",
  )
  require(
    maxBatchesPerBlockProposal <= 31,
    s"Max batches per block proposal too big: $maxBatchesPerBlockProposal exceeds maximum allowed of 31",
  )

  override protected val companionObj: SequencingParameters.type = SequencingParameters

  override def prettyCompanion: PrettyPrintingCompanion[SequencingParameters] =
    SequencingParameters

  def update(
      pbftViewChangeTimeout: PositiveFiniteDuration = this.pbftViewChangeTimeout,
      pbftViewChangeTimeoutStep: NonNegativeFiniteDuration = this.pbftViewChangeTimeoutStep,
      pbftViewChangeTimeoutUpperBound: NonNegativeFiniteDuration =
        this.pbftViewChangeTimeoutUpperBound,
      segmentLength: SegmentLength = this.segmentLength,
      blacklistLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig =
        this.blacklistLeaderSelectionPolicyConfig,
      maxRequestsInBatch: Short = this.maxRequestsInBatch,
      maxBatchesPerBlockProposal: Short = this.maxBatchesPerBlockProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean =
        this.stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
  ): SequencingParameters =
    SequencingParameters(
      pbftViewChangeTimeout = pbftViewChangeTimeout,
      pbftViewChangeTimeoutStep = pbftViewChangeTimeoutStep,
      pbftViewChangeTimeoutUpperBound = pbftViewChangeTimeoutUpperBound,
      segmentLength = segmentLength,
      blacklistLeaderSelectionPolicyConfig = blacklistLeaderSelectionPolicyConfig,
      maxRequestsInBatch = maxRequestsInBatch,
      maxBatchesPerBlockProposal = maxBatchesPerBlockProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology =
        stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
    )(representativeProtocolVersion)

  def toProto31: v31.DynamicSequencingParametersPayload = v31.DynamicSequencingParametersPayload(
    Some(pbftViewChangeTimeout.toProtoPrimitive),
    segmentLength.length.value,
    Option(blacklistLeaderSelectionPolicyConfig.toProto),
    maxRequestsInBatch.toInt,
    maxBatchesPerBlockProposal.toInt,
    pbftViewChangeTimeoutStep = Some(pbftViewChangeTimeoutStep.toProtoPrimitive),
    pbftViewChangeTimeoutUpperBound = Some(pbftViewChangeTimeoutUpperBound.toProtoPrimitive),
    stricterDetectionOfRequestsPotentiallyChangingOrderingTopology =
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
  )
}

object SequencingParameters
    extends VersioningCompanion[SequencingParameters]
    with PrettyPrintingCompanion[SequencingParameters] {

  private implicit val shortPretty: Pretty[Short] = Pretty.prettyOfString(_.toString)
  override protected val pretty: Pretty[SequencingParameters] =
    prettyOfClass(
      param("pbftViewChangeTimeout", _.pbftViewChangeTimeout),
      param("segmentLength", _.segmentLength.length.value),
      param("blacklistConfig", _.blacklistLeaderSelectionPolicyConfig),
      param("maxRequestsInBatch", _.maxRequestsInBatch),
      param("maxBatchesPerBlockProposal", _.maxBatchesPerBlockProposal),
      param("pbftViewChangeTimeoutStep", _.pbftViewChangeTimeoutStep),
      param("pbftViewChangeTimeoutUpperBound", _.pbftViewChangeTimeoutUpperBound),
      param(
        "stricterDetectionOfRequestsPotentiallyChangingOrderingTopology",
        _.stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
      ),
    )

  val DefaultPbftViewChangeTimeout: PositiveFiniteDuration =
    PositiveFiniteDuration.tryCreate(Duration.ofSeconds(10))

  val DefaultPbftViewChangeTimeoutStep: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryFromJavaDuration(Duration.ofSeconds(2))

  val DefaultPbftViewChangeTimeoutUpperBound: NonNegativeFiniteDuration =
    NonNegativeFiniteDuration.tryFromJavaDuration(Duration.ofSeconds(30))

  final case class SegmentLength(length: PositiveLong) {
    def epochLength(numberOfSequencers: Long): EpochLength = EpochLength(
      length.value * numberOfSequencers
    )
  }

  val DefaultHowLongToBlackList: BlacklistLeaderSelectionPolicyConfig.HowLongToBlacklist =
    BlacklistLeaderSelectionPolicyConfig.HowLongToBlacklist.Linear(maximumEpochBlacklisted =
      Some(250L)
    )
  val DefaultHowManyCanWeBlacklist
      : topology.BlacklistLeaderSelectionPolicyConfig.HowManyCanWeBlacklist =
    BlacklistLeaderSelectionPolicyConfig.HowManyCanWeBlacklist.NumFaultsTolerated
  val DefaultLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig =
    BlacklistLeaderSelectionPolicyConfig(
      DefaultHowLongToBlackList,
      DefaultHowManyCanWeBlacklist,
    )
  val NoBlacklistingLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig =
    BlacklistLeaderSelectionPolicyConfig(
      HowLongToBlacklist.NoBlacklisting,
      HowManyCanWeBlacklist.NoBlacklisting,
    )

  val DefaultSegmentLength: SegmentLength = SegmentLength(PositiveLong.tryCreate(10L))
  val DefaultMaxRequestsInBatch: Short = 32
  val DefaultMaxBatchesPerProposal: Short = 16
  val DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean =
    false
  def Default(implicit synchronizerProtocolVersion: ProtocolVersion): SequencingParameters =
    SequencingParameters(
      DefaultPbftViewChangeTimeout,
      DefaultPbftViewChangeTimeoutStep,
      DefaultPbftViewChangeTimeoutUpperBound,
      DefaultSegmentLength,
      DefaultLeaderSelectionPolicyConfig,
      DefaultMaxRequestsInBatch,
      DefaultMaxBatchesPerProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology =
        DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
    )(
      protocolVersionRepresentativeFor(synchronizerProtocolVersion)
    )
  def NoBlacklisting(implicit synchronizerProtocolVersion: ProtocolVersion): SequencingParameters =
    SequencingParameters(
      DefaultPbftViewChangeTimeout,
      DefaultPbftViewChangeTimeoutStep,
      DefaultPbftViewChangeTimeoutUpperBound,
      DefaultSegmentLength,
      NoBlacklistingLeaderSelectionPolicyConfig,
      DefaultMaxRequestsInBatch,
      DefaultMaxBatchesPerProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology =
        DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
    )(
      protocolVersionRepresentativeFor(synchronizerProtocolVersion)
    )

  def fromProto31(
      pvv: ProtocolVersionValidation,
      proto: v31.DynamicSequencingParametersPayload,
  ): ParsingResult[SequencingParameters] =
    for {
      rpv <- protocolVersionRepresentativeFor(ProtoVersion(31))
      pbftViewChangeTimeout <- ProtoConverter
        .required("pbftViewChangeTimeout", proto.pbftViewChangeTimeout)
        .flatMap(PositiveFiniteDuration.fromProtoPrimitive(pvv, "pbftViewChangeTimeout", _))
      pbftViewChangeTimeoutStep <- proto.pbftViewChangeTimeoutStep
        .traverse(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "pbftViewChangeTimeoutStep", _)
        )
        .map(_.getOrElse(DefaultPbftViewChangeTimeoutStep))
      pbftViewChangeTimeoutUpperBound <- proto.pbftViewChangeTimeoutUpperBound
        .traverse(
          NonNegativeFiniteDuration.fromProtoPrimitive(pvv, "pbftViewChangeTimeoutUpperBound", _)
        )
        .map(_.getOrElse(DefaultPbftViewChangeTimeoutUpperBound))
      segmentLength <- PositiveLong
        .create(proto.segmentLength)
        .left
        .map(err => ValueConversionError("segmentLength", err.message))
        .map(SegmentLength(_))
      blacklistLeaderSelectionPolicyConfig <-
        ProtoConverter
          .required("blacklistLeaderSelectionPolicy", proto.blacklistLeaderSelectionPolicy)
          .flatMap(
            BlacklistLeaderSelectionPolicyConfig.fromProto
          )
      maxRequestsInBatch = {
        if (proto.maxRequestsInBatch === 0) DefaultMaxRequestsInBatch
        else proto.maxRequestsInBatch.toShort
      }
      maxBatchesPerProposal = {
        if (proto.maxBatchesPerProposal === 0) DefaultMaxBatchesPerProposal
        else proto.maxBatchesPerProposal.toShort
      }
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology =
        proto.stricterDetectionOfRequestsPotentiallyChangingOrderingTopology
      result <- Try(
        SequencingParameters(
          pbftViewChangeTimeout,
          pbftViewChangeTimeoutStep,
          pbftViewChangeTimeoutUpperBound,
          segmentLength,
          blacklistLeaderSelectionPolicyConfig,
          maxRequestsInBatch,
          maxBatchesPerProposal,
          stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
        )(rpv)
      ).fold(
        ex =>
          Left(
            ValueConversionError(
              "SequencingParameters",
              s"Failed to create SequencingParameters: ${ex.getMessage}",
            )
          ),
        Right(_),
      )
    } yield result

  override def name: String = "SequencingParameters"

  override def versioningTable: data.topology.SequencingParameters.VersioningTable =
    VersioningTable(
      ProtoVersion(31) ->
        VersionedProtoCodec(ProtocolVersion.minimum)(
          v31.DynamicSequencingParametersPayload
        )(
          supportedProtoVersionPVV(_)(SequencingParameters.fromProto31),
          _.toProto31,
        )
    )

  def create(
      pbftViewChangeTimeout: PositiveFiniteDuration = DefaultPbftViewChangeTimeout,
      segmentLength: SegmentLength = DefaultSegmentLength,
      blacklistLeaderSelectionPolicyConfig: BlacklistLeaderSelectionPolicyConfig =
        DefaultLeaderSelectionPolicyConfig,
      maxRequestsInBatch: Short = DefaultMaxRequestsInBatch,
      maxBatchesPerBlockProposal: Short = DefaultMaxBatchesPerProposal,
      pbftViewChangeTimeoutStep: NonNegativeFiniteDuration = DefaultPbftViewChangeTimeoutStep,
      pbftViewChangeTimeoutUpperBound: NonNegativeFiniteDuration =
        DefaultPbftViewChangeTimeoutUpperBound,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology: Boolean =
        DefaultStricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): SequencingParameters =
    SequencingParameters(
      pbftViewChangeTimeout,
      pbftViewChangeTimeoutStep = pbftViewChangeTimeoutStep,
      pbftViewChangeTimeoutUpperBound = pbftViewChangeTimeoutUpperBound,
      segmentLength,
      blacklistLeaderSelectionPolicyConfig,
      maxRequestsInBatch,
      maxBatchesPerBlockProposal,
      stricterDetectionOfRequestsPotentiallyChangingOrderingTopology,
    )(
      protocolVersionRepresentativeFor(synchronizerProtocolVersion)
    )

}
