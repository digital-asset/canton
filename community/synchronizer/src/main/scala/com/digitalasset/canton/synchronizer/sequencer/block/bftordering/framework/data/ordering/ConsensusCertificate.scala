// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  SignedMessage,
  SignedMessageContentParser,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  ConsensusSegmentDeserializationContext,
  PrePrepare,
  Prepare,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.{
  CommitCertificate as ProtoCommitCertificate,
  ConsensusCertificate as ProtoConsensusCertificate,
  PrepareCertificate as ProtoPrepareCertificate,
}
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}

sealed trait ConsensusCertificate {
  def prePrepare: SignedMessage[PrePrepare]
  def blockMetadata: BlockMetadata = prePrepare.message.blockMetadata
}

final case class PrepareCertificate(
    override val prePrepare: SignedMessage[PrePrepare],
    prepares: Seq[SignedMessage[Prepare]],
) extends ConsensusCertificate {
  private lazy val sortedPrepares: Seq[SignedMessage[Prepare]] = prepares.sorted

  def toProtoV30: ProtoPrepareCertificate =
    ProtoPrepareCertificate(Some(prePrepare.toProtoV30), sortedPrepares.map(_.toProtoV30))
}

final case class CommitCertificate(
    override val prePrepare: SignedMessage[PrePrepare],
    commits: Seq[SignedMessage[Commit]],
) extends ConsensusCertificate {
  private lazy val sortedCommits: Seq[SignedMessage[Commit]] = commits.sorted

  def toProtoV30: ProtoCommitCertificate =
    ProtoCommitCertificate(Some(prePrepare.toProtoV30), sortedCommits.map(_.toProtoV30))
}

object ConsensusCertificate {
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      limits: BftOrdererLimitsView,
      consensusCertificate: ProtoConsensusCertificate,
  ): ParsingResult[ConsensusCertificate] =
    consensusCertificate.certificate match {
      case ProtoConsensusCertificate.Certificate.Empty =>
        Left(ProtoDeserializationError.OtherError("consensus certificate is empty"))
      case ProtoConsensusCertificate.Certificate.PrepareCertificate(prepareCertificate) =>
        PrepareCertificate.fromProtoV30(pvv, limits, prepareCertificate)
      case ProtoConsensusCertificate.Certificate.CommitCertificate(commitCertificate) =>
        CommitCertificate.fromProtoV30(pvv, limits, commitCertificate)
    }
}

object PrepareCertificate {

  def apply(
      prePrepare: SignedMessage[PrePrepare],
      prepares: Seq[SignedMessage[Prepare]],
  ): PrepareCertificate = {
    // sort the prepares to ensure that the order is deterministic and consistent across different nodes
    val sortedPrepares = prepares.sorted
    new PrepareCertificate(prePrepare, sortedPrepares)
  }
  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      limits: BftOrdererLimitsView,
      prepareCertificate: v30.PrepareCertificate,
  ): ParsingResult[PrepareCertificate] =
    for {
      // We set the actual sender of nested messages to `None`
      //  as the sender is set in the outer message and is unused for nested messages.
      prePrepare <- ProtoConverter
        .parseRequired(
          SignedMessage.fromProtoV30(
            pvv,
            SignedMessageContentParser.fromCompanion(PrePrepare)(nestedClaimedOriginator =>
              ConsensusSegmentDeserializationContext(nestedClaimedOriginator, None, limits)
            ),
          ),
          "prePrepare",
          prepareCertificate.prePrepare,
        )
      prepares <- ProtoValidation.validateLengthThen(
        prepareCertificate.prepares,
        "prepares",
        pvv,
        ValidationParam(ProtocolVersion.v38 -> limits.maxPrepares),
      ) { (prepare, _) =>
        SignedMessage.fromProtoV30(pvv, Prepare.nestedSignedMessageParser)(prepare)
      }
    } yield PrepareCertificate(prePrepare, prepares)
}

object CommitCertificate {
  implicit val ordering: Ordering[Commit] =
    Ordering.by(commit => (commit.from, commit.localTimestamp))

  def apply(
      prePrepare: SignedMessage[PrePrepare],
      commits: Seq[SignedMessage[Commit]],
  ): CommitCertificate = {
    // sort the commits to ensure that the order is deterministic and consistent across different nodes
    val sortedCommits = commits.sorted
    new CommitCertificate(prePrepare, sortedCommits)
  }

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      limits: BftOrdererLimitsView,
      commitCertificate: v30.CommitCertificate,
  ): ParsingResult[CommitCertificate] =
    // We set the actual sender of nested messages to `None`
    //  as the sender is set in the outer message and is unused for nested messages.
    for {
      prePrepare <- ProtoConverter
        .parseRequired(
          SignedMessage.fromProtoV30(
            pvv,
            SignedMessageContentParser.fromCompanion(PrePrepare)(nestedClaimedOriginator =>
              ConsensusSegmentDeserializationContext(nestedClaimedOriginator, None, limits)
            ),
          ),
          "prePrepare",
          commitCertificate.prePrepare,
        )
      commits <- ProtoValidation.validateLengthThen(
        commitCertificate.commits,
        "commits",
        pvv,
        ValidationParam(ProtocolVersion.v38 -> limits.maxCommits),
      ) { (commit, _) =>
        SignedMessage.fromProtoV30(pvv, Commit.innerSignedMessageParser)(commit)
      }
    } yield CommitCertificate(prePrepare, commits)
}
