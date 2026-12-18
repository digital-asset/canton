// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss

import com.digitalasset.canton.ProtocolVersionChecksAnyWordSpec
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  AvailabilityAck,
  BatchId,
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  ConsensusCertificate,
  PrepareCertificate,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  ConsensusSegmentDeserializationContext,
  NewView,
  PbftNetworkMessage,
  PrePrepare,
  Prepare,
  ViewChange,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  GeneratorsBftOrdering,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import org.scalatest.wordspec.AnyWordSpec

final class ConsensusMessageOriginatorTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with ProtocolVersionChecksAnyWordSpec {

  private val generators = new GeneratorsBftOrdering(synchronizerProtocolVersion)
  import generators.*

  private val actualSender = BftNodeId("actual-sender")
  private val claimedOriginator = BftNodeId("claimed-originator")
  private val forgedOriginator = BftNodeId("forged-originator")

  private def commitWithOriginator(message: Commit, from: BftNodeId): Commit =
    Commit.create(
      message.blockMetadata,
      message.viewNumber,
      message.hash,
      message.localTimestamp,
      from,
      Some(actualSender),
    )(synchronizerProtocolVersion)

  private def prepareWithOriginator(message: Prepare, from: BftNodeId): Prepare =
    Prepare.create(
      message.blockMetadata,
      message.viewNumber,
      message.hash,
      from,
      Some(actualSender),
    )(synchronizerProtocolVersion)

  private def prePrepareWithOriginator(message: PrePrepare, from: BftNodeId): PrePrepare =
    PrePrepare.create(
      message.blockMetadata,
      message.viewNumber,
      message.block,
      message.canonicalCommitSet,
      from,
      Some(actualSender),
    )(synchronizerProtocolVersion)

  private def viewChangeWithOriginator(message: ViewChange, from: BftNodeId): ViewChange =
    ViewChange.create(
      message.blockMetadata,
      message.viewNumber,
      message.consensusCerts,
      from,
      Some(actualSender),
    )(synchronizerProtocolVersion)

  private def newViewWithOriginator(message: NewView, from: BftNodeId): NewView =
    NewView.create(
      message.blockMetadata,
      message.viewNumber,
      message.viewChanges,
      message.prePrepares,
      from,
      Some(actualSender),
    )(synchronizerProtocolVersion)

  private val pvv = ProtocolVersionValidation.AlwaysValidation
  private val limits = BftOrdererLimitsView.default
  private val segmentContext =
    ConsensusSegmentDeserializationContext(claimedOriginator, Some(actualSender), limits)

  private def assertNetworkOriginatorBinding(message: PbftNetworkMessage): Unit = {
    message.from should not be actualSender
    val signedProto =
      SignedMessage
        .create(message, TestSignatures.noSignature)(synchronizerProtocolVersion)
        .toProtoV30

    IssConsensusModule
      .parseNetworkMessage(pvv, limits, signedProto, actualSender)
      .isRight shouldBe true
    IssConsensusModule
      .parseNetworkMessage(pvv, limits, signedProto.copy(from = forgedOriginator), actualSender)
      .isLeft shouldBe true
  }

  "PBFT signed-message parsing" should {
    def checkOrigins(pv: ProtocolVersion): Unit = {
      val invalidOrigin = BftNodeId("invalid\u0000origin")
      val sample = prePrepareArb.arbitrary.sample.value
      def prePrepare(origin: BftNodeId, ackOrigin: BftNodeId, pv: ProtocolVersion) =
        PrePrepare.create(
          sample.blockMetadata,
          sample.viewNumber,
          OrderingBlock(
            Seq(
              ProofOfAvailability(
                BatchId.createForTesting("nested"),
                Seq(AvailabilityAck(ackOrigin, TestSignatures.noSignature)),
                sample.blockMetadata.epochNumber,
              )
            )
          ),
          CanonicalCommitSet(Set.empty),
          origin,
          Some(actualSender),
        )(pv)

      val validation = ProtocolVersionValidation.PV(pv)
      val badSigned = prePrepare(invalidOrigin, claimedOriginator, pv)
      val signedWire = v30.SignedMessage.parseFrom(
        SignedMessage.create(badSigned, TestSignatures.noSignature)(pv).toProtoV30.toByteArray
      )
      val signedResult =
        IssConsensusModule.parseNetworkMessage(validation, limits, signedWire, actualSender)

      val badHeader = prePrepare(invalidOrigin, claimedOriginator, pv)
      val headerResult = PrePrepare.fromByteString(
        validation,
        ConsensusSegmentDeserializationContext(invalidOrigin, Some(actualSender), limits),
        badHeader.getCryptographicEvidence,
      )

      val badAck = prePrepare(claimedOriginator, invalidOrigin, pv)
      val ackWire = v30.SignedMessage.parseFrom(
        SignedMessage.create(badAck, TestSignatures.noSignature)(pv).toProtoV30.toByteArray
      )
      val ackResult =
        IssConsensusModule.parseNetworkMessage(validation, limits, ackWire, actualSender)

      if (pv <= ProtocolVersion.v38) {
        signedResult.value.from shouldBe invalidOrigin
        headerResult.value.from shouldBe invalidOrigin
        ackResult.value.message match {
          case parsed: PrePrepare =>
            parsed.block.proofs.head.acks.head.from shouldBe invalidOrigin
          case other => fail(s"Expected PrePrepare, got $other")
        }
      } else {
        signedResult.left.value.toString should include("SignedMessage.from")
        headerResult.left.value.toString should include("ConsensusMessage.from")
        ackResult.left.value.toString should include("AvailabilityAck.from")
      }
    }

    "accept legacy serialized message origins" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      checkOrigins(testedProtocolVersion)
    }

    "reject invalid serialized message origins after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      checkOrigins(testedProtocolVersion)
    }

    "bind each top-level claimed origin to the protocol message while allowing retransmission" in {
      assertNetworkOriginatorBinding(
        prePrepareWithOriginator(prePrepareArb.arbitrary.sample.value, claimedOriginator)
      )
      assertNetworkOriginatorBinding(
        prepareWithOriginator(prepareArb.arbitrary.sample.value, claimedOriginator)
      )
      assertNetworkOriginatorBinding(
        commitWithOriginator(
          commitArb(Some(actualSender)).arbitrary.sample.value,
          claimedOriginator,
        )
      )
      assertNetworkOriginatorBinding(
        viewChangeWithOriginator(viewChangeArb.arbitrary.sample.value, claimedOriginator)
      )
      assertNetworkOriginatorBinding(
        newViewWithOriginator(newViewArb.arbitrary.sample.value, claimedOriginator)
      )
    }

    "use and validate each embedded signed message's own claimed origin in a NewView" in {
      val nestedViewChange = viewChangeWithOriginator(
        viewChangeArb.arbitrary.sample.value,
        BftNodeId("nested-view-change"),
      )
      val nestedPrePrepare = prePrepareWithOriginator(
        prePrepareArb.arbitrary.sample.value,
        BftNodeId("nested-pre-prepare"),
      )
      val newView = NewView.create(
        nestedPrePrepare.blockMetadata,
        nestedPrePrepare.viewNumber,
        Seq(
          SignedMessage.create(nestedViewChange, TestSignatures.noSignature)(
            synchronizerProtocolVersion
          )
        ),
        Seq(
          SignedMessage.create(nestedPrePrepare, TestSignatures.noSignature)(
            synchronizerProtocolVersion
          )
        ),
        claimedOriginator,
        Some(actualSender),
      )(synchronizerProtocolVersion)
      val protoNewView = newView.toProtoV30

      val parsedNewView = NewView
        .fromProtoConsensusMessageV30(pvv, segmentContext, protoNewView)(
          newView.getCryptographicEvidence
        )
        .value
      parsedNewView.actualSender shouldBe Some(actualSender)
      parsedNewView.from shouldBe claimedOriginator
      parsedNewView.viewChanges.map(_.message.actualSender) shouldBe Seq(None)
      parsedNewView.viewChanges.map(_.from) shouldBe Seq(nestedViewChange.from)
      parsedNewView.prePrepares.map(_.message.actualSender) shouldBe Seq(None)
      parsedNewView.prePrepares.map(_.from) shouldBe Seq(nestedPrePrepare.from)

      val protoNestedNewView = protoNewView.message.newView.value
      val mismatchedViewChange = protoNewView.copy(
        message = v30.ConsensusMessage.Message.NewView(
          protoNestedNewView.copy(
            viewChanges = protoNestedNewView.viewChanges.updated(
              0,
              protoNestedNewView.viewChanges.head.copy(from = forgedOriginator),
            )
          )
        )
      )
      NewView
        .fromProtoConsensusMessageV30(pvv, segmentContext, mismatchedViewChange)(
          newView.getCryptographicEvidence
        )
        .isLeft shouldBe true

      val mismatchedPrePrepare = protoNewView.copy(
        message = v30.ConsensusMessage.Message.NewView(
          protoNestedNewView.copy(
            prePrepares = protoNestedNewView.prePrepares.updated(
              0,
              protoNestedNewView.prePrepares.head.copy(from = forgedOriginator),
            )
          )
        )
      )
      NewView
        .fromProtoConsensusMessageV30(pvv, segmentContext, mismatchedPrePrepare)(
          newView.getCryptographicEvidence
        )
        .isLeft shouldBe true
    }

    "validate claimed origins in prepare certificates, commit certificates, and canonical commits" in {
      val prePrepare =
        prePrepareWithOriginator(prePrepareArb.arbitrary.sample.value, claimedOriginator)
      val prepare = prepareWithOriginator(prepareArb.arbitrary.sample.value, claimedOriginator)
      val commit =
        commitWithOriginator(
          commitArb(Some(actualSender)).arbitrary.sample.value,
          claimedOriginator,
        )
      val signedPrePrepare =
        SignedMessage.create(prePrepare, TestSignatures.noSignature)(synchronizerProtocolVersion)
      val signedPrepare =
        SignedMessage.create(prepare, TestSignatures.noSignature)(synchronizerProtocolVersion)
      val signedCommit =
        SignedMessage.create(commit, TestSignatures.noSignature)(synchronizerProtocolVersion)

      val prepareCertificate = PrepareCertificate(signedPrePrepare, Seq(signedPrepare)).toProtoV30
      val parsedPrepareCertificate =
        PrepareCertificate.fromProtoV30(pvv, limits, prepareCertificate).value
      parsedPrepareCertificate.prePrepare.message.actualSender shouldBe None
      parsedPrepareCertificate.prePrepare.from shouldBe claimedOriginator
      parsedPrepareCertificate.prepares.map(_.message.actualSender) shouldBe Seq(None)
      parsedPrepareCertificate.prepares.map(_.from) shouldBe Seq(claimedOriginator)
      PrepareCertificate
        .fromProtoV30(
          pvv,
          limits,
          prepareCertificate.copy(
            prepares = prepareCertificate.prepares.updated(
              0,
              prepareCertificate.prepares.head.copy(from = forgedOriginator),
            )
          ),
        )
        .isLeft shouldBe true
      PrepareCertificate
        .fromProtoV30(
          pvv,
          limits,
          prepareCertificate.copy(
            prePrepare = Some(prepareCertificate.prePrepare.value.copy(from = forgedOriginator))
          ),
        )
        .isLeft shouldBe true

      val commitCertificate = CommitCertificate(signedPrePrepare, Seq(signedCommit)).toProtoV30
      val parsedCommitCertificate =
        CommitCertificate.fromProtoV30(pvv, limits, commitCertificate).value
      parsedCommitCertificate.prePrepare.message.actualSender shouldBe None
      parsedCommitCertificate.prePrepare.from shouldBe claimedOriginator
      parsedCommitCertificate.commits.map(_.message.actualSender) shouldBe Seq(None)
      parsedCommitCertificate.commits.map(_.from) shouldBe Seq(claimedOriginator)
      val viewChange = ViewChange.create(
        prePrepare.blockMetadata,
        prePrepare.viewNumber,
        Seq[ConsensusCertificate](
          PrepareCertificate(signedPrePrepare, Seq(signedPrepare)),
          CommitCertificate(signedPrePrepare, Seq(signedCommit)),
        ),
        claimedOriginator,
        Some(actualSender),
      )(synchronizerProtocolVersion)
      val parsedViewChange = ViewChange
        .fromProtoConsensusMessageV30(pvv, segmentContext, viewChange.toProtoV30)(
          viewChange.getCryptographicEvidence
        )
        .value
      parsedViewChange.actualSender shouldBe Some(actualSender)
      parsedViewChange.from shouldBe claimedOriginator
      parsedViewChange.consensusCerts shouldBe Seq[ConsensusCertificate](
        parsedPrepareCertificate,
        parsedCommitCertificate,
      )

      CommitCertificate
        .fromProtoV30(
          pvv,
          limits,
          commitCertificate.copy(
            commits = commitCertificate.commits.updated(
              0,
              commitCertificate.commits.head.copy(from = forgedOriginator),
            )
          ),
        )
        .isLeft shouldBe true
      CommitCertificate
        .fromProtoV30(
          pvv,
          limits,
          commitCertificate.copy(
            prePrepare = Some(commitCertificate.prePrepare.value.copy(from = forgedOriginator))
          ),
        )
        .isLeft shouldBe true

      val canonicalCommitSet = CanonicalCommitSet(Set(signedCommit)).toProtoV30
      val parsedCanonicalCommitSet =
        CanonicalCommitSet.fromProtoV30(pvv, limits, canonicalCommitSet).value
      parsedCanonicalCommitSet.sortedCommits.map(_.message.actualSender) shouldBe Seq(None)
      parsedCanonicalCommitSet.sortedCommits.map(_.from) shouldBe Seq(claimedOriginator)
      CanonicalCommitSet
        .fromProtoV30(
          pvv,
          limits,
          canonicalCommitSet.copy(
            canonicalCommits = canonicalCommitSet.canonicalCommits.updated(
              0,
              canonicalCommitSet.canonicalCommits.head.copy(from = forgedOriginator),
            )
          ),
        )
        .isLeft shouldBe true
    }
  }
}
