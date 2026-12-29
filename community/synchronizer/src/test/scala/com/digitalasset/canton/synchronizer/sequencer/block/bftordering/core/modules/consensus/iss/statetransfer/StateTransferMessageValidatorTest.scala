// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.protocol.BftOrdererLimitsView
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.crypto.CryptoProvider.AuthenticatedMessageType.BftSignedStateTransferMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.IssConsensusModule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.data.Bootstrap.BootstrapEpochNumber
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.statetransfer.StateTransferTestHelpers.{
  aBlockMetadata,
  aCommitCert,
  myId,
  otherId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.OrderingBlock
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.CommitCertificate
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  MembershipForTesting,
  OrderingTopologyForTesting,
  OrderingTopologyInfo,
  SequencingParameters,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Consensus.StateTransferMessage.{
  BlockTransferRequest,
  BlockTransferResponse,
  BlockTransferResponse31,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  PrePrepare,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  failingCryptoProvider,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30
import com.digitalasset.canton.version.v1.UntypedVersionedMessage
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

final class StateTransferMessageValidatorTest extends AnyWordSpec with BftSequencerBaseTest {

  import StateTransferMessageValidatorTest.*

  private val metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering
  private val validator =
    new StateTransferMessageValidator[ProgrammableUnitTestEnv](metrics, loggerFactory)

  "preserve validation and certificate bytes when clearing senders in state transfer responses" in {
    def withLegacySender(certificate: CommitCertificate): CommitCertificate = {
      val pp = certificate.prePrepare.message
      CommitCertificate(
        PrePrepare
          .create(
            pp.blockMetadata,
            pp.viewNumber,
            pp.block,
            pp.canonicalCommitSet,
            pp.from,
            Some(myId),
          )
          .fakeSign,
        certificate.commits.map { signed =>
          val commit = signed.message
          Commit
            .create(
              commit.blockMetadata,
              commit.viewNumber,
              commit.hash,
              commit.localTimestamp,
              commit.from,
              Some(myId),
            )
            .fakeSign
        },
      )
    }
    val legacyCertificate = withLegacySender(aCommitCert())

    def check(legacy: BlockTransferResponse, parsed: BlockTransferResponse): Unit = {
      parsed should not be legacy
      parsed.from shouldBe myId
      parsed.commitCertificates.map(_.toProtoV30) shouldBe
        legacy.commitCertificates.map(_.toProtoV30)
      parsed.commitCertificates.map(_.prePrepare.message.hash) shouldBe
        legacy.commitCertificates.map(_.prePrepare.message.hash)
      parsed.commitCertificates.foreach { cert =>
        cert.prePrepare.message.actualSender shouldBe None
        cert.commits.foreach(_.message.actualSender shouldBe None)
      }
      validator.validateBlockTransferResponse(
        legacy,
        BootstrapEpochNumber,
        aMembershipWithOnlyOtherNode,
      ) shouldBe Right(())
      validator.validateBlockTransferResponse(
        parsed,
        BootstrapEpochNumber,
        aMembershipWithOnlyOtherNode,
      ) shouldBe Right(())
    }

    val legacy31 = BlockTransferResponse31
      .create(
        Seq(
          legacyCertificate,
          withLegacySender(aCommitCert(BlockMetadata(EpochNumber.First, BlockNumber(1L)))),
        ),
        myId,
      )(ProtocolVersion.v37)
    val parsed31 = IssConsensusModule
      .parseStateTransferMessage(
        ProtocolVersionValidation.AlwaysValidation,
        BftOrdererLimitsView.default,
        myId,
        legacy31.fakeSign.toProtoV30,
      )
      .value
    parsed31.toProtoV30 shouldBe legacy31.fakeSign.toProtoV30
    parsed31.message match {
      case response: BlockTransferResponse31 => check(legacy31, response)
      case other => fail(s"Expected v31 block transfer response, got $other")
    }
  }

  "validate block transfer request" in {
    Table[BlockTransferRequest, Either[String, Unit]](
      ("request", "expected result"),
      // negative: genesis start epoch
      (
        BlockTransferRequest.create(BootstrapEpochNumber, otherId),
        Left("state transfer is supported only after genesis, but start epoch -1 received"),
      ),
      // positive
      (
        BlockTransferRequest.create(EpochNumber(1L), otherId),
        Right(()),
      ),
    ).forEvery { (request, expectedResult) =>
      validator.validateBlockTransferRequest(
        request
      ) shouldBe expectedResult
    }
  }

  // A single response can carry multiple commit certificates (reusing the
  //  retransmission response message). Make sure every certificate is validated, not just the first one.
  "validate a multi-certificate block transfer response" in {
    Table(
      (
        "block transfer response",
        "latest locally completed epoch",
        "membership",
        "expected result",
      ),
      // negative: the first certificate is valid, but a later one has an unexpected epoch
      (
        BlockTransferResponse31.create(
          Seq(
            aCommitCert(),
            aCommitCert(BlockMetadata(EpochNumber(1L), BlockNumber(1L))),
          ),
          otherId,
        ),
        BootstrapEpochNumber,
        aMembershipWithOnlyOtherNode,
        Left(
          "received a block transfer response from 'other' containing pre-prepare(s) with unexpected epoch(s) " +
            "List(1), expected 0"
        ),
      ),
      // negative: the first certificate is valid, but a later one has an invalid consensus certificate
      (
        BlockTransferResponse31.create(
          Seq(
            aCommitCert(),
            aCommitCert(BlockMetadata(EpochNumber.First, BlockNumber(1L))).copy(commits = Seq.empty),
          ),
          otherId,
        ),
        BootstrapEpochNumber,
        aMembershipWithOnlyOtherNode,
        Left(
          "received a block transfer response from 'other' containing a commit certificate with the following issue: " +
            "commit certificate for block 1 has the following errors: there are no commits"
        ),
      ),
      // positive: all certificates are valid
      (
        BlockTransferResponse31.create(
          Seq(
            aCommitCert(),
            aCommitCert(BlockMetadata(EpochNumber.First, BlockNumber(1L))),
          ),
          otherId,
        ),
        BootstrapEpochNumber,
        aMembershipWithOnlyOtherNode,
        Right(()),
      ),
    ).forEvery { (response, latestLocallyCompletedEpoch, membership, expectedResult) =>
      validator.validateBlockTransferResponse(
        response,
        latestLocallyCompletedEpoch,
        membership,
      ) shouldBe expectedResult
    }
  }

  // Requests are protobuf-compatible across the v30 and v31 state transfer messages, so the embedded wire version
  //  must be checked: a v30-tagged payload must be rejected rather than parsed as v31.
  "accept only a protocol v31 state transfer message over the wire" in {
    val wireTaggedV31 =
      BlockTransferRequest.create(EpochNumber.First, otherId).fakeSign.toProtoV30
    val wireTaggedV30 = wireTaggedV31.copy(message =
      UntypedVersionedMessage
        .parseFrom(wireTaggedV31.message.toByteArray)
        .copy(version = 30)
        .toByteString
    )

    parseStateTransferMessageFromWire(wireTaggedV31).value.message shouldBe a[
      BlockTransferRequest
    ]
    inside(parseStateTransferMessageFromWire(wireTaggedV30)) {
      case Left(ProtoDeserializationError.OtherError(error)) =>
        error should include("Unable to find deserializer for version ProtoVersion(30)")
    }
  }

  private def parseStateTransferMessageFromWire(proto: v30.SignedMessage) =
    IssConsensusModule.parseStateTransferMessage(
      testedProtocolVersionValidation,
      BftOrdererLimitsView.default,
      otherId,
      proto,
    )

  "skip old block transfer responses" in {
    implicit val context: ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
      new ProgrammableUnitTestContext

    val blockMetadata = BlockMetadata(EpochNumber(1), BlockNumber(1))
    val prePrepare = PrePrepare.create(
      blockMetadata,
      ViewNumber.First,
      OrderingBlock.empty,
      CanonicalCommitSet.empty,
      otherId,
    )(testedProtocolVersion)
    val commitCertificate = CommitCertificate(prePrepare.fakeSign, Seq.empty)
    val orderingTopology = OrderingTopologyForTesting(Set(myId, otherId))
    val leaders = Seq(myId, otherId)
    val orderingTopologyInfo = OrderingTopologyInfo[ProgrammableUnitTestEnv](
      myId,
      currentTopology = orderingTopology,
      currentCryptoProvider = failingCryptoProvider,
      currentLeaders = leaders,
      currentBlacklistedNodes = Seq.empty,
      previousTopology = orderingTopology,
      previousCryptoProvider = failingCryptoProvider,
      previousLeaders = leaders,
      previousBlacklistedNodes = Seq.empty,
    )

    val response = BlockTransferResponse31.create(Seq(commitCertificate), otherId)
    assertLogs(
      validator.validateUnverifiedStateTransferNetworkMessage(
        response.fakeSign,
        EpochNumber(1),
        orderingTopologyInfo,
      ),
      logLine => {
        logLine.level shouldBe Level.INFO
        logLine.message shouldBe "Old block transfer response from epoch 1, we have completed epoch 1, dropping..."
      },
    )

    context.extractSelfMessages() shouldBe empty
  }

  "block transfer response signature verification" when {
    "it contains no commit certificate" in {
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext
      val cryptoProvider = spy(ProgrammableUnitTestEnv.noSignatureCryptoProvider)

      val response = BlockTransferResponse31.create(Seq.empty, otherId)
      validator.verifyStateTransferMessage(
        response.fakeSign,
        aMembershipWith2Nodes,
        cryptoProvider,
      )

      context.runPipedMessages() should contain only
        Consensus.StateTransferMessage.VerifiedStateTransferMessage(response)

      verify(cryptoProvider, times(1))
        .verifySignedMessage(response.fakeSign, BftSignedStateTransferMessage)
    }

    "contains commit certificate is skipped" in {
      implicit val context
          : ProgrammableUnitTestContext[Consensus.Message[ProgrammableUnitTestEnv]] =
        new ProgrammableUnitTestContext

      val response = BlockTransferResponse31.create(Seq(aCommitCert(aBlockMetadata)), otherId)
      validator.verifyStateTransferMessage(
        response.fakeSign,
        aMembershipWith2Nodes,
        failingCryptoProvider,
      )

      context.extractSelfMessages() should contain only
        Consensus.StateTransferMessage.VerifiedStateTransferMessage(response)
    }
  }

}

object StateTransferMessageValidatorTest {
  private def aMembershipWithOnlyOtherNode(implicit pv: ProtocolVersion) =
    Membership(
      myId,
      OrderingTopologyForTesting(Set(otherId), Option(SequencingParameters.Default)),
      leaders = Seq(otherId),
      blacklistedNodes = Seq.empty,
    )
  private def aMembershipWith2Nodes(implicit pv: ProtocolVersion) =
    MembershipForTesting(myId, Set(otherId))
}
