// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.consensus.iss.validation

import com.digitalasset.canton.crypto.{Hash, HashAlgorithm, HashPurpose}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.{
  BatchId,
  OrderingBlock,
  ProofOfAvailability,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.bfttime.CanonicalCommitSet
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.iss.BlockMetadata
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.ordering.{
  CommitCertificate,
  ConsensusCertificate,
  PrepareCertificate,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.MembershipForTesting
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.ConsensusSegment.ConsensusMessage.{
  Commit,
  NewView,
  PrePrepare,
  Prepare,
  ViewChange,
}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AnyWordSpec

class ViewChangeMessageValidatorTest extends AnyWordSpec with BftSequencerBaseTest {
  private val acceptingPbftValidator: PbftMessageValidator = _ => Right(())
  private val myId = BftNodeId("self")
  private val otherId = BftNodeId("otherId")
  private val membership = MembershipForTesting(myId, Set(otherId))
  private val epochNumber = EpochNumber(0L)
  private val epochNumber2 = EpochNumber(1L)
  private val epochNumber3 = EpochNumber(2L)
  private val blockNumbers = NonEmpty(Seq, 1L, 3L, 5L).map(BlockNumber(_))
  private val wrongHash = Hash.digest(
    HashPurpose.BftOrderingPbftBlock,
    ByteString.copyFromUtf8("bad data"),
    HashAlgorithm.Sha256,
  )

  private val view0 = ViewNumber.First
  private val view1 = ViewNumber(view0 + 1)
  private val view2 = ViewNumber(view1 + 1)

  private def prePrepare(
      epochNumber: Long,
      blockNumber: Long,
      viewNumber: Long,
      block: OrderingBlock = OrderingBlock.empty,
  ) = PrePrepare
    .create(
      BlockMetadata.mk(epochNumber, blockNumber),
      ViewNumber(viewNumber),
      block,
      CanonicalCommitSet(Set.empty),
      from = myId,
    )
    .fakeSign

  private def prepare(
      epochNumber: Long,
      blockNumber: Long,
      hash: Hash,
      viewNumber: Long = view0,
      from: BftNodeId = myId,
  ) =
    Prepare
      .create(
        BlockMetadata.mk(epochNumber, blockNumber),
        ViewNumber(viewNumber),
        hash,
        from,
      )
      .fakeSign

  private def commit(
      epochNumber: Long,
      blockNumber: Long,
      hash: Hash,
      viewNumber: Long = ViewNumber.First,
      from: BftNodeId = myId,
  ) =
    Commit
      .create(
        BlockMetadata.mk(epochNumber, blockNumber),
        ViewNumber(viewNumber),
        hash,
        CantonTimestamp.Epoch,
        from,
      )
      .fakeSign

  private def viewChangeMsg(
      viewNumber: ViewNumber,
      consensusCerts: Seq[ConsensusCertificate],
      epochNumber: Long = 0L,
      segment: Long = 1L,
      from: BftNodeId = myId,
  ) =
    ViewChange.create(
      BlockMetadata(EpochNumber(epochNumber), BlockNumber(segment)),
      viewNumber,
      consensusCerts,
      from,
    )

  private def newViewMessage(
      viewNumber: ViewNumber,
      viewChanges: Seq[SignedMessage[ViewChange]],
      prePrepares: Seq[SignedMessage[PrePrepare]],
      from: BftNodeId = myId,
      segment: Long = 1L,
  ): NewView = NewView.create(
    BlockMetadata(EpochNumber(0), BlockNumber(segment)),
    viewNumber,
    viewChanges,
    prePrepares,
    from,
  )

  "ViewChangeMessageValidator.validateViewChangeMessage" should {
    "successfully validate view-change message with no certificates" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val result = validator.validateViewChangeMessage(viewChangeMsg(view1, Seq.empty))

      result shouldBe Right(())
    }

    "error when message is using wrong blockNumber" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view1, Seq.empty, segment = 2L))

      result shouldBe Left("the blockNumber 2 is not the first block in segment 1")
    }

    "error when message has prepare certificates for the wrong epoch" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val pc1 = PrepareCertificate(prePrepare(epochNumber + 1, 1L, view0), Seq.empty)
      val pc2 = PrepareCertificate(prePrepare(epochNumber + 2, 1L, view0), Seq.empty)

      val result = validator.validateViewChangeMessage(viewChangeMsg(view1, Seq(pc1, pc2)))
      result shouldBe Left("there are consensus certs for the wrong epoch (1, 2)")
    }

    "error when message has prepare certificates for the wrong segment" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val pc1 = PrepareCertificate(prePrepare(epochNumber, 0L, view0), Seq.empty)
      val pc2 = PrepareCertificate(prePrepare(epochNumber, 2L, view0), Seq.empty)

      val result = validator.validateViewChangeMessage(viewChangeMsg(view1, Seq(pc1, pc2)))
      result shouldBe Left("there are consensus certs for blocks from the wrong segment (0, 2)")
    }

    "error when message has more than one prepare certificates for the same block" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val pc1 = PrepareCertificate(prePrepare(epochNumber, 1L, view0), Seq.empty)
      val pc2 = PrepareCertificate(prePrepare(epochNumber, 1L, view0), Seq.empty)
      val pc3 = PrepareCertificate(prePrepare(epochNumber, 3L, view0), Seq.empty)
      val pc4 = PrepareCertificate(prePrepare(epochNumber, 3L, view0), Seq.empty)

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view1, Seq(pc1, pc2, pc3, pc4)))

      result shouldBe Left(
        "there are more than one consensus certificates for the following blocks (1, 3)"
      )
    }

    "error when message has certificates with pre-prepares from the current view number or later" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val pc1 = PrepareCertificate(prePrepare(epochNumber, 1L, view2), Seq.empty)
      val pc2 = PrepareCertificate(prePrepare(epochNumber, 3L, view1), Seq.empty)

      val result = validator.validateViewChangeMessage(viewChangeMsg(view1, Seq(pc1, pc2)))

      result shouldBe Left(
        "there are consensus certificate pre-prepares with view numbers (2, 1) higher than or at current view number 1"
      )
    }

    "successfully validate message with good certificates" in {
      val validator =
        new ViewChangeMessageValidator(
          MembershipForTesting(myId),
          blockNumbers,
          acceptingPbftValidator,
        )

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(pp1, Seq(prepare(epochNumber, 1L, pp1.message.hash)))
      val cc = CommitCertificate(pp3, Seq(commit(epochNumber, 3L, pp3.message.hash)))

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view1, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Right(())
    }

    "successfully validate message with commit certificate from higher (or equal) view" in {
      val validator =
        new ViewChangeMessageValidator(
          MembershipForTesting(myId),
          blockNumbers,
          acceptingPbftValidator,
        )

      val pp1 = prePrepare(epochNumber, 1L, view1)

      val cc =
        CommitCertificate(pp1, Seq(commit(epochNumber, 1L, pp1.message.hash, viewNumber = 1L)))

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view1, Seq[ConsensusCertificate](cc)))

      result shouldBe Right(())
    }

    "error when certificates have no messages in them" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val pc = PrepareCertificate(prePrepare(epochNumber, 1L, view0), Seq.empty)
      val cc = CommitCertificate(prePrepare(epochNumber, 3L, view0), Seq.empty)

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view1, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Left(
        "prepare certificate for block 1 has the following errors: there are no prepares, commit certificate for block 3 has the following errors: there are no commits"
      )
    }

    "error when certificates have messages with epoch numbers different across them or different from the pre-prepare's epoch number" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(
        pp1,
        Seq(
          prepare(epochNumber2, 1L, pp1.message.hash),
          prepare(epochNumber3, 1L, pp1.message.hash, from = otherId),
        ),
      )
      val cc = CommitCertificate(
        pp3,
        Seq(
          commit(epochNumber2, 3L, pp3.message.hash),
          commit(epochNumber2, 3L, pp3.message.hash, from = otherId),
        ),
      )

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view2, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Left(
        "prepare certificate for block 1 has the following errors: all prepares should be of the same epoch number, but they are distributed across multiple epoch numbers (1, 2), commit certificate for block 3 has the following errors: commits have epoch number 1 but it should be 0"
      )
    }

    "error when certificates have messages with multiples view numbers of not behind current view number" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(
        pp1,
        Seq(
          prepare(epochNumber, 1L, pp1.message.hash, view2),
          prepare(epochNumber, 1L, pp1.message.hash, view2, from = otherId),
        ),
      )
      val cc = CommitCertificate(
        pp3,
        Seq(
          commit(epochNumber, 3L, pp3.message.hash, view0),
          commit(epochNumber, 3L, pp3.message.hash, view1, from = otherId),
        ),
      )

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view2, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Left(
        "prepare certificate for block 1 has the following errors: prepares have view number 2 but it should be less than current view number 2, commit certificate for block 3 has the following errors: all commits should be of the same view number, but they are distributed across multiple view numbers (0, 1)"
      )
    }

    "error when certificates have multiple messages from the same sender" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp1 = prePrepare(epochNumber, 1L, view0)

      val pc = PrepareCertificate(
        pp1,
        Seq(
          prepare(epochNumber, 1L, pp1.message.hash),
          prepare(epochNumber, 1L, pp1.message.hash),
          prepare(epochNumber, 1L, pp1.message.hash, from = otherId),
        ),
      )

      val result = validator.validateViewChangeMessage(viewChangeMsg(view2, Seq(pc)))

      result shouldBe Left(
        s"prepare certificate for block 1 has the following errors: there are more than one prepares (2) from the same sender $myId"
      )
    }

    "error when certificates have messages from blocks different than the one from the pre-prepare" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(
        pp1,
        Seq(
          prepare(epochNumber, 3L, pp1.message.hash, view1),
          prepare(epochNumber, 3L, pp1.message.hash, view1, from = otherId),
        ),
      )
      val cc = CommitCertificate(
        pp3,
        Seq(
          commit(epochNumber, 1L, pp3.message.hash, view1, from = otherId),
          commit(epochNumber, 2L, pp3.message.hash, view1),
        ),
      )

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view2, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Left(
        "prepare certificate for block 1 has the following errors: there are prepares for the wrong block number (3), commit certificate for block 3 has the following errors: there are commits for the wrong block number (1, 2)"
      )
    }

    "error when certificates have fewer messages than needed to reach strong quorum" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp3 = prePrepare(epochNumber, 3L, view0)
      val cc = CommitCertificate(
        pp3,
        Seq(
          commit(epochNumber, 3L, pp3.message.hash, view1)
        ),
      )

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view2, Seq(cc)))

      result shouldBe Left(
        "commit certificate for block 3 has the following errors: expected at least 2 commits, but only got 1"
      )
    }

    "error when certificates have messages with wrong hash" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(
        pp1,
        Seq(
          prepare(epochNumber, 1L, wrongHash, view1),
          prepare(epochNumber, 1L, wrongHash, view1, from = otherId),
        ),
      )
      val cc = CommitCertificate(
        pp3,
        Seq(
          commit(epochNumber, 3L, wrongHash, view1),
          commit(epochNumber, 3L, wrongHash, view1, from = otherId),
        ),
      )

      val result =
        validator.validateViewChangeMessage(viewChangeMsg(view2, Seq[ConsensusCertificate](pc, cc)))

      result shouldBe Left(
        s"prepare certificate for block 1 has the following errors: prepare from $otherId has non-matching hash, commit certificate for block 3 has the following errors: commit from $otherId has non-matching hash"
      )
    }
  }

  "ViewChangeMessageValidator.validateNewViewMessage" should {
    Seq(false, true).foreach { useCommitCertificates =>
      val certificateType = if (useCommitCertificates) "commit" else "prepare"

      s"require $certificateType selection according to the protocol version when pre-prepare views disagree" in {
        val validator =
          new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
        val nextView = ViewNumber(3L)
        val carriedPrePrepare = prePrepare(epochNumber, 1L, view0)
        val olderPrePrepare = prePrepare(epochNumber, 1L, view1)
        val voters = Seq(myId, otherId)

        def certificate(
            pp: SignedMessage[PrePrepare],
            votingView: ViewNumber,
        ): ConsensusCertificate =
          if (useCommitCertificates)
            CommitCertificate(
              pp,
              voters.map(node => commit(epochNumber, 1L, pp.message.hash, votingView, from = node)),
            )
          else
            PrepareCertificate(
              pp,
              voters.map(node => prepare(epochNumber, 1L, pp.message.hash, votingView, from = node)),
            )

        val viewChanges = Seq(
          viewChangeMsg(nextView, Seq(certificate(carriedPrePrepare, view2))).fakeSign,
          viewChangeMsg(
            nextView,
            Seq(certificate(olderPrePrepare, view1)),
            from = otherId,
          ).fakeSign,
        )
        val bottomBlocks = Seq(
          prePrepare(epochNumber, 3L, nextView),
          prePrepare(epochNumber, 5L, nextView),
        )

        val (expectedPrePrepare, rejectedPrePrepare) =
          if (testedProtocolVersion > ProtocolVersion.v37) (carriedPrePrepare, olderPrePrepare)
          else (olderPrePrepare, carriedPrePrepare)

        validator.validateNewViewMessage(
          newViewMessage(nextView, viewChanges, expectedPrePrepare +: bottomBlocks)
        ) shouldBe Right(())
        validator.validateNewViewMessage(
          newViewMessage(nextView, viewChanges, rejectedPrePrepare +: bottomBlocks)
        ) shouldBe Left(
          "pre-prepare for block 1 does not match the one expected from consensus certificate"
        )
      }
    }

    "successfully validate new-view message with empty view-change messages" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty, from = otherId).fakeSign,
        ),
        Seq(
          prePrepare(epochNumber, 1L, view1),
          prePrepare(epochNumber, 3L, view1),
          prePrepare(epochNumber, 5L, view1),
        ),
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Right(())
    }

    "validate bottom pre-prepares with the PBFT message validator" in {
      val validator = new ViewChangeMessageValidator(
        membership,
        blockNumbers,
        pp =>
          Either.cond(
            pp.blockMetadata.blockNumber != BlockNumber(3L),
            (),
            "invalid canonical commit set",
          ),
      )
      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty, from = otherId).fakeSign,
        ),
        blockNumbers.map(block => prePrepare(epochNumber, block, view1)),
      )

      validator.validateNewViewMessage(newView) shouldBe Left("invalid canonical commit set")
    }

    "reject a bottom pre-prepare not signed by the new-view leader" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)
      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty, from = otherId).fakeSign,
        ),
        blockNumbers.map(block => prePrepare(epochNumber, block, view1)),
        from = otherId,
      )

      validator.validateNewViewMessage(newView).left.value should include(
        "should be from otherId but it is from self"
      )
    }

    "error when message is using wrong blockNumber" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val result =
        validator.validateNewViewMessage(newViewMessage(view1, Seq.empty, Seq.empty, segment = 2L))

      result shouldBe Left("the blockNumber 2 is not the first block in segment 1")
    }

    "error when there are view changes are for wrong epoch" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty, epochNumber = 3).fakeSign,
          viewChangeMsg(view1, Seq.empty, epochNumber = 2).fakeSign,
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left("there are view change messages for the wrong epoch (3, 2 instead of 0)")
    }

    "error when there are view changes are for wrong segment" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty, segment = 3).fakeSign,
          viewChangeMsg(view1, Seq.empty, segment = 2).fakeSign,
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "there are view change messages for the wrong segment identifier (3, 2 instead of 1)"
      )
    }

    "error when there are view changes are for wrong view" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view0, Seq.empty).fakeSign,
          viewChangeMsg(view2, Seq.empty).fakeSign,
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "there are view change messages for the wrong view (0, 2 instead of 1)"
      )
    }

    "error when there are multiple view changes from the same sender" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty).fakeSign,
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "there are more than one view change messages from the same sender for the following nodes: self"
      )
    }

    "error when there is not exactly a quorum of view change messages" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "expected 2 view-change messages, but got 1"
      )
    }

    "error when there is an invalid view change" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val invalidViewChangeMessage = viewChangeMsg(
        view1,
        // prepare certificate with wrong epoch
        Seq(PrepareCertificate(prePrepare(epochNumber + 1, 1L, view0), Seq.empty)),
        from = otherId,
      ).fakeSign

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          invalidViewChangeMessage,
        ),
        Seq.empty,
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "view change message from 'otherId' is invalid: there are consensus certs for the wrong epoch (1)"
      )
    }

    "error when pre-prepares are not exactly for the blocks in the segment" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty, from = otherId).fakeSign,
        ),
        Seq(
          prePrepare(epochNumber, 1L, view1),
          prePrepare(epochNumber, 2L, view1),
          prePrepare(epochNumber, 5L, view1),
        ),
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "expected pre-prepares to be for blocks (in-order) 1, 3, 5 but instead they were for 1, 2, 5"
      )
    }
    "error when there are pre-prepares for the wrong epoch" in {
      val validator =
        new ViewChangeMessageValidator(membership, blockNumbers, acceptingPbftValidator)

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq.empty).fakeSign,
          viewChangeMsg(view1, Seq.empty, from = otherId).fakeSign,
        ),
        Seq(
          prePrepare(epochNumber, 1L, view1),
          prePrepare(epochNumber + 1, 3L, view1),
          prePrepare(epochNumber + 2, 5L, view1),
        ),
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Left(
        "there are pre-prepares for the wrong epoch (1, 2 instead of 0)"
      )
    }

    "successfully validate new-view with correctly picked pre-prepares from certificates" in {
      val validator =
        new ViewChangeMessageValidator(
          MembershipForTesting(myId),
          blockNumbers,
          acceptingPbftValidator,
        )

      val pp1 = prePrepare(epochNumber, 1L, view0)
      val pp3 = prePrepare(epochNumber, 3L, view0)

      val pc = PrepareCertificate(pp1, Seq(prepare(epochNumber, 1L, pp1.message.hash)))
      val cc = CommitCertificate(pp3, Seq(commit(epochNumber, 3L, pp3.message.hash)))

      val newView = newViewMessage(
        view1,
        Seq(
          viewChangeMsg(view1, Seq[ConsensusCertificate](pc, cc)).fakeSign
        ),
        Seq(pp1, pp3, prePrepare(epochNumber, 5L, view1)),
      )

      val result = validator.validateNewViewMessage(newView)

      result shouldBe Right(())
    }
  }

  "error when pre-prepares don't match the ones from the certificates" in {
    val validator = new ViewChangeMessageValidator(
      MembershipForTesting(myId),
      blockNumbers,
      acceptingPbftValidator,
    )

    val pp1 = prePrepare(epochNumber, 1L, view0)
    val pp3 = prePrepare(epochNumber, 3L, view0)

    val pc = PrepareCertificate(pp1, Seq(prepare(epochNumber, 1L, pp1.message.hash)))
    val cc = CommitCertificate(pp3, Seq(commit(epochNumber, 3L, pp3.message.hash)))

    val newView = newViewMessage(
      view1,
      Seq(
        viewChangeMsg(view1, Seq[ConsensusCertificate](pc, cc)).fakeSign
      ),
      Seq(
        prePrepare(epochNumber, 1L, view1),
        prePrepare(epochNumber, 3L, view1),
        prePrepare(epochNumber, 5L, view1),
      ),
    )

    val result = validator.validateNewViewMessage(newView)

    result shouldBe Left(
      "pre-prepare for block 1 does not match the one expected from consensus certificate, pre-prepare for block 3 does not match the one expected from consensus certificate"
    )
  }

  "error when bottom pre-prepares don't match expectations of what they should look like" in {
    val validator = new ViewChangeMessageValidator(
      MembershipForTesting(myId),
      blockNumbers,
      acceptingPbftValidator,
    )

    val newView = newViewMessage(
      view1,
      Seq(
        viewChangeMsg(view1, Seq.empty).fakeSign
      ),
      Seq(
        prePrepare(epochNumber, 1L, view1 + 1),
        prePrepare(
          epochNumber,
          3L,
          view1,
          block = OrderingBlock(
            Seq(
              ProofOfAvailability(
                BatchId.createForTesting("hash"),
                Seq.empty,
                epochNumber,
              )
            )
          ),
        ),
        prePrepare(epochNumber, 5L, view1),
      ),
    )

    val result = validator.validateNewViewMessage(newView)

    result shouldBe Left(
      "pre-prepare for bottom block 1 should be for view 1 but it is for 2, pre-prepare for block 3 should be for bottom block, but it contains proofs of availability"
    )
  }
}
