// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.validation

import com.digitalasset.canton.crypto.TestHash
import com.digitalasset.canton.data.ViewPosition.{MerklePathElement, MerkleSeqIndex}
import com.digitalasset.canton.data.{CantonTimestamp, ViewPosition}
import com.digitalasset.canton.participant.protocol.ProtocolProcessor.{
  WrongRecipients,
  WrongRecipientsDueToTopologyChange,
}
import com.digitalasset.canton.participant.protocol.TestProcessingSteps.TestViewTree
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.{RequestId, RootHash, ViewHash}
import com.digitalasset.canton.sequencing.protocol.{
  MemberRecipient,
  Recipient,
  Recipients,
  RecipientsTree,
}
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.{Member, ParticipantId, TestingTopology}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTestWordSpec, HasExecutionContext, LfPartyId}
import com.digitalasset.nonempty.NonEmpty

import scala.annotation.tailrec

class RecipientsValidatorTest extends BaseTestWordSpec with HasExecutionContext {

  case class TestInput(viewTree: TestViewTree, recipients: Recipients)

  def mkValidator(protocolVersion: ProtocolVersion): RecipientsValidator[TestInput] =
    new RecipientsValidator[TestInput](_.viewTree, _.recipients, protocolVersion, loggerFactory)

  lazy val requestId: RequestId = RequestId(CantonTimestamp.Epoch)

  lazy val inactive: LfPartyId = LfPartyId.assertFromString("inactive::default")

  lazy val party1: LfPartyId = LfPartyId.assertFromString("party1::default")
  lazy val participant1: ParticipantId = ParticipantId("participant1")

  lazy val party2: LfPartyId = LfPartyId.assertFromString("party2::default")
  lazy val participant2: ParticipantId = ParticipantId("participant2")

  lazy val snapshot: TopologySnapshot =
    TestingTopology
      .from(topology =
        Map(
          inactive -> Map.empty,
          party1 -> Map(participant1 -> ParticipantPermission.Submission),
          party2 -> Map(participant2 -> ParticipantPermission.Submission),
        )
      )
      .build(loggerFactory)
      .topologySnapshot()

  def viewHash(i: Int): ViewHash = ViewHash(TestHash.digest(i))

  def mkRootHash(i: Int): RootHash = RootHash(TestHash.digest(i))

  @tailrec
  final def mkViewPosition(depth: Int, acc: ViewPosition = ViewPosition.root): ViewPosition =
    if (depth <= 0) acc else mkViewPosition(depth - 1, MerkleSeqIndex(List.empty) +: acc)

  @tailrec
  final def mkRecipients[A <: Member](
      groupsViewToRoot: Seq[NonEmpty[Set[A]]],
      acc: Seq[RecipientsTree] = Seq.empty,
  ): Recipients = (groupsViewToRoot: @unchecked) match {
    case Seq() => Recipients(NonEmpty.from(acc).value)
    case Seq(head, tail*) =>
      mkRecipients(tail, Seq(RecipientsTree(head.map(MemberRecipient.apply), acc)))
  }

  def mkGroup(member: Member, members: Member*): NonEmpty[Set[Recipient]] =
    NonEmpty(Set, member, members*).map(MemberRecipient.apply)

  def mkInput1(
      informees: Seq[LfPartyId],
      members: NonEmpty[Seq[Member]],
      rootHash: Int = 0,
      viewDepth: Int = 1,
  ): TestInput = {
    val viewTree = TestViewTree(
      viewHash(1),
      mkRootHash(rootHash),
      informees.toSet,
      viewPosition = mkViewPosition(viewDepth),
    )
    val recipients = Recipients.cc(members.head1, members.tail1*)
    TestInput(viewTree, recipients)
  }

  def mkInput2(
      informees: Seq[LfPartyId],
      recipients: Recipients,
      rootHash: Int = 0,
      viewDepth: Int = 1,
  ): TestInput = {
    val viewTree = TestViewTree(
      viewHash(1),
      mkRootHash(rootHash),
      informees.toSet,
      viewPosition = mkViewPosition(viewDepth),
    )
    TestInput(viewTree, recipients)
  }

  // Before PV`transparency`, an invalid recipients group discards the view at that position with all
  // its ancestors. From PV`transparency`+, it affects only the copy of the view that carries it: the
  // copy is discarded if the group is for its own position, and otherwise is kept but is only valid
  // below the position of the group.
  private val checkPerCopy: Boolean =
    testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId

  val validator: RecipientsValidator[TestInput] = mkValidator(testedProtocolVersion)

  def discarding(
      mainViewPosition: List[MerklePathElement],
      viewPosition: List[MerklePathElement],
  ): String =
    if (!checkPerCopy) s"Discarding $viewPosition with all ancestors..."
    else if (mainViewPosition == viewPosition)
      s"Discarding this copy of the view at $mainViewPosition..."
    else s"Using this copy of the view at $mainViewPosition only below $viewPosition..."

  // Inputs that are retained without restriction.
  def kept(inputs: TestInput*): Seq[(TestInput, ViewPosition)] =
    inputs.map(_ -> ViewPosition.root)

  s"The recipients validator for $testedProtocolVersion" when {
    "a single view is ok" must {
      "retain the view" in {
        val input = mkInput1(Seq(party1, party2), NonEmpty(Seq, participant1, participant2))

        val (wrongRecipients, goodInputs) = validator
          .retainInputsWithValidRecipients(requestId, Seq(input), snapshot, None)
          .futureValueUS

        goodInputs shouldBe kept(input)
        wrongRecipients shouldBe empty
      }
    }

    "two nested views are ok" must {
      "retain all views" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput2(
          Seq(party1, party2),
          mkRecipients(
            Seq(NonEmpty(Set, participant1, participant2), NonEmpty(Set, participant1))
          ),
          viewDepth = 2,
        )

        val (wrongRecipients, goodInputs) = validator
          .retainInputsWithValidRecipients(
            requestId,
            Seq(parentInput, childInput),
            snapshot,
            None,
          )
          .futureValueUS

        goodInputs shouldBe kept(parentInput, childInput)
        wrongRecipients shouldBe empty
      }
    }

    "several views are validated" must {
      "look up the participants of all informees with a single call" in {
        val topology = mock[TopologySnapshot]
        when(topology.activeParticipantsOfParties(any[List[LfPartyId]])(anyTraceContext))
          .thenAnswer[Seq[LfPartyId]](parties =>
            snapshot.activeParticipantsOfParties(parties)(traceContext)
          )

        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput2(
          Seq(party1, party2),
          mkRecipients(Seq(NonEmpty(Set, participant1, participant2), NonEmpty(Set, participant1))),
          viewDepth = 2,
        )

        validator
          .retainInputsWithValidRecipients(
            requestId,
            Seq(parentInput, childInput),
            topology,
            None,
          )
          .futureValueUS

        verify(topology, times(1)).activeParticipantsOfParties(any[Seq[LfPartyId]])(anyTraceContext)
      }
    }

    "a view has a party without an active participant" must {
      "discard the view" in {
        val input = mkInput1(Seq(inactive, party1), NonEmpty(Seq, participant1))
        val viewPosition = input.viewTree.viewPosition

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(requestId, Seq(input), snapshot, None)
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $viewPosition has informees without an active participant: Set(inactive::default). Discarding $viewPosition...""",
          ),
        )

        goodInputs shouldBe empty
        wrongRecipients.loneElement shouldBe WrongRecipients(input.viewTree)
      }

      "not warn if that is due to a topology change" in {
        val input = mkInput1(Seq(inactive, party1), NonEmpty(Seq, participant1))

        val submissionSnapshot: TopologySnapshot =
          TestingTopology
            .from(topology =
              Map(
                inactive -> Map(participant1 -> ParticipantPermission.Submission),
                party1 -> Map(participant1 -> ParticipantPermission.Submission),
                party2 -> Map(participant2 -> ParticipantPermission.Submission),
              )
            )
            .build(loggerFactory)
            .topologySnapshot()

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(input),
              snapshot,
              Some(submissionSnapshot),
            )
            .futureValueUS
            // No assertion to explicitly check that no warning is emitted
        )

        goodInputs shouldBe empty
        wrongRecipients.loneElement shouldBe WrongRecipientsDueToTopologyChange(input.viewTree)
      }
    }

    "views have different root hashes" must {
      "throw an exception" in {
        val input1 = mkInput1(Seq(party1), NonEmpty(Seq, participant1), rootHash = 0)
        val input2 = mkInput1(Seq(party1), NonEmpty(Seq, participant1), rootHash = 1)

        loggerFactory.assertInternalError[IllegalArgumentException](
          validator.retainInputsWithValidRecipients(
            requestId,
            Seq(input1, input2),
            snapshot,
            None,
          ),
          _.getMessage should startWith("Views with different root hashes are not supported:"),
        )
      }
    }

    "a subview has a problem" must {
      "also discard the parent view" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput2(
          Seq(party1, inactive),
          mkRecipients(Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1))),
          viewDepth = 2,
        )

        val childViewPosition = childInput.viewTree.viewPosition

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $childViewPosition has informees without an active participant: Set(inactive::default). Discarding $childViewPosition...""",
          ),
        )

        goodInputs shouldBe empty
        wrongRecipients shouldBe Seq(
          WrongRecipients(parentInput.viewTree),
          WrongRecipients(childInput.viewTree),
        )
      }

      "not warn if that is due to a topology change" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput2(
          Seq(party1, inactive),
          mkRecipients(Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1))),
          viewDepth = 2,
        )

        val submissionSnapshot: TopologySnapshot =
          TestingTopology
            .from(topology =
              Map(
                inactive -> Map(participant1 -> ParticipantPermission.Submission),
                party1 -> Map(participant1 -> ParticipantPermission.Submission),
                party2 -> Map(participant2 -> ParticipantPermission.Submission),
              )
            )
            .build(loggerFactory)
            .topologySnapshot()

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              Some(submissionSnapshot),
            )
            .futureValueUS
            // No assertion to explicitly check that no warning is emitted
        )

        goodInputs shouldBe empty
        wrongRecipients shouldBe Seq(
          WrongRecipientsDueToTopologyChange(parentInput.viewTree),
          WrongRecipientsDueToTopologyChange(childInput.viewTree),
        )
      }
    }

    "a view has a missing recipient" must {
      "discard the view" in {
        val input = mkInput1(Seq(party1, party2), NonEmpty(Seq, participant1))
        val viewPosition = input.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(requestId, Seq(input), snapshot, None)
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $viewPosition has missing recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $viewPosition. ${discarding(
                mainViewPosition = viewPosition,
                viewPosition = viewPosition,
              )}""",
          ),
        )

        goodInputs shouldBe empty
        wrongRecipients.loneElement shouldBe WrongRecipients(input.viewTree)
      }

      "not warn if that is due to a topology change" in {
        val input = mkInput1(Seq(party1, party2), NonEmpty(Seq, participant1))

        val submissionSnapshot: TopologySnapshot =
          TestingTopology
            .from(topology =
              Map(
                inactive -> Map.empty,
                party1 -> Map(participant1 -> ParticipantPermission.Submission),
                party2 -> Map(participant1 -> ParticipantPermission.Submission),
              )
            )
            .build(loggerFactory)
            .topologySnapshot()

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(input),
              snapshot,
              Some(submissionSnapshot),
            )
            .futureValueUS
            // No assertion to explicitly check that no warning is emitted
        )

        goodInputs shouldBe empty
        wrongRecipients.loneElement shouldBe WrongRecipientsDueToTopologyChange(input.viewTree)
      }
    }

    "a parent view has a missing recipient" must {
      "discard the parent view or restrict the copy of the child view" in {
        val parentInput =
          mkInput1(
            Seq(party1, party2),
            NonEmpty(Seq, participant1, participant2),
            viewDepth = 1,
          )

        val childInput = mkInput2(
          Seq(party1),
          mkRecipients(Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1))),
          viewDepth = 2,
        )

        val parentViewPosition = parentInput.viewTree.viewPosition.position
        val childViewPosition = childInput.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $childViewPosition has missing recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $parentViewPosition. ${discarding(
                mainViewPosition = childViewPosition,
                viewPosition = parentViewPosition,
              )}""",
          ),
        )

        if (checkPerCopy) {
          // The parent stays valid, and the child copy is only valid below the parent.
          goodInputs shouldBe Seq(
            parentInput -> ViewPosition.root,
            childInput -> parentInput.viewTree.viewPosition,
          )
          wrongRecipients shouldBe empty
        } else {
          // The parent is discarded, and the child is kept.
          goodInputs shouldBe kept(childInput)
          wrongRecipients.loneElement shouldBe WrongRecipients(parentInput.viewTree)
        }
      }

      // This cannot be due to a topology change, because it would affect all views
    }

    "one of several copies of a view has a missing recipient for the parent view" must {
      "discard the parent view or restrict only that copy" in {
        val parentInput =
          mkInput1(
            Seq(party1, party2),
            NonEmpty(Seq, participant1, participant2),
            viewDepth = 1,
          )

        // Two envelopes carry the same child view. The first one is missing participant2 at the
        // parent's level, the second one is correct.
        val badChildInput = mkInput2(
          Seq(party1),
          mkRecipients(Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1))),
          viewDepth = 2,
        )
        val goodChildInput = mkInput2(
          Seq(party1),
          mkRecipients(
            Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1, participant2))
          ),
          viewDepth = 2,
        )

        val parentViewPosition = parentInput.viewTree.viewPosition.position
        val goodChildViewPosition = goodChildInput.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, badChildInput, goodChildInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $goodChildViewPosition has missing recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $parentViewPosition. ${discarding(
                mainViewPosition = goodChildViewPosition,
                viewPosition = parentViewPosition,
              )}""",
          ),
        )

        if (checkPerCopy) {
          goodInputs shouldBe Seq(
            parentInput -> ViewPosition.root,
            badChildInput -> parentInput.viewTree.viewPosition,
            goodChildInput -> ViewPosition.root,
          )
          wrongRecipients shouldBe empty
        } else {
          goodInputs shouldBe kept(badChildInput, goodChildInput)
          wrongRecipients.loneElement shouldBe WrongRecipients(parentInput.viewTree)
        }
      }
    }

    "a view has an extra recipient" must {
      "alarm and process the view" in {
        val input = mkInput1(Seq(party1), NonEmpty(Seq, participant1, participant2))
        val viewPosition = input.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(requestId, Seq(input), snapshot, None)
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $viewPosition has extra recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $viewPosition. Continue processing...""",
          ),
        )

        goodInputs.loneElement shouldBe (input -> ViewPosition.root)
        wrongRecipients shouldBe empty
      }

      "not warn if that is due to a topology change" in {
        val input = mkInput1(Seq(party1), NonEmpty(Seq, participant1, participant2))

        val submissionSnapshot: TopologySnapshot =
          TestingTopology
            .from(topology =
              Map(
                inactive -> Map.empty,
                party1 -> Map(
                  participant1 -> ParticipantPermission.Submission,
                  participant2 -> ParticipantPermission.Submission,
                ),
                party2 -> Map(participant2 -> ParticipantPermission.Submission),
              )
            )
            .build(loggerFactory)
            .topologySnapshot()

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(input),
              snapshot,
              Some(submissionSnapshot),
            )
            .futureValueUS
            // No assertion to explicitly check that no warning is emitted
        )

        goodInputs.loneElement shouldBe (input -> ViewPosition.root)
        wrongRecipients shouldBe empty
      }
    }

    "a parent view has an extra recipient" must {
      "alarm and process the view" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput2(
          Seq(party1),
          mkRecipients(
            Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant1, participant2))
          ),
          viewDepth = 2,
        )

        val parentViewPosition = parentInput.viewTree.viewPosition.position
        val childViewPosition = childInput.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $childViewPosition has extra recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $parentViewPosition. Continue processing...""",
          ),
        )

        goodInputs shouldBe kept(parentInput, childInput)
        wrongRecipients shouldBe empty
      }

      // This cannot be due to a topology change, because it would affect all views
    }

    "the recipients have an extra group" must {
      "discard the group" in {
        val recipients =
          mkRecipients(Seq(NonEmpty(Set, participant1), NonEmpty(Set, participant2)))
        val input = mkInput2(
          Seq(party1),
          recipients,
          viewDepth = 0,
        )
        val viewPosition = input.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(requestId, Seq(input), snapshot, None)
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe
              s"""Received a request with id $requestId where the view at $viewPosition has too many levels of recipients. Continue processing...\n$recipients""",
          ),
        )

        goodInputs.loneElement shouldBe (input -> ViewPosition.root)
        wrongRecipients shouldBe empty
      }
    }

    "the recipients for a parent view are missing" must {
      "discard the parent view or restrict the copy of the child view" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 1)
        val childInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 2)

        val parentViewPosition = parentInput.viewTree.viewPosition.position
        val childViewPosition = childInput.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe s"""Received a request with id $requestId where the view at $childViewPosition has no recipients group for $parentViewPosition. ${discarding(
                mainViewPosition = childViewPosition,
                viewPosition = parentViewPosition,
              )}""",
          ),
        )

        if (checkPerCopy) {
          // The parent stays valid, and the child copy is only valid below the parent.
          goodInputs shouldBe Seq(
            parentInput -> ViewPosition.root,
            childInput -> parentInput.viewTree.viewPosition,
          )
          wrongRecipients shouldBe empty
        } else {
          // The parent is discarded, and the child is kept.
          goodInputs shouldBe kept(childInput)
          wrongRecipients.loneElement shouldBe WrongRecipients(parentInput.viewTree)
        }
      }
    }

    "the view corresponding to a recipients group is missing" must {
      "discard all ancestors of the missing view or restrict the copy" in {
        val parentInput = mkInput1(Seq(party1), NonEmpty(Seq, participant1), viewDepth = 0)
        val childInput = mkInput2(
          Seq(party1),
          mkRecipients(
            Seq(
              NonEmpty(Set, participant1),
              NonEmpty(Set, participant1),
              NonEmpty(Set, participant1),
            )
          ),
          viewDepth = 2,
        )
        val missingViewPosition = mkViewPosition(1).position
        val childViewPosition = childInput.viewTree.viewPosition.position

        val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
          validator
            .retainInputsWithValidRecipients(
              requestId,
              Seq(parentInput, childInput),
              snapshot,
              None,
            )
            .futureValueUS,
          _.shouldBeCantonError(
            SyncServiceAlarm,
            _ shouldBe (
              (if (checkPerCopy)
                 s"""Received a request with id $requestId where the view at $childViewPosition has a recipients group for the missing view at $missingViewPosition. """
               else
                 s"""Received a request with id $requestId where the view at $missingViewPosition is missing. """) +
                s"""${discarding(
                    mainViewPosition = childViewPosition,
                    viewPosition = missingViewPosition,
                  )}"""
            ),
          ),
        )

        // The recipients group is for the missing view at depth 1, not for the parent at depth 0.
        if (checkPerCopy) {
          goodInputs shouldBe Seq(
            parentInput -> ViewPosition.root,
            childInput -> mkViewPosition(1),
          )
          wrongRecipients shouldBe empty
        } else {
          goodInputs shouldBe kept(childInput)
          wrongRecipients.loneElement shouldBe WrongRecipients(parentInput.viewTree)
        }
      }
    }

    "a recipients tree has a non-linear structure" when {
      "there are problems on all paths" must {
        "discard all views or restrict the copy of the child view" in {
          val parentInput =
            mkInput1(
              Seq(party1, party2),
              NonEmpty(Seq, participant1, participant2),
              viewDepth = 1,
            )

          val childRecipients =
            Recipients(
              NonEmpty(
                Seq,
                RecipientsTree(
                  mkGroup(participant1),
                  Seq(
                    RecipientsTree(mkGroup(participant1), Seq.empty),
                    RecipientsTree(
                      mkGroup(participant1, participant2),
                      Seq.empty,
                    ),
                  ),
                ),
              )
            )
          val childInput = mkInput2(Seq(party1, party2), childRecipients, viewDepth = 2)

          val parentViewPosition = parentInput.viewTree.viewPosition.position
          val childViewPosition = childInput.viewTree.viewPosition.position

          val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
            validator
              .retainInputsWithValidRecipients(
                requestId,
                Seq(parentInput, childInput),
                snapshot,
                None,
              )
              .futureValueUS,
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ should startWith(
                s"""Received a request with id $requestId where the view at $childViewPosition has a non-linear recipients tree. Processing all paths of the tree.
                   |Recipients""".stripMargin
              ),
            ),
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ shouldBe s"""Received a request with id $requestId where the view at $childViewPosition has missing recipients Set(MemberRecipient(PAR::participant2::default)) for the view at $parentViewPosition. ${discarding(
                  mainViewPosition = childViewPosition,
                  viewPosition = parentViewPosition,
                )}""",
            ),
          )

          if (checkPerCopy) {
            // The parent stays valid, and the child copy is only valid below the parent.
            goodInputs shouldBe Seq(
              parentInput -> ViewPosition.root,
              childInput -> parentInput.viewTree.viewPosition,
            )
            wrongRecipients shouldBe empty
          } else {
            // The parent is discarded, and the child is kept.
            goodInputs shouldBe kept(childInput)
            wrongRecipients.loneElement shouldBe WrongRecipients(parentInput.viewTree)
          }
        }
      }

      "there is a path without problems" must {
        "process all views" in {
          val parentInput =
            mkInput1(
              Seq(party1, party2),
              NonEmpty(Seq, participant1, participant2),
              viewDepth = 1,
            )

          val childRecipients =
            Recipients(
              NonEmpty(
                Seq,
                RecipientsTree(
                  mkGroup(participant1, participant2),
                  Seq(
                    RecipientsTree(mkGroup(participant1), Seq.empty),
                    RecipientsTree(
                      mkGroup(participant1, participant2),
                      Seq.empty,
                    ),
                  ),
                ),
              )
            )
          val childInput = mkInput2(Seq(party1, party2), childRecipients, viewDepth = 2)

          val childViewPosition = childInput.viewTree.viewPosition.position

          val (wrongRecipients, goodInputs) = loggerFactory.assertLogs(
            validator
              .retainInputsWithValidRecipients(
                requestId,
                Seq(parentInput, childInput),
                snapshot,
                None,
              )
              .futureValueUS,
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ should startWith(
                s"""Received a request with id $requestId where the view at $childViewPosition has a non-linear recipients tree. Processing all paths of the tree.
                   |Recipients""".stripMargin
              ),
            ),
          )

          goodInputs shouldBe kept(parentInput, childInput)
          wrongRecipients shouldBe empty
        }
      }
    }
  }
}
