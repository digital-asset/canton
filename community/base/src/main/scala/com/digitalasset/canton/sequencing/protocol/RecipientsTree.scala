// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.syntax.eq.*
import cats.syntax.reducible.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.ProtoDeserializationError.InvariantViolation
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.{SynchronizerLimits, v30}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.Member
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.nonempty.NonEmpty

/** A tree representation of the recipients for a batch. Each member receiving the batch should see
  * only subtrees of recipients from a node containing the member. If a member is present in a
  * subtree A and a sub-subtree of A then it should only see the top-level subtree A.
  */
final case class RecipientsTree(
    recipientGroup: NonEmpty[Set[Recipient]],
    children: Seq[RecipientsTree],
) extends PrettyPrintingFromCompanion {

  override def prettyCompanion: PrettyPrintingCompanion[RecipientsTree] = RecipientsTree

  lazy val allRecipients: NonEmpty[Set[Recipient]] = {
    val tail: Set[Recipient] = children.flatMap(t => t.allRecipients).toSet
    recipientGroup ++ tail
  }

  /** Computes the depth of the recipients tree, defined as the length of the longest path from this
    * node to a leaf node. A leaf node has depth 1 .
    */
  def depth: Int =
    1 + children.foldLeft(0)((maxDepth, child) => maxDepth.max(child.depth))

  def allPaths: NonEmpty[Seq[NonEmpty[Seq[NonEmpty[Set[Recipient]]]]]] =
    NonEmpty.from(children) match {
      case Some(childrenNE) =>
        childrenNE.flatMap { child =>
          child.allPaths.map(p => recipientGroup +: p)
        }
      case None => NonEmpty(Seq, NonEmpty(Seq, recipientGroup))
    }

  def forMember(
      member: Member,
      groupRecipients: Set[GroupRecipient],
  ): Seq[RecipientsTree] =
    if (
      recipientGroup
        .exists {
          case MemberRecipient(m) => member === m
          case g: GroupRecipient =>
            groupRecipients.contains(g)
        }
    ) {
      Seq(this)
    } else {
      children.flatMap(c => c.forMember(member, groupRecipients))
    }

  lazy val leafRecipients: NonEmpty[Set[Recipient]] = children match {
    case NonEmpty(cs) => cs.toNEF.reduceLeftTo(_.leafRecipients)(_ ++ _.leafRecipients)
    case _ => recipientGroup.map(m => m: Recipient)
  }

  def isLeafRecipient(recipient: Recipient): Boolean =
    if (children.isEmpty) recipientGroup.contains(recipient)
    else children.exists(_.isLeafRecipient(recipient))

  def toProtoV30: v30.RecipientsTree = {
    val recipientsP =
      recipientGroup.toSeq.map(_.toProtoPrimitive).sorted.map(_.toProtoUnvalidated)
    val childrenP = children.map(_.toProtoV30)
    new v30.RecipientsTree(recipientsP, childrenP)
  }
}

object RecipientsTree extends PrettyPrintingCompanion[RecipientsTree] {
  override protected val pretty: Pretty[RecipientsTree] =
    prettyOfClass(
      param("recipient group", _.recipientGroup.toList),
      paramIfNonEmpty("children", _.children),
    )

  def ofRecipients(
      recipientGroup: NonEmpty[Set[Recipient]],
      children: Seq[RecipientsTree],
  ): RecipientsTree = RecipientsTree(recipientGroup, children)

  def ofMembers(
      recipientGroup: NonEmpty[Set[Member]],
      children: Seq[RecipientsTree],
  ): RecipientsTree = RecipientsTree(recipientGroup.map(MemberRecipient.apply), children)

  def leaf(group: NonEmpty[Set[Member]]): RecipientsTree =
    RecipientsTree(group.map(MemberRecipient.apply), Seq.empty)

  def recipientsLeaf(group: NonEmpty[Set[Recipient]]): RecipientsTree =
    RecipientsTree(group, Seq.empty)

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      synchronizerLimits: SynchronizerLimits,
      treeProto: v30.RecipientsTree,
  ): ParsingResult[RecipientsTree] = {
    import synchronizerLimits.transactionProtocolLimits.{
      maxRecipientsTreeDepth,
      maxRecipientsPerRecipientsTreeLevel,
      maxChildrenPerRecipientsTreeLevel,
    }

    def go(treeProto: v30.RecipientsTree, currentDepth: Int): ParsingResult[RecipientsTree] =
      for {
        _ <- ProtoValidation.validateCondition(
          pvv,
          ValidationParam(ProtocolVersion.minimum -> maxRecipientsTreeDepth),
        )(
          maxDepth => currentDepth <= maxDepth.value,
          maxDepth => InvariantViolation("recipients_tree", s"depth exceeds maximum of $maxDepth"),
        )
        members <- ProtoValidation.validateThen(
          treeProto.recipients,
          "RecipientsTreeProto.recipients",
          pvv,
          ValidationParam(
            ProtocolVersion.minimum -> maxRecipientsPerRecipientsTreeLevel
          ),
        )(Recipient.fromProtoPrimitive)
        recipientsNonEmpty <- NonEmpty
          .from(members)
          .toRight(
            ProtoDeserializationError.ValueConversionError(
              "RecipientsTree.recipients",
              s"RecipientsTree.recipients must be non-empty",
            )
          )
        childTrees <- ProtoValidation
          .validateLength(
            treeProto.children,
            "children",
            pvv,
            ValidationParam(
              ProtocolVersion.minimum -> maxChildrenPerRecipientsTreeLevel
            ),
          )
          .flatMap(_.toList.traverse(go(_, currentDepth + 1)))
      } yield RecipientsTree(
        recipientsNonEmpty.toSet,
        childTrees,
      )

    go(treeProto, currentDepth = 1)
  }

}
