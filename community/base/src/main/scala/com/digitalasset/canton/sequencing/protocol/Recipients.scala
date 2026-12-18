// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.protocol

import cats.Eq
import cats.syntax.reducible.*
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
import com.digitalasset.canton.validation.{ProtoValidation, ValidationParam}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.nonempty.NonEmpty

/** Recipients of a batch. Uses a list of
  * [[com.digitalasset.canton.sequencing.protocol.RecipientsTree]]s that define the members
  * receiving a batch, and which members see which other recipients.
  */
final case class Recipients(trees: NonEmpty[Seq[RecipientsTree]])
    extends PrettyPrintingFromCompanion {

  lazy val allRecipients: NonEmpty[Set[Recipient]] = trees
    .flatMap(t => t.allRecipients)
    .toSet

  def allPaths: NonEmpty[Seq[NonEmpty[Seq[NonEmpty[Set[Recipient]]]]]] = trees.flatMap(_.allPaths)

  def forMember(
      member: Member,
      groupRecipients: Set[GroupRecipient],
  ): Option[Recipients] = {
    val ts = trees.forgetNE.flatMap(t => t.forMember(member, groupRecipients))
    val optTs = NonEmpty.from(ts)
    optTs.map(Recipients(_))
  }

  def toProtoV30: v30.Recipients = {
    val protoTrees = trees.map(_.toProtoV30)
    new v30.Recipients(protoTrees.toList)
  }

  override def prettyCompanion: PrettyPrintingCompanion[Recipients] = Recipients

  def asSingleGroup: Option[NonEmpty[Set[Recipient]]] =
    trees match {
      case Seq(RecipientsTree(group, Seq())) =>
        NonEmpty.from(group)
      case _ => None
    }

  /** Recipients that appear at the leaf of the BCC tree. For example, the informees of a view are
    * leaf members of the view message.
    */
  lazy val leafRecipients: NonEmpty[Set[Recipient]] =
    trees.toNEF.reduceLeftTo(_.leafRecipients)(_ ++ _.leafRecipients)

  def isLeafRecipient(recipient: Recipient): Boolean = trees.exists(_.isLeafRecipient(recipient))
}

object Recipients extends PrettyPrintingCompanion[Recipients] {
  implicit val eqRecipients: Eq[Recipients] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[Recipients] =
    prettyOfClass(param("Recipient trees", _.trees.toList))

  def fromProtoV30(
      pvv: ProtocolVersionValidation,
      synchronizerLimits: SynchronizerLimits,
      proto: v30.Recipients,
  ): ParsingResult[Recipients] = {
    val maxRecipientsTrees = synchronizerLimits.transactionProtocolLimits.maxRecipientsTrees
    val maxRecipientsPerEnvelope =
      synchronizerLimits.transactionProtocolLimits.maxRecipientsPerEnvelope

    for {
      trees <- ProtoValidation
        .validateLengthThen(
          proto.recipientsTree,
          "recipients_tree",
          pvv,
          ValidationParam(ProtocolVersion.minimum -> maxRecipientsTrees),
        )((element, _) => RecipientsTree.fromProtoV30(pvv, synchronizerLimits, element))
      recipientsNonEmpty <- NonEmpty
        .from(trees)
        .toRight(
          ProtoDeserializationError.ValueConversionError(
            "RecipientsTree.recipients",
            s"RecipientsTree.recipients must be non-empty",
          )
        )
      recipients = Recipients(recipientsNonEmpty)
      _ <- ProtoValidation.validateCondition(
        pvv,
        ValidationParam(ProtocolVersion.v37 -> maxRecipientsPerEnvelope),
      )(
        max => recipients.allRecipients.sizeIs <= max.value,
        max =>
          InvariantViolation(
            "recipients",
            s"number of distinct recipients of a single envelope exceeds maximum of $max",
          ),
      )
    } yield recipients
  }

  /** Create a [[com.digitalasset.canton.sequencing.protocol.Recipients]] representing a group of
    * members that "see" each other.
    */
  def cc(first: Member, others: Member*): Recipients =
    Recipients(NonEmpty(Seq, RecipientsTree.leaf(NonEmpty(Set, first, others*))))

  def cc(recipient: Recipient, others: Recipient*): Recipients =
    Recipients(NonEmpty.mk(Seq, RecipientsTree(NonEmpty.mk(Set, recipient, others*), Seq.empty)))

  /** Create a [[com.digitalasset.canton.sequencing.protocol.Recipients]] representing independent
    * groups of members that do not "see" each other.
    */
  def groups(groups: NonEmpty[Seq[NonEmpty[Set[Member]]]]): Recipients =
    Recipients(groups.map(group => RecipientsTree.leaf(group)))

  /** Create a [[com.digitalasset.canton.sequencing.protocol.Recipients]] representing independent
    * groups of [[Recipient]] that do not "see" each other.
    */
  def recipientGroups(groups: NonEmpty[Seq[NonEmpty[Set[Recipient]]]]): Recipients =
    Recipients(groups.map(group => RecipientsTree.recipientsLeaf(group)))

  def ofSet[T <: Member](set: Set[T]): Option[Recipients] = {
    val members = set.toList
    NonEmpty.from(members).map(list => Recipients.cc(list.head1, list.tail1*))
  }

}
