// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.data.EitherT
import cats.syntax.foldable.*
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.sequencing.protocol.{
  MemberRecipient,
  Recipient,
  Recipients,
  RecipientsTree,
}
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.PartyTopologySnapshotClient
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}

import scala.concurrent.ExecutionContext

/** Encodes the hierarchy of the witnesses of a view.
  *
  * By convention, the order is: the view's informees are at the head of the list, then the parent's
  * views informees, then the grandparent's, etc.
  */
final case class Witnesses(unwrap: NonEmpty[Seq[Set[LfPartyId]]]) {
  import Witnesses.*

  def prepend(informees: Set[LfPartyId]): Witnesses = Witnesses(informees +: unwrap)

  /** Derive a recipient tree that mirrors the given hierarchy of witnesses. */
  def toRecipients(
      topology: PartyTopologySnapshotClient
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, InvalidWitnesses, Recipients] =
    for {
      participantsOfParties <- EitherT
        .right[InvalidWitnesses](topology.activeParticipantsOfParties(flatten.toSeq))
      recipients <- EitherT.fromEither[FutureUnlessShutdown](
        toRecipients(participantsOfParties)
      )
    } yield recipients

  /** Like the variant with a topology snapshot, but derives the recipient tree from a lookup result
    * that has already been loaded for (at least) all parties in [[flatten]]. Lets callers with many
    * witnesses load the participants of all parties in a single lookup.
    */
  def toRecipients(
      participantsOfParties: Map[LfPartyId, Set[ParticipantId]]
  ): Either[InvalidWitnesses, Recipients] =
    for {
      recipientsList <- unwrap.forgetNE.foldLeftM(Seq.empty[RecipientsTree]) {
        (children, informees) =>
          val informeeParticipants = informees.iterator.flatMap { party =>
            participantsOfParties.get(party).map(party -> _)
          }.toMap
          val informeesWithNoActiveParticipants =
            informeeParticipants.collect {
              case (party, participants) if participants.isEmpty => party
            }
          for {
            _ <- Either.cond(
              informeesWithNoActiveParticipants.isEmpty,
              (),
              InvalidWitnesses(
                s"Found no active participants for informees: $informeesWithNoActiveParticipants"
              ),
            )
            recipients = informeeParticipants.toList.flatMap { case (_, participants) =>
              participants.map[Recipient](MemberRecipient.apply)
            }.toSet

            informeeRecipientSet <- NonEmpty
              .from(recipients)
              .toRight(InvalidWitnesses(s"Empty set of witnesses given"))
          } yield Seq(
            RecipientsTree(informeeRecipientSet, children)
          )
      }
      // recipientsList is non-empty, because unwrap is.
      recipients = Recipients(NonEmptyUtil.fromUnsafe(recipientsList))
    } yield recipients

  def flatten: Set[LfPartyId] = unwrap.foldLeft(Set.empty[LfPartyId])(_ union _)

}

case object Witnesses {
  final case class InvalidWitnesses(message: String) extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[InvalidWitnesses] = InvalidWitnesses
  }

  object InvalidWitnesses extends PrettyPrintingCompanion[InvalidWitnesses] {
    override protected val pretty: Pretty[InvalidWitnesses] = prettyOfClass(
      unnamedParam(_.message.unquoted)
    )
  }
}
