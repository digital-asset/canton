// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.validation

import cats.data.OptionT
import cats.syntax.functorFilter.*
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.data.ViewPosition.MerklePathElement
import com.digitalasset.canton.data.{ViewPosition, ViewTree}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.protocol.ProtocolProcessor.{
  WrongRecipients,
  WrongRecipientsBase,
}
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.RequestId
import com.digitalasset.canton.sequencing.protocol.{MemberRecipient, Recipient, Recipients}
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.PartyTopologySnapshotClient
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ErrorUtil
import com.digitalasset.canton.util.collection.IterableUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmpty

import scala.collection.mutable
import scala.concurrent.ExecutionContext

class RecipientsValidator[I](
    viewOfInput: I => ViewTree,
    recipientsOfInput: I => Recipients,
    protocolVersion: ProtocolVersion,
    protected override val loggerFactory: NamedLoggerFactory,
)(implicit
    executionContext: ExecutionContext
) extends NamedLogging {

  import RecipientsValidator.*

  /** From PV`transparency`+, several envelopes may carry copies of the same view with different
    * recipients, so each copy is checked on its own.
    */
  private val checkPerCopy: Boolean =
    protocolVersion >= ProtocolVersion.transparencyAndCiphertextId

  /** Checks the recipients of all inputs and discards inputs corresponding to views with invalid
    * recipients. Also reports a security alert on invalid recipients.
    *
    * Effectively, the method tries to establish consensus on whether the recipients of an input are
    * valid, and if consensus cannot be established, then the input is discarded. So an input may
    * even be discarded, if its recipients are valid (but not every recipient knows about this).
    *
    * From PV`transparency`+, each input (i.e., each copy of a view, as several envelopes may carry
    * the same view with different recipients) is checked on its own. An input for a view v will be
    * kept iff:
    *
    *   1. Every informee of v and of every descendant of v is hosted by an active participant. If
    *      transparency checks are enabled, the view decrypter already discards views violating
    *      this, so the condition is redundant. We keep it for synchronizers without transparency
    *      checks. TODO(#38137): Remove this condition if transparency checks are enabled.
    *   1. There is a path rp through the recipients tree of the input (ordered leaf to root) such
    *      that for v and every ancestor v2 of v at distance d from v, every informee participant of
    *      v2 is declared at element d+1 in rp.
    *
    * If Condition 2 fails on every path, then for each path let its bad position be the bottom-most
    * position where it fails, and let a be the top-most (i.e., shortest) of these. The path
    * achieving it may not be unique, but a is: all candidates lie on the path from v to the root,
    * and are thus determined by their length. If a is the position of v itself, the input is
    * discarded. Otherwise, a is a strict ancestor of v and the input is kept, but tagged with a: it
    * may only be used to rebuild views strictly below.
    *
    * Before PV`transparency`, a view v will be kept iff there is a path rp through the recipients
    * tree (ordered leaf to root) such that the following conditions hold:
    *
    *   1. Every informee of the view is hosted by an active participant.
    *   1. Every informee participant of the view v is declared as a recipient of v in the first
    *      element of rp.
    *   1. For every descendant v2 of v and every informee participant p of v, the participant p is
    *      declared as recipient of v2. Thereby, if v2 and v have distance d, then participant p
    *      needs to be declared at element d+1 in rp.
    *   1. Every descendant of v also meets Conditions 1-3 with the same path rp.
    *
    * Why does this give us transparency? If an informee participant p1 keeps a view v, then:
    *   - Every informee of the view v is hosted by an active participant.
    *   - Every informee participant of v has received v.
    *   - Every informee participant of v has received every descendant of v.
    *   - Every informee participant of v can evaluate the above conditions 1-4 for v and will
    *     conclude that v should be kept.
    *
    * As for all other validations, the recipients validation is performed using the topology
    * effective at the sequencing time of the request. The submitter, however, creates the request
    * using the latest topology available locally. Therefore, it is possible that a change in
    * topology between submission and sequencing time results in errors detected by the recipients
    * validator: for example, a party can be newly or no longer hosted on a participant, thereby
    * affecting the recipients. These situations are quite common on a busy network with concurrent
    * changes, and logging them at a high severity is overkill and possibly confusing. Therefore, if
    * the errors detected can possibly be attributed to a change in the topology, we perform the
    * check again using the topology at submission time. If no error occurs then, the original
    * errors are logged at a lower severity. Note that the *outcome* of the validation is itself not
    * affected: in other words, the request will still be rejected. The only change is the severity
    * of the logs.
    *
    * @return
    *   errors for the incorrect recipients and the retained inputs. Each retained input comes with
    *   the position strictly below which it may be used
    *   ([[com.digitalasset.canton.data.ViewPosition.root]] if valid everywhere).
    * @throws java.lang.IllegalArgumentException
    *   if the views corresponding to inputs have different root hashes
    */
  def retainInputsWithValidRecipients(
      requestId: RequestId,
      inputs: Seq[I],
      sequencingSnapshot: PartyTopologySnapshotClient,
      submissionSnapshotO: Option[PartyTopologySnapshotClient],
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[(Seq[WrongRecipientsBase], Seq[(I, ViewPosition)])] = {
    def handleAsMalicious(
        errors: RecipientsValidatorErrors,
        wrongRecipients: Seq[WrongRecipients],
    ): Seq[WrongRecipientsBase] = {
      errors.alarm()
      wrongRecipients
    }

    def handleAsNonMalicious(
        errors: RecipientsValidatorErrors,
        wrongRecipients: Seq[WrongRecipients],
    ): Seq[WrongRecipientsBase] = {
      errors.logDueToTopologyChange()

      // Tag the malformed payloads as due to a topology change
      wrongRecipients.map(_.dueToTopologyChange)
    }

    for {
      resultsWithSequencingSnapshot <- retainInputsWithValidRecipientsInternal(
        requestId,
        inputs,
        sequencingSnapshot,
      )
      (wrongRecipients, goodInputs, errors) = resultsWithSequencingSnapshot

      actualWrongRecipients <- {
        if (errors.isEmpty) {
          // The recipients check reported no error, wrongRecipients is Seq.empty.
          FutureUnlessShutdown.pure(wrongRecipients)
        } else if (errors.mayBeDueToTopologyChange) {
          // The recipients check reported only errors that may be due to a topology change.

          (for {
            submissionSnapshot <- OptionT.fromOption[FutureUnlessShutdown](submissionSnapshotO)

            // Perform the recipients check using the topology at submission time.
            resultWithSubmissionSnapshot <- OptionT.liftF(
              retainInputsWithValidRecipientsInternal(
                requestId,
                inputs,
                submissionSnapshot,
              )
            )
            (_, _, errorsWithSubmissionSnapshot) = resultWithSubmissionSnapshot
          } yield
            if (errorsWithSubmissionSnapshot.isEmpty) {
              // The recipients are correct when checked with the topology at submission time.
              // Consider the request as non-malicious.
              handleAsNonMalicious(errors, wrongRecipients)
            } else {
              // We still have errors. Consider the request as malicious.
              handleAsMalicious(errors, wrongRecipients)
            }).getOrElse {
            // The submission snapshot is too old. Consider the request as malicious.
            handleAsMalicious(errors, wrongRecipients)
          }
        } else {
          // At least some of the reported errors are not due to a topology change.
          // Consider the request as malicious.
          FutureUnlessShutdown.pure(handleAsMalicious(errors, wrongRecipients))
        }
      }
    } yield {
      (actualWrongRecipients, goodInputs)
    }
  }

  private def retainInputsWithValidRecipientsInternal(
      requestId: RequestId,
      inputs: Seq[I],
      snapshot: PartyTopologySnapshotClient,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[
    (Seq[WrongRecipients], Seq[(I, ViewPosition)], RecipientsValidatorErrors)
  ] = {

    // Used to accumulate all the errors to report later.
    // Each error also has an associated flag indicating whether it may be due to a topology change.
    val errorBuilder = Seq.newBuilder[Error]

    val rootHashes = inputs.map(viewOfInput(_).rootHash).distinct
    ErrorUtil.requireArgument(
      rootHashes.sizeCompare(1) <= 0,
      s"Views with different root hashes are not supported: $rootHashes",
    )

    for {
      informeeParticipantsOfPositionAndParty <-
        computeInformeeParticipantsOfPositionAndParty(inputs, snapshot)
    } yield {
      val context = Context(requestId, informeeParticipantsOfPositionAndParty)

      // Check Condition 1, i.e., detect views with an informee without an active participant.
      val inactivePartyPositions = computeInactivePartyPositions(context)
      inactivePartyPositions.foreach(p =>
        errorBuilder += Error(p.error, p.mayBeDueToTopologyChange)
      )

      // Inactive parties are a property of the view itself, not of the envelope it arrived in, so
      // such views are dropped together with their ancestors, for all copies, regardless of their
      // recipients. So we do not check their recipients.
      val inactiveViewPositions = inactivePartyPositions.map(_.viewPosition)
      val (inactiveInputs, activeInputs) =
        inputs.partition(hasBadPositionAtOrBelow(_, inactiveViewPositions))

      // Check the recipients conditions: Condition 2 from PV`transparency`+,
      // Conditions 2 and 3 before.
      val inputsWithInvalidRecipients = activeInputs.map(input =>
        input -> checkRecipientsTree(
          context,
          viewOfInput(input).viewPosition,
          recipientsOfInput(input),
          errorBuilder,
        )
      )
      inputsWithInvalidRecipients.foreach { case (_, invalidRecipientsO) =>
        invalidRecipientsO.foreach(p => errorBuilder += Error(p.error, p.mayBeDueToTopologyChange))
      }

      val (wrongRecipients, goodInputs) =
        if (checkPerCopy) partitionPerCopy(inputsWithInvalidRecipients)
        else partitionShared(inputsWithInvalidRecipients)

      val errorsToReport = new RecipientsValidatorErrors(errorBuilder.result())

      (
        inactiveInputs.map(i => WrongRecipients(viewOfInput(i))) ++ wrongRecipients,
        goodInputs,
        errorsToReport,
      )
    }
  }

  /** Before PV`transparency`: a view with wrong recipients is dropped together with all its
    * ancestors, for all copies.
    */
  private def partitionShared(
      inputsWithInvalidRecipients: Seq[(I, Option[BadViewPosition])]
  ): (Seq[WrongRecipients], Seq[(I, ViewPosition)]) = {
    val badViewPositions = inputsWithInvalidRecipients.flatMap { case (_, invalidRecipientsO) =>
      invalidRecipientsO.map(_.viewPosition)
    }
    inputsWithInvalidRecipients.partitionMap[WrongRecipients, (I, ViewPosition)] {
      case (input, _) =>
        Either.cond(
          !hasBadPositionAtOrBelow(input, badViewPositions),
          input -> ViewPosition.root,
          WrongRecipients(viewOfInput(input)),
        )
    }
  }

  /** From PV`transparency`+: wrong recipients affect only this copy. If the bad position is the
    * view itself, the copy is dropped; if it is a strict ancestor, the copy is kept but valid only
    * strictly below it.
    */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def partitionPerCopy(
      inputsWithInvalidRecipients: Seq[(I, Option[BadViewPosition])]
  ): (Seq[WrongRecipients], Seq[(I, ViewPosition)]) =
    inputsWithInvalidRecipients.partitionMap[WrongRecipients, (I, ViewPosition)] {
      case (input, invalidRecipientsO) =>
        val viewTree = viewOfInput(input)
        invalidRecipientsO.map(_.viewPosition) match {
          case None => Right(input -> ViewPosition.root)
          case Some(badPosition) if badPosition == viewTree.viewPosition =>
            Left(WrongRecipients(viewTree))
          case Some(ancestorPosition) => Right(input -> ancestorPosition)
        }
    }

  private def hasBadPositionAtOrBelow(input: I, badViewPositions: Seq[ViewPosition]): Boolean =
    badViewPositions.exists(ViewPosition.isDescendant(_, viewOfInput(input).viewPosition))

  private class RecipientsValidatorErrors(private val errors: Seq[Error]) {
    lazy val isEmpty: Boolean = errors.isEmpty

    lazy val mayBeDueToTopologyChange: Boolean = errors.forall(_.mayBeDueToTopologyChange)

    def alarm()(implicit traceContext: TraceContext): Unit = errors.foreach {
      case Error(error, _) =>
        SyncServiceAlarm.Warn(error).report()
    }

    def logDueToTopologyChange()(implicit traceContext: TraceContext): Unit = errors.foreach {
      case Error(error, _) =>
        logger.info(
          error +
            """ This error is due to a change of topology state between the declared topology timestamp used
              | for submission and the sequencing time of the request.""".stripMargin
        )
    }
  }

  /** Yields the informeeParticipants of views, grouped by view position and party. Filters out
    * (with a security alert) any view that has an informee that is not hosted by an active
    * participant.
    */
  private def computeInformeeParticipantsOfPositionAndParty(
      inputs: Seq[I],
      snapshot: PartyTopologySnapshotClient,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Map[List[MerklePathElement], Map[LfPartyId, Set[ParticipantId]]]] = {
    val views = inputs.map(viewOfInput)
    // One lookup for the informees of all views, instead of one lookup per view.
    snapshot
      .activeParticipantsOfParties(views.flatMap(_.informees).distinct)
      .map { participantsOfParties =>
        views.map { view =>
          view.viewPosition.position -> view.informees.flatMap { party =>
            participantsOfParties.get(party).map(party -> _)
          }.toMap
        }
          // It is ok to remove duplicates, as the informees of a view depend only on view.viewPosition.
          // Here, we make use of the assumption that all views have the same root hash.
          .toMap
      }
  }

  /** Yields the positions of those views that have an informee without an active participant.
    */
  private def computeInactivePartyPositions(context: Context): Seq[BadViewPosition] = {
    val Context(requestId, informeeParticipantsOfPositionAndParty) = context

    informeeParticipantsOfPositionAndParty.toSeq.mapFilter {
      case (viewPositionSeq, informeeParticipantsOfParty) =>
        val viewPosition = ViewPosition(viewPositionSeq)

        val inactiveParties =
          informeeParticipantsOfParty.collect {
            case (party, participants) if participants.isEmpty => party
          }.toSet

        Option.when(inactiveParties.nonEmpty) {
          val error =
            s"Received a request with id $requestId where the view at $viewPosition has " +
              s"informees without an active participant: $inactiveParties. " +
              s"Discarding $viewPosition..."

          // This may be due to a topology change, e.g. if all party-to-participant mappings for an informee
          // are removed, or if a participant is disabled
          BadViewPosition(viewPosition, error, mayBeDueToTopologyChange = true)
        }
    }
  }

  /** Yields the closest (i.e. bottom-most) ancestor of a view (if any) with incorrect recipients in
    * `recipients`. Also reports a security alert on any detected violation of transparency or
    * privacy.
    *
    * A view needs to be discarded if and only if it has incorrect recipients on all paths in
    * `recipients`. Conversely, if a view has correct recipients on a single path in `recipients`,
    * it should be kept.
    *
    * @param context
    *   precomputed information
    * @param mainViewPosition
    *   the method will validate this view position as well as all ancestor positions
    * @param recipients
    *   the declared recipients for the view at mainViewPosition
    * @return
    *   the position with incorrect recipients (if any)
    */
  private def checkRecipientsTree(
      context: Context,
      mainViewPosition: ViewPosition,
      recipients: Recipients,
      errorBuilder: mutable.Builder[Error, Seq[Error]],
  )(implicit
      traceContext: TraceContext
  ): Option[BadViewPosition] = {

    val allRecipientPathsViewToRoot = recipients.allPaths.map(_.reverse)

    if (allRecipientPathsViewToRoot.sizeCompare(1) > 0) {
      errorBuilder += Error(
        s"Received a request with id ${context.requestId} where the view at ${mainViewPosition.position} has a non-linear recipients tree. " +
          s"Processing all paths of the tree.\n$recipients",
        mayBeDueToTopologyChange = false,
      )
    }

    val badViewPositions = allRecipientPathsViewToRoot.map(
      checkRecipientsPath(context, recipients, mainViewPosition.position, _, errorBuilder)
    )

    val res = badViewPositions.minBy1 {
      case Some(BadViewPosition(viewPosition, _, _)) => viewPosition.position.size
      case None => 0
    }

    res
  }

  /** Yields the closest (i.e. bottom-most) ancestor of a view (if any) with incorrect recipients in
    * `recipientsPathViewToRoot`. Also reports a security alert on any detected violation of
    * privacy.
    *
    * @param context
    *   precomputed information
    * @param mainRecipients
    *   used for error messages only
    * @param mainViewPosition
    *   the method will validate this view position as well as all ancestor positions
    * @param recipientsPathViewToRoot
    *   the declared recipients of the view at `mainViewPosition` ordered view to root; so the order
    *   is the same as in the elements of `mainViewPosition`.
    * @return
    *   the position with incorrect recipients (if any) together with the corresponding reason (as
    *   security alert)
    */
  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  private def checkRecipientsPath(
      context: Context,
      mainRecipients: Recipients,
      mainViewPosition: List[MerklePathElement],
      recipientsPathViewToRoot: NonEmpty[Seq[NonEmpty[Set[Recipient]]]],
      errorBuilder: mutable.Builder[Error, Seq[Error]],
  )(implicit traceContext: TraceContext): Option[BadViewPosition] = {
    val Context(requestId, informeeParticipantsOfPositionAndParty) =
      context

    def discarding(viewPosition: List[MerklePathElement]): String =
      if (!checkPerCopy) s"Discarding $viewPosition with all ancestors..."
      else if (viewPosition == mainViewPosition)
        s"Discarding this copy of the view at $mainViewPosition..."
      else
        s"Using this copy of the view at $mainViewPosition only below $viewPosition..."

    IterableUtil
      .zipAllOption(
        recipientsPathViewToRoot,
        mainViewPosition.tails.iterator.to(Iterable): Iterable[List[MerklePathElement]],
      )
      .view // lazy evaluation, so computation stops after the first match
      .map {
        case (None, None) =>
          ErrorUtil.invalidState("zipAll has inserted the default element on both sides.")

        case (Some(_recipientGroup), None) =>
          // recipientsPathViewToRoot is too long. This is not a problem for transparency, but it can be a problem for privacy.
          errorBuilder += Error(
            s"Received a request with id $requestId where the view at $mainViewPosition has too many levels of recipients. Continue processing...\n$mainRecipients",
            mayBeDueToTopologyChange = false,
          )

          None

        case (None, Some(viewPosition)) =>
          if (informeeParticipantsOfPositionAndParty.contains(viewPosition)) {
            // If we receive a view, we also need to receive corresponding recipient groups for the view and all descendants.
            // This is not the case here, so we need to discard the view at viewPosition (or this copy).

            val error =
              s"Received a request with id $requestId where the view at $mainViewPosition has " +
                s"no recipients group for $viewPosition. " + discarding(viewPosition)

            Some(
              BadViewPosition(ViewPosition(viewPosition), error, mayBeDueToTopologyChange = false)
            )

          } else {
            // We have not received the view at viewPosition. So there is no point in discarding it.
            // If we should have received the view at viewPosition, the other honest recipients will discard it.
            None
          }

        case (Some(_), Some(viewPosition))
            if !informeeParticipantsOfPositionAndParty.contains(viewPosition) =>
          // Since there is a recipient group, either the current recipient group or
          // an ancestor thereof contains this participant as recipient. (Property guaranteed by the sequencer.)
          // Hence, we should have received the current view.
          // Alarm, as this is not the case.
          val error =
            if (checkPerCopy)
              s"Received a request with id $requestId where the view at $mainViewPosition has " +
                s"a recipients group for the missing view at $viewPosition. " +
                discarding(viewPosition)
            else
              s"Received a request with id $requestId where the view at $viewPosition is missing. " +
                discarding(viewPosition)

          Some(BadViewPosition(ViewPosition(viewPosition), error, mayBeDueToTopologyChange = false))

        case (Some(recipientGroup), Some(viewPosition)) =>
          // We have received a view and there is a recipient group.
          // The view at viewPosition should be kept if the recipient group contains all informee participants of the view.

          val informeeParticipantsOfParty =
            informeeParticipantsOfPositionAndParty(viewPosition)

          val informeeRecipients = informeeParticipantsOfParty.toList
            .flatMap { case (_party, participants) =>
              participants.map(MemberRecipient.apply)
            }
            .toSet[Recipient]

          val extraRecipients = recipientGroup -- informeeRecipients

          if (extraRecipients.nonEmpty) {
            errorBuilder += Error(
              s"Received a request with id $requestId where the view at $mainViewPosition has " +
                s"extra recipients $extraRecipients for the view at $viewPosition. " +
                s"Continue processing...",
              // This may be due to a topology change, e.g. if a party-to-participant mapping is removed for an informee
              mayBeDueToTopologyChange = true,
            )
          }

          val missingRecipients = informeeRecipients -- recipientGroup
          lazy val error =
            s"Received a request with id $requestId where the view at $mainViewPosition has " +
              s"missing recipients $missingRecipients for the view at $viewPosition. " +
              discarding(viewPosition)
          Option.when(missingRecipients.nonEmpty)(
            BadViewPosition(
              ViewPosition(viewPosition),
              error,
              // This may be due to a topology change, e.g. if a party-to-participant mapping is added for an informee
              mayBeDueToTopologyChange = true,
            )
          )
      }
      .collectFirst { case Some(result) => result }
  }
}

object RecipientsValidator {

  private final case class Context(
      requestId: RequestId,
      informeeParticipantsOfPositionAndParty: Map[
        List[MerklePathElement],
        Map[LfPartyId, Set[ParticipantId]],
      ],
  )

  private final case class BadViewPosition(
      viewPosition: ViewPosition,
      error: String,
      mayBeDueToTopologyChange: Boolean,
  )

  private final case class Error(
      error: String,
      mayBeDueToTopologyChange: Boolean,
  )

}
