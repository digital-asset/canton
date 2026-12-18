// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.mediator

import cats.Show.Shown
import cats.data.OptionT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.daml.metrics.api.MetricHandle.Meter
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.LfPartyId
import com.digitalasset.canton.config.BatchingConfig
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.data.{
  CantonTimestamp,
  Quorum,
  ViewConfirmationParameters,
  ViewPosition,
}
import com.digitalasset.canton.error.MediatorError
import com.digitalasset.canton.error.MediatorError.ParticipantEquivocation
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, PromiseUnlessShutdown}
import com.digitalasset.canton.logging.NamedLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.protocol.{RequestId, RootHash}
import com.digitalasset.canton.synchronizer.mediator.MediatorVerdict.MediatorApprove
import com.digitalasset.canton.synchronizer.mediator.ResponseAggregation.ConsortiumVotingState.VoteKind
import com.digitalasset.canton.synchronizer.mediator.ResponseAggregation.{
  ConsortiumVotingState,
  ViewState,
}
import com.digitalasset.canton.time.SynchronizerTimeTracker
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EitherUtil.*
import com.digitalasset.canton.util.ShowUtil.*
import com.digitalasset.canton.util.{ErrorUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.nonempty.NonEmptyUtil
import com.google.common.annotations.VisibleForTesting

import scala.collection.immutable.SortedSet
import scala.concurrent.ExecutionContext

/** Aggregates the responses for a request that the mediator has processed so far.
  *
  * @param state
  *   If the [[com.digitalasset.canton.protocol.messages.MediatorConfirmationRequest]] has been
  *   finalized, this will be a `Left` otherwise a `Right` which shows which transaction view hashes
  *   are not confirmed yet.
  * @param requestTraceContext
  *   We retain the original trace context from the initial transaction confirmation request for
  *   raising timeouts to help with debugging. this ideally would be the same trace context
  *   throughout all responses could not be in a distributed setup so this is not validated
  *   anywhere. Intentionally supplied in a separate parameter list to avoid being included in
  *   equality checks.
  */
final case class ResponseAggregation[VKEY](
    override val requestId: RequestId,
    override val request: MediatorConfirmationRequest,
    responseTimeout: CantonTimestamp,
    decisionTime: CantonTimestamp,
    override val version: CantonTimestamp,
    state: Either[MediatorVerdict, Map[VKEY, ViewState]],
    @VisibleForTesting
    finalizedPromise: PromiseUnlessShutdown[Unit],
    override val firstResponseReceived: Option[CantonTimestamp],
)(
    val requestTraceContext: TraceContext,
    val participantResponseDeadlineTick: Option[SynchronizerTimeTracker.TickRequest],
)(implicit val viewKeyOps: ViewKey[VKEY])
    extends ResponseAggregator
    with PrettyPrintingFromCompanion {

  override type VKey = VKEY

  override def isFinalized: Boolean = state.isLeft

  /** Future that completes when the response aggregation is completed and the sequencer counter
    * corresponding to the request can safely be marked as clean (does not need to be replayed
    * during crash recovery)
    */
  def finalizedFuture: FutureUnlessShutdown[Unit] = finalizedPromise.futureUS

  /** Fulfill the finalizedPromise, indicating the request has been fully processed such that its
    * associated sequencer counter can be marked clean.
    */
  def completeFinalizedPromise(): Unit =
    finalizedPromise.outcome_(())

  def asFinalized(protocolVersion: ProtocolVersion): Option[FinalizedResponse] =
    state.swap.toOption.map { verdict =>
      FinalizedResponse(
        requestId,
        request,
        version,
        verdict.toVerdict(protocolVersion),
        firstResponseReceived,
      )(requestTraceContext)
    }

  private def quorumsSatisfied(
      quorums: Seq[Quorum]
  ): Boolean =
    quorums.forall(_.threshold.unwrap === 0)

  private def quorumsCanBeSatisfied(
      quorums: Seq[Quorum]
  ): Boolean =
    quorums.forall(quorum =>
      quorum.threshold.unwrap <= quorum.confirmers.map { case (_, weight) => weight.unwrap }.sum
    )

  /** Record the additional confirmation response received. */
  override protected[synchronizer] def validateAndProgressInternal(
      responseTimestamp: CantonTimestamp,
      response: ConfirmationResponse,
      rootHash: RootHash,
      sender: ParticipantId,
      topologySnapshot: TopologySnapshot,
      batchingConfig: BatchingConfig,
      protocolVersion: ProtocolVersion,
  )(implicit
      loggingContext: NamedLoggingContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[Option[ResponseAggregation[VKEY]]] = {
    val ConfirmationResponse(
      _viewPositionO,
      localVerdict,
      confirmingParties,
    ) = response
    val viewKeyO = ViewKey[VKEY].keyOfResponse(response)

    (for {
      viewPositionsAndParties <- validateResponse(
        viewKeyO,
        rootHash,
        responseTimestamp,
        sender,
        localVerdict,
        topologySnapshot,
        confirmingParties,
        batchingConfig,
      )

      // This comes last so that the validation also runs for responses to finalized requests. Benefits:
      // - more exhaustive security alerts
      // - avoid race conditions in security tests
      statesOfViews <- OptionT.fromOption[FutureUnlessShutdown](state.leftMap { s => // move down
        loggingContext.info(
          s"Request ${requestId.unwrap} has already been finalized with verdict $s before response $responseTimestamp from $sender with $localVerdict for view $viewKeyO arrives"
        )
      }.toOption)
    } yield {
      val updatedState = MonadUtil.foldLeftM(statesOfViews, viewPositionsAndParties)(
        progressView(_, _, sender, localVerdict, protocolVersion)
      )
      copy(version = responseTimestamp, state = updatedState, responseReceived = true)
    }).value
  }

  private def progressView(
      statesOfViews: Map[VKEY, ViewState],
      viewKeyAndParties: (VKEY, Set[LfPartyId]),
      sender: ParticipantId,
      localVerdict: LocalVerdict,
      protocolVersion: ProtocolVersion,
  )(implicit
      loggingContext: NamedLoggingContext
  ): Either[MediatorVerdict, Map[VKEY, ViewState]] = {
    val keyName = ViewKey[VKEY].name
    val (viewKey, authorizedParties) = viewKeyAndParties
    val stateOfView = statesOfViews.getOrElse(
      viewKey,
      ErrorUtil.internalError(
        new IllegalArgumentException(
          s"The $keyName $viewKey is not covered by the request"
        )
      ),
    )
    val ViewState(consortiumVoting, quorumsState, rejections) = stateOfView
    val pendingConfirmingParties = ViewConfirmationParameters.confirmersIdsFromQuorums(quorumsState)
    val newlyResponded = pendingConfirmingParties.intersect(authorizedParties)

    loggingContext.debug(
      show"$requestId($keyName $viewKey): Received verdict $localVerdict for pending parties $newlyResponded by participant $sender. "
    )
    val alreadyResponded = authorizedParties -- newlyResponded
    // Because some of the responders might have had some other participant already confirmed on their behalf
    // we ignore those responders
    if (alreadyResponded.nonEmpty)
      loggingContext.debug(s"Ignored responses from $alreadyResponded")

    if (newlyResponded.isEmpty) {
      loggingContext.debug(
        s"Nothing to do upon response from $sender for $requestId($keyName $viewKey) because no new responders"
      )
      Either.Right[MediatorVerdict](statesOfViews)
    } else {

      // log if a participant has already responded with a different verdict for a party
      consortiumVoting.foreach { case (party, votingState) =>
        votingState.responsesOf(sender) match {
          case Some(voteKind) =>
            val errorMessage =
              s"$requestId($keyName $viewKey): Ignoring ${localVerdict.name} verdict for $sender because it has already responded for party $party with $voteKind verdict"
            if (ConsortiumVotingState.isContradictoryToPreviousVote(voteKind, localVerdict))
              ParticipantEquivocation.Detected(errorMessage, sender).report()
            else loggingContext.info(errorMessage)
          case None => ()
        }
      }

      val consortiumVotingUpdated: Map[LfPartyId, ResponseAggregation.ConsortiumVotingState] =
        newlyResponded.foldLeft(consortiumVoting) { (votes, confirmingParty) =>
          votes + (confirmingParty -> votes(confirmingParty).update(localVerdict, sender))
        }

      localVerdict match {
        case approve: LocalApprove =>
          val newlyRespondedFullVotes = newlyResponded.filter(consortiumVotingUpdated(_).isApproved)

          val stillPending = pendingConfirmingParties -- newlyRespondedFullVotes
          if (newlyRespondedFullVotes.isEmpty) {
            loggingContext.debug(
              show"$requestId($keyName $viewKey): Received ${approve.name} for $newlyResponded, but awaiting additional votes for consortiums for $stillPending"
            )
          } else {
            loggingContext.debug(
              show"$requestId($keyName $viewKey): Received ${approve.name} and reached consortium thresholds for parties: $newlyRespondedFullVotes"
            )
            if (stillPending.nonEmpty)
              loggingContext.debug(
                show"$requestId($keyName $viewKey): Awaiting approvals or additional votes for consortiums for $stillPending"
              )
          }

          val quorumUpdated = updateQuorumState(localVerdict, newlyRespondedFullVotes, quorumsState)

          val nextViewState = ViewState(
            consortiumVotingUpdated,
            quorumUpdated,
            rejections,
          )

          val nextStatesOfViews = statesOfViews + (viewKey -> nextViewState)
          Either.cond(
            nextStatesOfViews.values.exists(viewState => !quorumsSatisfied(viewState.quorumsState)),
            nextStatesOfViews,
            MediatorApprove,
          )

        case nonPositiveVerdict: NonPositiveLocalVerdict =>
          val newRejectionsFullVotes =
            // deduplicating the rejected parties is only available after PV38
            if (protocolVersion <= ProtocolVersion.v38)
              authorizedParties.filter(party => consortiumVotingUpdated(party).isRejected)
            else
              newlyResponded.filter(party => consortiumVotingUpdated(party).isRejected)
          val quorumUpdated = updateQuorumState(localVerdict, newRejectionsFullVotes, quorumsState)

          if (newRejectionsFullVotes.nonEmpty) {
            loggingContext.debug(
              show"$requestId($keyName $viewKey): Received a ${nonPositiveVerdict.name} for $newlyResponded and reached consortium thresholds for parties: $newRejectionsFullVotes"
            )

            // We currently keep only the most recent rejection reason that caused the party to reject fully.
            // This reason can be either a LocalReject or a LocalAbstain.
            // If it is a LocalAbstain, we check whether a stronger (better) rejection reason already exists.
            val rejection: List[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)] =
              nonPositiveVerdict match {
                case reject: LocalReject => List((newRejectionsFullVotes, sender, reject))
                case abstain @ LocalAbstain(_) =>
                  // For each party, try to recover their most recent rejection (if any)
                  val previous: Map[LfPartyId, (Set[LfPartyId], ParticipantId, LocalReject)] =
                    newRejectionsFullVotes.flatMap { party =>
                      consortiumVoting
                        .get(party)
                        .flatMap(_.rejections.headOption)
                        .map { case (prevSender, prevReject) =>
                          party -> (Set(party), prevSender, prevReject)
                        }
                    }.toMap

                  val partiesWithoutPreviousRejection: Set[LfPartyId] =
                    newRejectionsFullVotes -- previous.keySet

                  val abstainRejection
                      : List[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)] =
                    if (partiesWithoutPreviousRejection.nonEmpty)
                      List((partiesWithoutPreviousRejection, sender, abstain))
                    else
                      Nil

                  abstainRejection ++ previous.values.toList
              }
            // because newRejectionsFullVotes is nonEmpty, result is nonEmpty
            val nextRejections = NonEmptyUtil.fromUnsafe(rejection ++ rejections)

            val nextViewState = ViewState(
              consortiumVotingUpdated,
              quorumUpdated,
              nextRejections,
            )
            Either.cond(
              quorumsCanBeSatisfied(nextViewState.quorumsState),
              statesOfViews + (viewKey -> nextViewState),
              // TODO(#5337): Don't discard the rejection reasons of the other views.
              MediatorVerdict.ParticipantReject(nextRejections),
            )
          } else {
            // no full votes, need more confirmations (only in consortium case)
            loggingContext.debug(
              show"$requestId($keyName $viewKey): Received a ${nonPositiveVerdict.name} for $newlyResponded , but awaiting more consortium votes for: $pendingConfirmingParties"
            )
            val nextViewState = ViewState(
              consortiumVotingUpdated,
              quorumsState,
              rejections,
            )
            Right(statesOfViews + (viewKey -> nextViewState))
          }

      }
    }
  }

  private def updateQuorumState(
      localVerdict: LocalVerdict,
      newlyRespondedFullVotes: Set[LfPartyId],
      quorumsState: Seq[Quorum],
  ): Seq[Quorum] = localVerdict match {
    case LocalApprove() =>
      quorumsState.map { quorum =>
        val contribution = quorum.confirmers.collect {
          case (pId, weight) if newlyRespondedFullVotes.contains(pId) => weight.unwrap
        }.sum

        // if all thresholds in the list are 0 then all quorums have been met.
        val updatedThreshold = NonNegativeInt
          .create(quorum.threshold.unwrap - contribution)
          .getOrElse(NonNegativeInt.zero)
        val updatedConfirmers = quorum.confirmers -- newlyRespondedFullVotes
        Quorum(updatedConfirmers, updatedThreshold)
      }
    case _: NonPositiveLocalVerdict =>
      quorumsState.map { quorum =>
        val updatedConfirmers = quorum.confirmers -- newlyRespondedFullVotes
        Quorum(updatedConfirmers, quorum.threshold)
      }
  }

  def copy(
      requestId: RequestId = requestId,
      request: MediatorConfirmationRequest = request,
      responseTimeout: CantonTimestamp = responseTimeout,
      decisionTime: CantonTimestamp = decisionTime,
      version: CantonTimestamp = version,
      state: Either[MediatorVerdict, Map[VKEY, ViewState]] = state,
      responseReceived: Boolean = false,
  ): ResponseAggregation[VKEY] =
    ResponseAggregation(
      requestId,
      request,
      responseTimeout,
      decisionTime,
      version,
      state,
      finalizedPromise,
      firstResponseReceived.orElse(Option.when(responseReceived)(version)),
    )(
      requestTraceContext,
      participantResponseDeadlineTick,
    )

  def withVersion(version: CantonTimestamp): ResponseAggregation[VKEY] =
    copy(version = version)

  def timeout(
      timeoutNonResponsiveParticipantsMeter: Meter
  )(implicit loggingContext: NamedLoggingContext): ResponseAggregation[VKEY] = state match {
    case Right(statesOfView) =>
      val unresponsiveParties = statesOfView
        .flatMap { case (_, viewState) =>
          if (!quorumsSatisfied(viewState.quorumsState))
            viewState.quorumsState.flatMap(_.confirmers.keys).toSet
          else Set.empty
        }
        // Sort and deduplicate the parties so that multiple mediator replicas generate the same rejection reason
        .to(SortedSet)

      // Track non-responsive participants for each party that didn't reach threshold
      // Deduplicate (party, participant) pairs across all views to avoid counting the same
      // participant multiple times when it's unresponsive for the same party in multiple views
      val markedPairs = scala.collection.mutable.Set.empty[(LfPartyId, ParticipantId)]

      statesOfView.foreach { case (_, viewState) =>
        viewState.consortiumVoting.foreach { case (party, votingState) =>
          if (!votingState.isApproved && !votingState.isRejected) {
            votingState.nonResponsiveParticipants.foreach { participant =>
              val pair = (party, participant)
              if (markedPairs.add(pair)) {
                implicit val metricsContext: MetricsContext = MetricsContext(
                  "party" -> party.toString,
                  "participant" -> participant.toLf,
                )
                timeoutNonResponsiveParticipantsMeter.mark()(metricsContext)
              }
            }
          }
        }
      }

      copy(
        // Immediate successor because the timeout triggers only once we've observed a message after the timeout.
        version = responseTimeout.immediateSuccessor,
        state = Left(
          MediatorVerdict.MediatorReject(
            MediatorError.Timeout.Reject(unresponsiveParties = unresponsiveParties.mkString(","))
          )
        ),
      )
    case Left(MediatorVerdict.MediatorReject(_: MediatorError.Timeout.Reject)) =>
      this
    case Left(verdict) =>
      ErrorUtil.invalidState(
        s"Cannot time-out request $requestId because it was previously finalized with verdict $verdict"
      )
  }

  override def prettyCompanion: PrettyPrintingCompanion[ResponseAggregation[VKEY]] =
    ResponseAggregation

  def showMergedState: Shown = state.showMerged
}

object ResponseAggregation extends PrettyPrintingCompanion[ResponseAggregation[?]] {

  private def prettyOfAggregation[VKEY: Pretty]: Pretty[ResponseAggregation[VKEY]] =
    prettyOfClass(
      param("id", _.requestId),
      param("request", _.request),
      param("response timeout", _.responseTimeout),
      param("version", _.version),
      param("state", _.state),
    )

  override protected val pretty: Pretty[ResponseAggregation[?]] = {
    case aggregation: ResponseAggregation[vkey] =>
      prettyOfAggregation(aggregation.viewKeyOps).treeOf(aggregation)
  }

  /** Invariant: approvals, rejections, and abstains are pairwise disjoint. */
  final case class ConsortiumVotingState private (
      threshold: PositiveInt,
      hostingParticipants: Set[ParticipantId],
      approvals: Set[ParticipantId],
      rejections: List[(ParticipantId, LocalReject)],
      abstains: Set[ParticipantId],
  ) extends PrettyPrintingFromCompanion {

    private val rejectedParticipants = rejections.map(_._1).toSet

    def hostingParticipantsCount: PositiveInt =
      PositiveInt.create(hostingParticipants.size).getOrElse(PositiveInt.one)

    def responsesOf(participant: ParticipantId): Option[VoteKind] =
      if (approvals.contains(participant)) Some(VoteKind.Approve)
      else if (rejectedParticipants.contains(participant)) Some(VoteKind.Reject)
      else if (abstains.contains(participant)) Some(VoteKind.Abstain)
      else None

    private def hasAlreadyResponded(sender: ParticipantId): Boolean =
      approvals.contains(sender) || rejectedParticipants.contains(sender) || abstains.contains(
        sender
      )

    // if the sender has already responded, we do not update the state
    def update(localVerdict: LocalVerdict, sender: ParticipantId): ConsortiumVotingState =
      if (hasAlreadyResponded(sender)) this
      else
        localVerdict match {
          case _: LocalApprove => this.copy(approvals = this.approvals + sender)
          case localReject: LocalReject =>
            this.copy(rejections = (sender -> localReject) :: this.rejections)
          case _: LocalAbstain => this.copy(abstains = this.abstains + sender)
        }

    def isApproved: Boolean = approvals.sizeIs >= threshold.value

    def isRejected: Boolean = rejections.sizeIs >= threshold.value || !isThresholdIsReachable

    private def isThresholdIsReachable: Boolean =
      rejections.size + abstains.size + threshold.value <= hostingParticipantsCount.value

    def nonResponsiveParticipants: Set[ParticipantId] =
      hostingParticipants -- approvals -- rejectedParticipants -- abstains

    override def prettyCompanion: PrettyPrintingCompanion[ConsortiumVotingState] =
      ConsortiumVotingState
  }

  object ConsortiumVotingState extends PrettyPrintingCompanion[ConsortiumVotingState] {

    override protected val pretty: Pretty[ConsortiumVotingState] =
      prettyOfClass(
        param("consortium-threshold", _.threshold, _.threshold.value > 1),
        paramIfNonEmpty("hosting participants", _.hostingParticipants),
        paramIfNonEmpty("approved by participants", _.approvals),
        paramIfNonEmpty("rejected by participants", _.rejections),
        paramIfNonEmpty("abstains by participants", _.abstains),
      )
    def initialValue(
        threshold: PositiveInt,
        hostingParticipants: Set[ParticipantId],
    ): ConsortiumVotingState =
      ConsortiumVotingState(
        threshold,
        hostingParticipants,
        approvals = Set.empty,
        rejections = Nil,
        abstains = Set.empty,
      )

    @VisibleForTesting
    def withDefaultValues(
        threshold: PositiveInt = PositiveInt.one,
        hostingParticipants: Set[ParticipantId] = Set.empty,
        approvals: Set[ParticipantId] = Set.empty,
        rejections: List[(ParticipantId, LocalReject)] = Nil,
        abstains: Set[ParticipantId] = Set.empty,
    ): ConsortiumVotingState =
      ConsortiumVotingState(
        threshold,
        hostingParticipants,
        approvals = approvals,
        rejections = rejections,
        abstains = abstains,
      )

    sealed trait VoteKind {
      override def toString: String = this match {
        case VoteKind.Approve => "an approval"
        case VoteKind.Reject => "a rejection"
        case VoteKind.Abstain => "an abstain"
      }
    }
    object VoteKind {
      case object Approve extends VoteKind
      case object Reject extends VoteKind
      case object Abstain extends VoteKind
    }

    // By design, votes to/from an Abstain are not considered contradictory: this is not necessarily
    // alarming and can legitimately happen after a restart/reconnection.
    def isContradictoryToPreviousVote(
        previousVoteKind: ConsortiumVotingState.VoteKind,
        localVerdict: LocalVerdict,
    ): Boolean =
      previousVoteKind match {
        case VoteKind.Approve if localVerdict.isReject => true
        case VoteKind.Reject if localVerdict.isApprove => true
        case _ => false
      }
  }

  final case class ViewState(
      consortiumVoting: Map[
        LfPartyId,
        ConsortiumVotingState,
      ],
      quorumsState: Seq[Quorum],
      rejections: List[(Set[LfPartyId], ParticipantId, NonPositiveLocalVerdict)],
  ) extends PrettyPrintingFromCompanion {

    override def prettyCompanion: PrettyPrintingCompanion[ViewState] = ViewState
  }

  object ViewState extends PrettyPrintingCompanion[ViewState] {

    override protected val pretty: Pretty[ViewState] =
      prettyOfClass(
        param("quorumsState", _.quorumsState),
        param("consortiumVoting", _.consortiumVoting),
        param("rejections", _.rejections),
      )
  }

  /** Creates a non-finalized response aggregation from a request.
    */
  def fromRequest(
      requestId: RequestId,
      request: MediatorConfirmationRequest,
      responseTimeout: CantonTimestamp,
      decisionTime: CantonTimestamp,
      topologySnapshot: TopologySnapshot,
      batchingConfig: BatchingConfig,
      participantResponseDeadlineTick: Option[SynchronizerTimeTracker.TickRequest],
      finalizePromise: PromiseUnlessShutdown[Unit],
  )(implicit
      requestTraceContext: TraceContext,
      ec: ExecutionContext,
  ): FutureUnlessShutdown[ResponseAggregation[?]] =
    for {
      initialState <- mkInitialState(
        request.informeesAndConfirmationParamsByViewPosition,
        topologySnapshot,
        batchingConfig,
      )
    } yield {
      ResponseAggregation[ViewPosition](
        requestId,
        request,
        responseTimeout,
        decisionTime,
        requestId.unwrap,
        Right(initialState),
        finalizePromise,
        firstResponseReceived = None,
      )(requestTraceContext, participantResponseDeadlineTick)
    }

  private def mkInitialState[K](
      informeesAndConfirmationParamsByViewPosition: Map[K, ViewConfirmationParameters],
      topologySnapshot: TopologySnapshot,
      batchingConfig: BatchingConfig,
  )(implicit ec: ExecutionContext, tc: TraceContext): FutureUnlessShutdown[Map[K, ViewState]] =
    MonadUtil
      .parTraverseWithLimit(batchingConfig.parallelism)(
        informeesAndConfirmationParamsByViewPosition.toSeq
      ) {
        case (viewKey, viewConfirmationParameters @ ViewConfirmationParameters(_, quorumsState)) =>
          for {
            confirmersPartyInfo <- topologySnapshot.activeParticipantsOfPartiesWithInfo(
              viewConfirmationParameters.confirmers.toSeq
            )
          } yield {
            val consortiumVotingState = confirmersPartyInfo.map { case (party, info) =>
              val hostingParticipantsWithConfirmation = info.participants.collect {
                case (participantId, attributes) if attributes.canConfirm => participantId
              }.toSet
              party -> ConsortiumVotingState.initialValue(
                info.threshold,
                hostingParticipantsWithConfirmation,
              )
            }
            viewKey -> ViewState(
              consortiumVotingState,
              quorumsState,
              rejections = Nil,
            )
          }
      }
      .map(_.toMap)
}
