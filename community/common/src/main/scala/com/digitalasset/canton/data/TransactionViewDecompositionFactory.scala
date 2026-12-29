// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.data

import cats.Eval
import cats.data.{Chain, EitherT}
import cats.implicits.catsSyntaxEq
import cats.syntax.functor.*
import cats.syntax.functorFilter.*
import cats.syntax.traverse.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.data.TransactionViewDecomposition.{NewView, SameView}
import com.digitalasset.canton.data.TransactionViewDecompositionFactory.{
  RollbackState,
  TopologyInfo,
  TransactionSubViewLimitExceeded,
  TransactionViewLimitExceeded,
  informeesParticipantsAndThreshold,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.metrics.TransactionViewMetrics
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.WellFormedTransaction.WithoutSuffixes
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.topology.client.PartyTopologySnapshotClient.PartyInfo
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EqInstances.eqLfNodeId
import com.digitalasset.canton.util.LfTransactionUtil
import com.digitalasset.canton.{LfPartyId, checked}

import scala.concurrent.ExecutionContext

trait TransactionViewDecompositionFactory {

  def unsafeFromTransaction(
      topologySnapshot: TopologySnapshot,
      transaction: WellFormedTransaction[WithoutSuffixes],
      viewRbContext: RollbackScope,
      submittingAdminPartyO: Option[LfPartyId],
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): FutureUnlessShutdown[Eval[Seq[NewView]]]

  def fromTransaction(
      topologySnapshot: TopologySnapshot,
      transaction: WellFormedTransaction[WithoutSuffixes],
      viewRbContext: RollbackScope,
      submittingAdminPartyO: Option[LfPartyId],
      limits: Option[TransactionProtocolLimits],
      metrics: TransactionViewMetrics,
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): EitherT[FutureUnlessShutdown, TransactionViewLimitExceeded, Seq[NewView]] =
    EitherT(
      unsafeFromTransaction(
        topologySnapshot,
        transaction,
        viewRbContext,
        submittingAdminPartyO,
      )
        .map(_.value)
        .map(checkTransactionViewLimits(_, limits, metrics))
    )

  @SuppressWarnings(Array("org.wartremover.warts.SizeIs"))
  private def checkTransactionViewLimits(
      views: Seq[NewView],
      optLimits: Option[TransactionProtocolLimits],
      metrics: TransactionViewMetrics,
  ): Either[TransactionViewLimitExceeded, Seq[NewView]] =
    // TODO (#35479): Inline Transaction View Limit Checking
    optLimits.fold[Either[TransactionViewLimitExceeded, Seq[NewView]]](Right(views)) { limits =>
      implicit val mc: MetricsContext = MetricsContext.Empty

      val maxSubViews = limits.maxTransactionSubViews.value
      val largestSubView = views.map(_.viewCount).maxOption

      def checkSubViewLimits(view: NewView): Either[TransactionViewLimitExceeded, NewView] =
        if (view.viewCount > maxSubViews) {
          Left(TransactionSubViewLimitExceeded(view.viewCount, maxSubViews))
        } else {
          Right(view)
        }

      largestSubView.foreach { viewCount =>
        metrics.subViews.updateValue(viewCount)
      }

      views.traverse(checkSubViewLimits)
    }

}

case object TransactionViewDecompositionFactory {

  sealed trait TransactionViewLimitExceeded {
    def message: String
  }

  /** @param subViewCount
    *   number of subviews that we generated from a transaction
    * @param limit
    *   maximum number of subviews that a transaction may generate
    */
  final case class TransactionSubViewLimitExceeded(subViewCount: Int, limit: Int)
      extends TransactionViewLimitExceeded {
    val message: String = s"Number of subviews for a transaction exceeded $limit"
  }

  object RollbackState {
    val empty: RollbackState = RollbackState(0)
  }

  final case class RollbackState(level: Int) {

    def enterRollback: RollbackState = RollbackState(level + 1)

    def tryExitRollback: RollbackState =
      if (level > 0)
        RollbackState(level - 1)
      else
        throw new IllegalStateException("Attempt to exit rollback on empty rollback context")

    def inRollback: Boolean = level > 0
  }

  private[canton] def nodeInformeesParticipantsAndThreshold(
      node: LfActionNode,
      topologySnapshot: TopologySnapshot,
      submittingAdminPartyO: Option[LfPartyId] = None,
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[
    (Map[LfPartyId, (Set[ParticipantId], NonNegativeInt)], NonNegativeInt)
  ] = {
    val parties = node.informeesOfNode ++ submittingAdminPartyO
    topologySnapshot.activeParticipantsOfPartiesWithInfo(parties.toSeq).map(TopologyInfo(_)).map {
      topologyInfo =>
        informeesParticipantsAndThreshold(node, topologyInfo, submittingAdminPartyO)
    }
  }

  private[data] final case class TopologyInfo(partyInfo: Map[LfPartyId, PartyInfo]) {
    def activeParticipantsOfPartiesWithInfo(parties: Set[LfPartyId]): Map[LfPartyId, PartyInfo] =
      partyInfo.view.filterKeys(parties.contains).toMap
  }

  /** Returns informees, participants hosting those informees, and corresponding threshold for a
    * given action node.
    */
  private[data] def informeesParticipantsAndThreshold(
      node: LfActionNode,
      topologyInfo: TopologyInfo,
      submittingAdminPartyO: Option[LfPartyId],
  ): (Map[LfPartyId, (Set[ParticipantId], NonNegativeInt)], NonNegativeInt) = {

    val confirmingParties =
      submittingAdminPartyO.fold[Set[LfPartyId]](Set.empty)(Set(_)) |
        LfTransactionUtil.signatoriesOrMaintainers(node) | LfTransactionUtil.actingParties(node)
    require(
      confirmingParties.nonEmpty,
      "There must be at least one confirming party, as every node must have at least one signatory.",
    )

    val plainInformees = node.informeesOfNode -- confirmingParties

    val threshold = NonNegativeInt.tryCreate(confirmingParties.size)
    val informees = plainInformees ++ confirmingParties

    (
      topologyInfo
        .activeParticipantsOfPartiesWithInfo(informees)
        .map { case (partyId, partyInfo) =>
          // confirming party
          if (confirmingParties.contains(partyId))
            partyId -> (partyInfo.participants.keySet, NonNegativeInt.one)
          // plain informee
          else partyId -> (partyInfo.participants.keySet, NonNegativeInt.zero)
        },
      threshold,
    )
  }

  def apply(): TransactionViewDecompositionFactory = TransactionViewDecompositionFactoryImpl

}

case object TransactionViewDecompositionFactoryImpl extends TransactionViewDecompositionFactory {

  /** Keeps track of the state of the transaction view tree.
    *
    * @param views
    *   chains `NewView` and `SameView` as they get created to construct a transaction view tree
    * @param informees
    *   is used to aggregate the informees' partyId until a NewView is created
    * @param quorums
    *   is used to aggregate the different quorums (originated from the different ActionNodes) until
    *   a NewView is created
    */
  final private case class BuildState[V](
      views: Chain[V] = Chain.empty,
      informees: Set[LfPartyId] = Set.empty,
      quorums: Chain[Quorum] = Chain.empty,
      rollbackState: RollbackState,
  ) {

    def withViews(
        views: Chain[V],
        informees: Set[LfPartyId],
        quorums: Chain[Quorum],
        rollbackState: RollbackState,
    ): BuildState[V] =
      BuildState[V](
        this.views ++ views,
        this.informees ++ informees,
        this.quorums ++ quorums,
        rollbackState,
      )

    def withNewView(view: V, rollbackContext: RollbackState): BuildState[V] =
      BuildState[V](this.views :+ view, this.informees, this.quorums, rollbackContext)

    def childState: BuildState[TransactionViewDecomposition] =
      BuildState(Chain.empty, Set.empty, Chain.empty, rollbackState)

    def enterRollback(): BuildState[V] = copy(rollbackState = rollbackState.enterRollback)

    def exitRollback(): BuildState[V] = copy(rollbackState = checked(rollbackState.tryExitRollback))
  }

  final private case class ActionNodeInfo(
      informees: Map[LfPartyId, Set[ParticipantId]],
      quorum: Quorum,
      children: Seq[LfNodeId],
      seed: Option[LfHash],
  ) {
    lazy val participants: Set[ParticipantId] = informees.values.flatten.toSet
  }

  final private case class Builder(
      nodesM: Map[LfNodeId, LfNode],
      actionNodeInfoM: Map[LfNodeId, ActionNodeInfo],
  ) {

    private def node(nodeId: LfNodeId): LfNode = nodesM.getOrElse(
      nodeId,
      throw new IllegalStateException(s"Did not find $nodeId in node map"),
    )

    @SuppressWarnings(Array("org.wartremover.warts.PartialFunctionApply"))
    private def build(
        nodeId: LfNodeId,
        state: BuildState[NewView],
    ): Eval[BuildState[NewView]] =
      node(nodeId) match {
        case actionNode: LfActionNode =>
          val info = actionNodeInfoM(nodeId)
          Eval.defer(buildNewView[NewView](nodeId, actionNode, info, state))
        case rollbackNode: LfNodeRollback =>
          builds(rollbackNode.children.toSeq, state.enterRollback()).map(_.exitRollback())
      }

    def builds(
        nodeIds: Seq[LfNodeId],
        initState: BuildState[NewView],
    ): Eval[BuildState[NewView]] =
      nodeIds.foldLeft(Eval.now(initState))((ebs, nid) => ebs.flatMap(state => build(nid, state)))

    private def buildNewView[V >: NewView](
        nodeId: LfNodeId,
        actionNode: LfActionNode,
        info: ActionNodeInfo,
        state: BuildState[V],
    ): Eval[BuildState[V]] =
      info.children
        .foldLeft(Eval.now(state.childState)) { (ebs, nId) =>
          ebs.flatMap(bs => buildChildView(nId, info.participants, bs))
        }
        .map { childState =>
          val newView = NewView(
            LfTransactionUtil.lightWeight(actionNode),
            /* We can use tryCreate here because at this point we only have one quorum
             * that is generated directly from the informees of the action node.
             * Only later in the process (after the tree is built) do we aggregate all the children
             * unique quorums together into a list held by the `parent` view.
             */
            ViewConfirmationParameters
              .tryCreate(
                info.informees.keySet ++ childState.informees,
                (info.quorum +: childState.quorums.toList).distinct,
              ),
            info.seed,
            nodeId,
            childState.views.toList,
            fromRollbackState(state.rollbackState),
          )

          state.withNewView(newView, childState.rollbackState)
        }

    @SuppressWarnings(Array("org.wartremover.warts.PartialFunctionApply"))
    private def buildChildView(
        nodeId: LfNodeId,
        currentParticipants: Set[ParticipantId],
        state: BuildState[TransactionViewDecomposition],
    ): Eval[BuildState[TransactionViewDecomposition]] = {
      /* The recipients of a transaction node are all participants that
       * host a witness of the node. So we should look at the participant recipients of
       * a node to decide when a new view is needed. In particular, a change in the informees triggers a new view only if
       * a new informee participant enters the game.
       */
      def needNewView(
          node: ActionNodeInfo,
          currentParticipants: Set[ParticipantId],
      ): Boolean = !node.participants.subsetOf(currentParticipants)

      node(nodeId) match {
        case actionNode: LfActionNode =>
          val info = actionNodeInfoM(nodeId)
          if (!needNewView(info, currentParticipants)) {
            val sameView = SameView(
              LfTransactionUtil.lightWeight(actionNode),
              nodeId,
              fromRollbackState(state.rollbackState),
            )
            info.children
              .foldLeft(Eval.now(state.childState)) { (ebs, nId) =>
                ebs.flatMap(bs => buildChildView(nId, currentParticipants, bs))
              }
              .map { childState =>
                state
                  .withViews(
                    sameView +: childState.views,
                    info.informees.keySet ++ childState.informees,
                    info.quorum +: childState.quorums,
                    childState.rollbackState,
                  )
              }
          } else
            buildNewView(nodeId, actionNode, info, state)

        case rollbackNode: LfNodeRollback =>
          rollbackNode.children
            .foldLeft(Eval.now(state.enterRollback())) { (ebs, nId) =>
              ebs.flatMap(bs => buildChildView(nId, currentParticipants, bs))
            }
            .map(_.exitRollback())
      }
    }
  }

  private def extractTopologyInfo(
      snapshot: TopologySnapshot,
      transaction: WellFormedTransaction[WithoutSuffixes],
      submittingAdminPartyO: Option[LfPartyId],
  )(implicit
      ec: ExecutionContext,
      traceContext: TraceContext,
  ): FutureUnlessShutdown[TopologyInfo] = {
    val parties = transaction.unwrap.nodes
      .collect { case (_, node: LfActionNode) => node.informeesOfNode }
      .flatten
      .toSet ++ submittingAdminPartyO
    snapshot.activeParticipantsOfPartiesWithInfo(parties.toSeq).map(TopologyInfo(_))
  }

  override def unsafeFromTransaction(
      topologySnapshot: TopologySnapshot,
      transaction: WellFormedTransaction[WithoutSuffixes],
      viewRbContext: RollbackScope,
      submittingAdminPartyO: Option[LfPartyId],
  )(implicit
      ec: ExecutionContext,
      tc: TraceContext,
  ): FutureUnlessShutdown[Eval[Seq[NewView]]] =
    extractTopologyInfo(topologySnapshot, transaction, submittingAdminPartyO).map(
      safeFromTransaction(_, transaction, viewRbContext, submittingAdminPartyO)
    )

  private def safeFromTransaction(
      topologyInfo: TopologyInfo,
      transaction: WellFormedTransaction[WithoutSuffixes],
      viewRbContext: RollbackScope,
      submittingAdminPartyO: Option[LfPartyId],
  ): Eval[Seq[NewView]] = {

    val tx: LfVersionedTransaction = transaction.unwrap
    val rootNodes = tx.roots.toSeq
    val rollbackState = toRollbackState(viewRbContext)

    val policyMap: Map[LfNodeId, ActionNodeInfo] =
      tx.nodes.collect { case (nodeId, node: LfActionNode) =>
        val childNodeIds = node match {
          case e: LfNodeExercises => e.children.toSeq
          case _ => Seq.empty
        }

        /* A submittingAdminParty is passed and added (if defined) as an extra confirming party.
         * This is only called for the root action nodes (and respective views) to guarantee proper authorization.
         * Its subsequent quorum will include the submitting party.
         */
        createActionNodeInfo(
          topologyInfo,
          if (rootNodes.exists(_ === nodeId)) submittingAdminPartyO else None,
          node,
          nodeId,
          childNodeIds,
          transaction,
        )
      }

    Builder(tx.nodes, policyMap)
      .builds(
        rootNodes,
        BuildState[NewView](rollbackState = rollbackState),
      )
      .map(_.views.toList)

  }

  private def createActionNodeInfo(
      topologyInfo: TopologyInfo,
      submittingAdminPartyO: Option[LfPartyId],
      node: LfActionNode,
      nodeId: LfNodeId,
      childNodeIds: Seq[LfNodeId],
      transaction: WellFormedTransaction[WithoutSuffixes],
  ): (LfNodeId, ActionNodeInfo) = {
    def createQuorum(
        informeesMap: Map[LfPartyId, (Set[ParticipantId], NonNegativeInt)],
        threshold: NonNegativeInt,
    ): Quorum =
      Quorum(
        informeesMap.mapFilter { case (_, weight) =>
          Option.when(weight.unwrap > 0)(
            PositiveInt.tryCreate(weight.unwrap)
          )
        },
        threshold,
      )

    val (i, t) = informeesParticipantsAndThreshold(node, topologyInfo, submittingAdminPartyO)
    nodeId -> ActionNodeInfo(
      informees = i.fmap { case (participants, _) => participants },
      quorum = createQuorum(i, t),
      children = childNodeIds,
      seed = transaction.seedFor(nodeId),
    )
  }

  private def toRollbackState(context: RollbackScope): RollbackState =
    if (context.inRollback) RollbackState.empty.enterRollback else RollbackState.empty

  private def fromRollbackState(state: RollbackState): RollbackScope =
    RollbackScope(state.inRollback)

}
