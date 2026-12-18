// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.leaders

import cats.syntax.eq.*
import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.metrics.BftOrderingMetrics
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.data.OutputMetadataStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  Env,
  FutureContext,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.ProtocolVersion

import scala.collection.mutable

@SuppressWarnings(Array("org.wartremover.warts.Var"))
class BlacklistLeaderSelectionPolicy[E <: Env[E]](
    initialState: BlacklistLeaderSelectionPolicyState,
    initialOrderingTopology: OrderingTopology,
    protocolVersion: ProtocolVersion,
    store: OutputMetadataStore[E],
    metrics: BftOrderingMetrics,
    override val loggerFactory: NamedLoggerFactory,
)(implicit val metricsContext: MetricsContext)
    extends LeaderSelectionPolicy[E]
    with NamedLogging {

  private var state =
    BlacklistLeaderSelectionPolicyStateWithTopology(
      initialState,
      initialOrderingTopology,
      protocolVersion,
    )

  private var blockToLeader: Map[BlockNumber, BftNodeId] =
    state.computeBlockToLeader()

  private val nodesToPunish: mutable.Set[BftNodeId] = mutable.Set.empty

  /** Called by the Output module on every unique block ordered by Consensus.
    *
    * The Blacklist leader selection policy checks that the epoch number on the ordered block is
    * valid (LessOrEqual) compared to the epoch number known by the policy's internal state.
    * Currently, the Consensus module, Output module, and leader selection policy advance epochs
    * essentially in sync. So outside of crash recovery, where older blocks may get reprocessed
    * (idempotently), the policy expects ordered blocks' epoch numbers to exactly match.
    *
    * The Blacklist policy is also responsible for punishing (blacklisting) leaders that fail to
    * order all of their segment's blocks in a timely manner, as determined by the ViewChangeTimeout
    * sequencing parameter. If an ordered block is received with a view number > ViewNumber.First,
    * it indicates that the original leader for that block failed to order it in time, and thus
    * should be punished in future epochs.
    *
    * NOTE: the ordered block's view number is determined by the ordered block's PrePrepare
    * viewNumber, not the quorum of Commits's view number. This is critical (see below).
    *
    * For a given PrePrepare, it is technically possible to establish a quorum of Commits in two
    * different view numbers at two distinct correct nodes. For example, one correct node may reach
    * a quorum of Commits in view = 0, then a View change occurs. Other correct nodes will include
    * Prepare Certificates during the view change, locking in the original leader's PrePrepare. The
    * NewView will include this Prepare Certificate, and then all remaining correct nodes complete
    * the block with PrePrepare view = 0 and Commits view = 1.
    *   - Using the PrePrepare view number ensures that all correct nodes agree on the same view
    *     number, and thus agree (deterministically) to punish the original leader or not.
    *   - Using the Commits view number would lead to non-deterministic behavior, where some correct
    *     nodes punish the original leader and others do not, and could violate safety
    */
  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  override def addBlock(
      epochNumber: EpochNumber,
      orderedBlockNumber: BlockNumber,
      viewNumber: ViewNumber,
  )(implicit traceContext: TraceContext): Unit = {
    logger.trace(s"Adding $orderedBlockNumber | $viewNumber (epoch $epochNumber) ")
    if (epochNumber < state.epochNumber) {
      // After a restart we might reprocess old blocks in output module. We ignore them here
      return
    }

    require(
      epochNumber === state.epochNumber,
      s"${getClass.getName} received confirmation of block $orderedBlockNumber in epoch $epochNumber, but we are in ${state.epochNumber}",
    )

    if (viewNumber =!= ViewNumber.First) {
      // The PrePrepare for this block is not in the first view number which means that the original leader was not able
      // to propose all block in their segment. As such we will punish the node in the next epoch.
      val originalLeader = blockToLeader(orderedBlockNumber)
      punish(originalLeader)
    }
  }

  override def firstBlockWeNeedToAdd: Option[BlockNumber] = Some(state.startBlock)

  override def assignedSegmentLeaderInCurrentEpochFromBlock(
      blockNumber: BlockNumber
  ): Option[BftNodeId] =
    blockToLeader.get(blockNumber)

  override def currentEpoch: Option[EpochNumber] = Some(state.epochNumber)

  override def getLeaders(
      orderingTopology: OrderingTopology,
      epochNumber: EpochNumber,
  ): Seq[BftNodeId] = {
    assert(
      state.epochNumber === epochNumber,
      s"Leader selection is asked for leaders in epoch $epochNumber but expects epoch ${state.epochNumber}",
    )

    state.computeLeaders()
  }

  override def getBlacklistedNodes(
      orderingTopology: OrderingTopology,
      epochNumber: EpochNumber,
  ): Seq[BftNodeId] = {
    assert(
      state.epochNumber === epochNumber,
      s"Leader selection is asked for blacklisted nodes in epoch $epochNumber but expects epoch ${state.epochNumber}",
    )

    state.computeBlacklistedNodes()
  }

  private def updateState(
      topology: OrderingTopology,
      epochNumber: EpochNumber,
  )(implicit traceContext: TraceContext): Unit = {
    assert(EpochNumber(state.epochNumber + 1) === epochNumber)

    logger.trace(s"old blacklist state $state")
    state = state.update(topology, blockToLeader, nodesToPunish.toSet)
    logger.trace(s"new blacklist state $state")
    nodesToPunish.clear()

    updateMetrics(topology)

    val newBlockToLeader = state.computeBlockToLeader()
    blockToLeader = newBlockToLeader
  }

  private def punish(node: BftNodeId): Unit =
    nodesToPunish.add(node).discard

  override def getHistoricState(
      epochNumber: EpochNumber
  )(implicit
      futureContext: FutureContext[E],
      traceContext: TraceContext,
  ): E#FutureUnlessShutdownT[Option[BlacklistLeaderSelectionPolicyState]] =
    store.getLeaderSelectionPolicyState(epochNumber)

  @SuppressWarnings(Array("org.wartremover.warts.Return"))
  override def saveStateFor(epochNumber: EpochNumber, orderingTopology: OrderingTopology)(implicit
      futureContext: FutureContext[E],
      traceContext: TraceContext,
  ): E#FutureUnlessShutdownT[Unit] = {
    if (epochNumber <= state.epochNumber) {
      // In case of restart we can see old epochs again, in that case ignore
      return futureContext.pureFuture(())
    }
    assert(
      epochNumber === EpochNumber(state.epochNumber + 1),
      s"saveStateFor $epochNumber but the state is ${state.epochNumber}",
    )
    updateState(orderingTopology, epochNumber)

    store.insertLeaderSelectionPolicyState(epochNumber, state.state)
  }

  private def updateMetrics(topology: OrderingTopology): Unit = {
    metrics.blacklistLeaderSelectionPolicyMetrics.cleanupBlacklistGauges(topology.nodes)

    topology.nodes.foreach { node =>
      val epochsBlacklisted: Long = state.state.blacklist.get(node) match {
        case Some(BlacklistStatus.OnTrial(numberOfConsecutiveFailedAttempts)) => 0L
        case Some(BlacklistStatus.Blacklisted(failedAttemptsBefore, epochsLeftUntilNewTrial)) =>
          epochsLeftUntilNewTrial
        case None => 0L
      }
      metrics.blacklistLeaderSelectionPolicyMetrics
        .blacklist(node)
        .updateValue(epochsBlacklisted)(metricsContext)
    }
  }
}

object BlacklistLeaderSelectionPolicy {

  type Blacklist = Map[BftNodeId, BlacklistStatus.BlacklistStatusMark]

  def create[E <: Env[E]](
      state: BlacklistLeaderSelectionPolicyState,
      orderingTopology: OrderingTopology,
      protocolVersion: ProtocolVersion,
      store: OutputMetadataStore[E],
      metrics: BftOrderingMetrics,
      loggerFactory: NamedLoggerFactory,
  )(implicit metricsContext: MetricsContext): BlacklistLeaderSelectionPolicy[E] =
    new BlacklistLeaderSelectionPolicy(
      state,
      orderingTopology,
      protocolVersion,
      store,
      metrics,
      loggerFactory,
    )
}
