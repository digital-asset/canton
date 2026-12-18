// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.output.leaders

import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  BlockNumber,
  EpochNumber,
  ViewNumber,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  Env,
  FutureContext,
}
import com.digitalasset.canton.tracing.TraceContext

import scala.collection.immutable.SortedSet

trait LeaderSelectionPolicy[E <: Env[E]] {

  def getLeaders(
      orderingTopology: OrderingTopology,
      epochNumber: EpochNumber,
  ): Seq[BftNodeId]

  def getBlacklistedNodes(
      orderingTopology: OrderingTopology,
      epochNumber: EpochNumber,
  ): Seq[BftNodeId]

  /** Called by the Output module on every unique block ordered by Consensus. The block metadata
    * (epoch number, block number, view number) is provided so that the active leader selection can
    * update its internal state accordingly. For example, the BlacklistLeaderSelectionPolicy uses
    * this information to determine if a leader should be punished (blacklisted) for failing to
    * order all blocks quickly enough in the first view number.
    */
  def addBlock(
      epochNumber: EpochNumber,
      orderedBlockNumber: BlockNumber,
      viewNumber: ViewNumber,
  )(implicit traceContext: TraceContext): Unit

  /** The original (assigned) segment leader of the given block, if the block belongs to the epoch
    * this policy is currently tracking (see [[currentEpoch]]). This is the view-change-independent
    * leader derived from the block's position in the epoch, so it is a consistent attribution key
    * regardless of which node actually proposed the block. Returns [[scala.None$]] when the block
    * is not part of the current epoch (e.g. a future or already-superseded epoch), in which case
    * the caller has no authoritative mapping and should fall back accordingly.
    */
  def assignedSegmentLeaderInCurrentEpochFromBlock(blockNumber: BlockNumber): Option[BftNodeId]

  /** Computes the first block we need to [[addBlock]] from. We are snapshotting the state at the
    * epoch boundary so this will usually be the first block in the epoch. If we don't rely on
    * replaying old blocks this will return [[scala.None$]].
    */
  def firstBlockWeNeedToAdd: Option[BlockNumber]

  /** The current epoch that all [[addBlock]] need to be in (None means we can [[addBlock]] from any
    * epoch)
    */
  def currentEpoch: Option[EpochNumber]

  def getHistoricState(
      epochNumber: EpochNumber
  )(implicit
      futureContext: FutureContext[E],
      traceContext: TraceContext,
  ): E#FutureUnlessShutdownT[Option[BlacklistLeaderSelectionPolicyState]]

  def saveStateFor(epochNumber: EpochNumber, orderingTopology: OrderingTopology)(implicit
      futureContext: FutureContext[E],
      traceContext: TraceContext,
  ): E#FutureUnlessShutdownT[Unit]
}

object LeaderSelectionPolicy {

  def rotateLeaders(
      originalLeaders: SortedSet[BftNodeId],
      epochNumber: EpochNumber,
  ): Seq[BftNodeId] = {
    val splitIndex = (epochNumber % originalLeaders.size).toInt
    originalLeaders.drop(splitIndex).toSeq ++ originalLeaders.take(splitIndex).toSeq
  }
}
