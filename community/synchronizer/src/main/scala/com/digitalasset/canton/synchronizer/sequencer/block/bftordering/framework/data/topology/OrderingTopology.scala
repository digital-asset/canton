// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import cats.Eq
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftKeyId,
  BftNodeId,
  EpochLength,
}

import OrderingTopology.{
  NodeTopologyInfo,
  isStrongQuorumReached,
  isWeakQuorumReached,
  numToleratedFaults,
  strongQuorumSize,
  weakQuorumSize,
}

/** The current sequencer topology.
  *
  * Being unsorted, sequencer IDs must not be iterated over without sorting first, as the iteration
  * order is not deterministic and could introduce nondeterminism in the protocol and/or simulation
  * testing.
  *
  * @param areTherePendingCantonTopologyChanges
  *   `None` when `getOrderingTopologyAt` is called with `checkPendingChanges` set to `false`.
  */
final case class OrderingTopology(
    // NOTE: make sure to change `toString` when adding useful information
    nodesTopologyInfo: Map[BftNodeId, NodeTopologyInfo],
    epochLength: EpochLength,
    sequencingParameters: SequencingParameters,
    maxRequestPayloadBytes: NonNegativeInt,
    activationTime: TopologyActivationTime,
    areTherePendingCantonTopologyChanges: Option[Boolean],
) extends MessageAuthorizer
    with PrettyPrintingFromCompanion {

  lazy val size: Int = nodesTopologyInfo.size

  lazy val nodes: Set[BftNodeId] = nodesTopologyInfo.keySet

  lazy val sortedNodes: Seq[BftNodeId] = nodes.toList.sorted

  lazy val maxToleratedFaults: Int = numToleratedFaults(nodes.size)

  lazy val weakQuorum: Int = weakQuorumSize(nodes.size)

  lazy val strongQuorum: Int = strongQuorumSize(nodes.size)

  def numFaultsTolerated: Int = numToleratedFaults(nodes.size)

  def contains(id: BftNodeId): Boolean = nodes.contains(id)

  def hasWeakQuorum(validVotes: Int): Boolean =
    isWeakQuorumReached(nodes.size, validVotes)

  def hasStrongQuorum(validVotes: Int): Boolean =
    isStrongQuorumReached(nodes.size, validVotes)

  override def isAuthorized(from: BftNodeId, keyId: BftKeyId): Boolean =
    nodesTopologyInfo.get(from).exists(_.keyIds.contains(keyId))

  override def prettyCompanion: PrettyPrintingCompanion[OrderingTopology] = OrderingTopology
}

object OrderingTopology extends PrettyPrintingCompanion[OrderingTopology] {

  implicit val eqOrderingTopology: Eq[OrderingTopology] = Eq.fromUniversalEquals

  override protected val pretty: Pretty[OrderingTopology] =
    prettyOfClass(
      param("activationTime", _.activationTime.value),
      param("size", _.size),
      param("weakQuorum", _.weakQuorum),
      param("strongQuorum", _.strongQuorum),
      param(
        "nodesTopologyInfo",
        _.nodesTopologyInfo.map { case (node, info) => node.doubleQuoted -> info },
      ),
      param("sequencingParameters", _.sequencingParameters),
      param("maxRequestPayloadBytes", _.maxRequestPayloadBytes),
      param(
        "areTherePendingCantonTopologyChanges",
        _.areTherePendingCantonTopologyChanges,
      ),
    )

  final case class NodeTopologyInfo(
      keyIds: Set[BftKeyId]
  ) extends PrettyPrintingFromCompanion {

    override def prettyCompanion: PrettyPrintingCompanion[NodeTopologyInfo] = NodeTopologyInfo
  }

  object NodeTopologyInfo extends PrettyPrintingCompanion[NodeTopologyInfo] {

    override protected val pretty: Pretty[NodeTopologyInfo] =
      prettyOfClass(
        param("keyIds", _.keyIds.map(_.doubleQuoted))
      )
  }

  /** A strong quorum is strictly greater than `(numberOfNodes + numberOfFaults) / 2`.
    *
    * The idea is that faulty nodes could vote twice (once for A and once for !A), by sending
    * different votes to different nodes. Under that assumption, the total number of votes is
    * `numberOfNodes + numberOfFaults`. A node locally decides on an outcome only after receiving
    * more than half of the total number of votes and only if all these votes have the same outcome.
    * That way, two honest nodes will never decide for different outcomes.
    *
    * If `numberOfNodes = 3*numberOfFaults + 1`, then the size of a strong quorum is
    * `2*numberOfFaults + 1`.
    */
  def strongQuorumSize(nodes: Int): Int =
    if (nodes <= 3) nodes
    else {
      // We know that numberOfFaults <= (numberOfNodes - 1) / 3.
      // Hence, strongQuorumSize is the smallest integer strictly greater than 2/3*numberOfNodes - 1/6.
      // By doing a case distinction on `numberOfNodes % 3`, this can be simplified to:
      Math.ceil((nodes.toDouble * 2) / 3).toInt
    }

  /** A weak quorum contains at least one honest vote, provided faulty nodes vote only once. */
  def weakQuorumSize(nodes: Int): Int =
    numToleratedFaults(nodes) + 1

  def isStrongQuorumReached(nodes: Int, validVotes: Int): Boolean =
    validVotes >= strongQuorumSize(nodes)

  def isWeakQuorumReached(nodes: Int, validVotes: Int): Boolean =
    validVotes >= weakQuorumSize(nodes)

  // F as a function of Ns
  def numToleratedFaults(numberOfNodes: Int): Int =
    // N = 3f + 1
    // f = (N - 1) int_div 3
    (numberOfNodes - 1) / 3
}
