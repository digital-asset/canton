// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultEpochLength
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochLength,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology.NodeTopologyInfo
import com.digitalasset.canton.version.ProtocolVersion

object MembershipForTesting {

  def apply(
      myId: BftNodeId,
      otherNodes: Set[BftNodeId] = Set.empty,
      sequencingParameters: Option[SequencingParameters] = None,
      maxRequestPayloadBytes: NonNegativeInt =
        DynamicSynchronizerParameters.defaultMaxRequestSize.value,
      leaders: Option[Seq[BftNodeId]] = None,
      nodesTopologyInfos: Map[BftNodeId, NodeTopologyInfo] = Map.empty,
      epochLength: EpochLength = DefaultEpochLength,
      blacklistedNodes: Option[Seq[BftNodeId]] = None,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): Membership = {
    val orderingTopology = OrderingTopologyForTesting(
      otherNodes + myId,
      sequencingParameters,
      nodesTopologyInfos = nodesTopologyInfos,
      epochLength = epochLength,
      maxRequestPayloadBytes = maxRequestPayloadBytes,
    )
    val nodes = orderingTopology.sortedNodes
    Membership(
      myId,
      orderingTopology,
      leaders.getOrElse(nodes),
      blacklistedNodes.getOrElse(Seq.empty),
    )
  }

  def apply(
      myId: BftNodeId,
      orderingTopology: OrderingTopology,
  ): Membership =
    Membership(myId, orderingTopology, orderingTopology.sortedNodes, Seq.empty)
}
