// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology

import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.crypto.TestSignatures
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.crypto.FingerprintKeyId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.DefaultEpochLength
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.integration.canton.topology.TopologyActivationTime
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochLength,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopology.NodeTopologyInfo
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.TestBootstrapTopologyActivationTime
import com.digitalasset.canton.version.ProtocolVersion

object OrderingTopologyForTesting {
  // Key of the placeholder signature used in tests.
  private val TestKeyFingerprint = TestSignatures.noSignature.authorizingLongTermKey

  def apply(
      nodes: Set[BftNodeId],
      sequencingParameters: Option[SequencingParameters] = None,
      activationTime: TopologyActivationTime = TestBootstrapTopologyActivationTime,
      areTherePendingCantonTopologyChanges: Option[Boolean] = Some(false),
      nodesTopologyInfos: Map[BftNodeId, NodeTopologyInfo] = Map.empty,
      epochLength: EpochLength = DefaultEpochLength,
      // No decompression bound needed: test-only constructor.
      maxRequestPayloadBytes: NonNegativeInt =
        DynamicSynchronizerParameters.defaultMaxRequestSize.value,
  )(implicit synchronizerProtocolVersion: ProtocolVersion): OrderingTopology =
    OrderingTopology(
      nodes.view.map { node =>
        node -> nodesTopologyInfos.getOrElse(
          node,
          NodeTopologyInfo(
            keyIds = Set(FingerprintKeyId.toBftKeyId(TestKeyFingerprint))
          ),
        )
      }.toMap,
      epochLength,
      sequencingParameters.getOrElse(SequencingParameters.Default),
      maxRequestPayloadBytes,
      activationTime,
      areTherePendingCantonTopologyChanges,
    )
}
