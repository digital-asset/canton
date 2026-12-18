// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology

import com.digitalasset.canton.crypto.{Fingerprint, TestSignatures}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.crypto.FingerprintKeyId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.OrderingTopologyForTesting
import org.scalatest.wordspec.AnyWordSpec

class OrderingTopologyTest extends AnyWordSpec with BftSequencerBaseTest {
  import OrderingTopologyTest.*

  "The ordering topology" should {
    "consider a node and key authorized" when {
      "both the node and the key are in the topology" in {

        val topology = OrderingTopologyForTesting(Set(aNode))
        topology.isAuthorized(
          aNode,
          FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey),
        ) shouldBe true
      }
    }
  }

  "The ordering topology" should {
    "consider a node and key unauthorized" when {

      "the node is not in the topology" in {

        val topology = OrderingTopologyForTesting(Set())
        topology.isAuthorized(
          aNode,
          FingerprintKeyId.toBftKeyId(TestSignatures.noSignature.authorizingLongTermKey),
        ) shouldBe false
      }

      "the node is in the topology but the key is not" in {

        val topology = OrderingTopologyForTesting(Set(aNode))
        topology.isAuthorized(
          aNode,
          FingerprintKeyId.toBftKeyId(Fingerprint.tryFromString("not-in-topology")),
        ) shouldBe false
      }
    }
  }
}
object OrderingTopologyTest {
  private val aNode = BftNodeId("ANode")
}
