// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.nightly.topology

import com.digitalasset.canton.integration.tests.nightly.topology.CantonNetworkRecentTopologyIntegrationTest.failIfEmpty
import com.digitalasset.canton.{BaseTest, HasActorSystem, HasExecutionContext}
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.{Sink, Source}
import org.scalatest.wordspec.AnyWordSpec

class FailIfEmptyTopologySnapshotTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext
    with HasActorSystem {

  "failIfEmpty" should {
    // A snapshot that reads no transactions must fail the nightly. It passed silently before.
    "fail an empty snapshot" in {
      val result = failIfEmpty(Source.empty[Int]: Source[Int, NotUsed]).runWith(Sink.seq)
      result.failed.futureValue.getMessage shouldBe "Topology snapshot contained no transactions"
    }

    // The nightly failed on DevNet, because the guard failed the stream even if it had elements.
    "pass a non-empty snapshot unchanged" in {
      val result = failIfEmpty(Source(List(1, 2, 3)): Source[Int, NotUsed]).runWith(Sink.seq)
      result.futureValue shouldBe Seq(1, 2, 3)
    }
  }
}
