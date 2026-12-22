// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.server

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.protocol.SynchronizerParameters.MaxRequestSize
import com.digitalasset.canton.synchronizer.config.PublicServerConfig
import org.scalatest.wordspec.AnyWordSpec

class DynamicGrpcServerTest extends AnyWordSpec with BaseTest {

  "DynamicGrpcServer.maxInboundMessageSize" should {
    "prefer the configured override to the synchronizer parameter" in {
      val maxRequestSize = MaxRequestSize(NonNegativeInt.tryCreate(1000))
      val overridden =
        PublicServerConfig(overrideMaxRequestSize = Some(NonNegativeInt.tryCreate(500)))

      DynamicGrpcServer
        .maxInboundMessageSize(PublicServerConfig(), maxRequestSize)
        .unwrap shouldBe 1000
      DynamicGrpcServer.maxInboundMessageSize(overridden, maxRequestSize).unwrap shouldBe 500
    }
  }
}
