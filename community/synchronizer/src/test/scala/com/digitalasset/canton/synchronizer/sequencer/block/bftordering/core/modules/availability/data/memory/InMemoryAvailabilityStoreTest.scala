// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.memory

import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.availability.data.AvailabilityStoreTest
import com.digitalasset.canton.version.ProtocolVersion

class InMemoryAvailabilityStoreTest extends AvailabilityStoreTest {
  "InMemoryAvailabilityStore" should {
    ProtocolVersion.supported.foreach { protocolVersion =>
      behave like availabilityStore(
        () => new InMemoryAvailabilityStore(),
        protocolVersion = protocolVersion,
      )
    }
  }
}
