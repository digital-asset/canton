// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.participant.store.SynchronizerConnectionConfigStore.*
import org.scalatest.wordspec.AnyWordSpec

class ParticipantNodeBootstrapTest extends AnyWordSpec with BaseTest {

  "needsAcsCommitmentProcessing" should {
    def needs(statuses: Status*): Boolean =
      ParticipantNodeBootstrap.needsAcsCommitmentProcessing(statuses)

    "be true for an active synchronizer" in {
      needs(Active) shouldBe true
    }

    "be false for a synchronizer without configs" in {
      needs() shouldBe false
    }

    "be false for a synchronizer that was migrated away from" in {
      needs(Inactive) shouldBe false
      needs(Inactive, Inactive) shouldBe false
    }

    "be true during a migration or a logical synchronizer upgrade" in {
      needs(HardMigratingSource) shouldBe true
      needs(HardMigratingTarget) shouldBe true
      needs(LsuSource, LsuTarget) shouldBe true
      needs(Inactive, LsuSource, LsuTarget) shouldBe true
      needs(Inactive, Active) shouldBe true
    }
  }
}
