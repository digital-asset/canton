// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.party.acsreplication

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import org.scalatest.wordspec.AnyWordSpec

/** Ensure that contract ordinals requested by an untrusted target participant are rejected
  * gracefully instead of throwing and thereby failing the source participant's execution queue.
  */
class AcsReplicationSourceParticipantProcessorTest extends AnyWordSpec with BaseTest {

  private def sendUpToExclusive(currentExclusive: Long, requestedMaxInclusive: Long) =
    AcsReplicationSourceParticipantProcessor.contractOrdinalToSendUpToExclusive(
      NonNegativeLong.tryCreate(currentExclusive),
      NonNegativeLong.tryCreate(requestedMaxInclusive),
    )

  "AcsReplicationSourceParticipantProcessor.contractOrdinalToSendUpToExclusive" should {
    "convert a strictly increasing inclusive ordinal to an exclusive ordinal" in {
      sendUpToExclusive(0L, 0L).value shouldBe NonNegativeLong.one
      sendUpToExclusive(10L, 19L).value shouldBe NonNegativeLong.tryCreate(20L)
      sendUpToExclusive(0L, Long.MaxValue - 1).value shouldBe NonNegativeLong.maxValue
    }

    "reject an ordinal that is not strictly increasing" in {
      sendUpToExclusive(10L, 9L).left.value should include("not strictly increasing 9")
      sendUpToExclusive(10L, 0L).left.value should include("compared to previous ordinal 9")
    }

    "reject the maximum ordinal instead of overflowing" in {
      sendUpToExclusive(0L, Long.MaxValue).left.value should include("require a non-negative value")
      sendUpToExclusive(Long.MaxValue, Long.MaxValue).left.value should include(
        "require a non-negative value"
      )
    }
  }
}
