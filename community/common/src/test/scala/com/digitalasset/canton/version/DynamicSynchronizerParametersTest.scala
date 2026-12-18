// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.version

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.protocol.{
  DynamicSynchronizerParameters,
  OnboardingRestriction,
  SynchronizerParameters,
}
import com.digitalasset.canton.time.{NonNegativeFiniteDuration, PositiveSeconds}
import org.scalatest.wordspec.AnyWordSpec

import java.time.Duration

final class DynamicSynchronizerParametersTest extends AnyWordSpec with BaseTest {
  "DynamicSynchronizerParameters" should {
    "not overflow when creating" in {
      val oneSecond = PositiveSeconds
        .create(Duration.ofSeconds(1))
        .getOrElse(fail("Failed to create PositiveSeconds"))
      val aNonNegativeFiniteDuration = NonNegativeFiniteDuration(oneSecond)
      val aMaxRequestSize = SynchronizerParameters.MaxRequestSize(NonNegativeInt.one)
      noException should be thrownBy {
        val result = DynamicSynchronizerParameters.create(
          confirmationResponseTimeout = aNonNegativeFiniteDuration,
          mediatorReactionTimeout = aNonNegativeFiniteDuration,
          assignmentExclusivityTimeout = aNonNegativeFiniteDuration,
          ledgerTimeRecordTimeTolerance = aNonNegativeFiniteDuration,
          mediatorDeduplicationTimeout = NonNegativeFiniteDuration.MaxValue,
          reconciliationInterval = oneSecond,
          maxRequestSize = aMaxRequestSize,
          sequencerAggregateSubmissionTimeout = aNonNegativeFiniteDuration,
          trafficControl = None,
          onboardingRestriction = OnboardingRestriction.RestrictedOpen,
          acsCommitmentsCatchUpParameters = None,
          participantSynchronizerLimits =
            DynamicSynchronizerParameters.defaultParticipantSynchronizerLimits,
          preparationTimeRecordTimeTolerance = NonNegativeFiniteDuration.MaxValue,
        )(DynamicSynchronizerParameters.protocolVersionRepresentativeFor(testedProtocolVersion))

        result should be a Symbol("Left")
      }
    }
  }
}
