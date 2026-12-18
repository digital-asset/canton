// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import com.digitalasset.canton.participant.protocol.messages.{AcsCommitmentState, ComputedAcsDigest}
import org.scalatest.Inside
import org.scalatest.matchers.should.Matchers

trait CommitmentInspectionUtils { self: Matchers with Inside =>

  protected def assertComputedAcsDigestsMatch(
      computedDigests1: Seq[ComputedAcsDigest],
      computedDigests2: Seq[ComputedAcsDigest],
  ): Unit = {
    val allPairs = for {
      digest1 <- computedDigests1
      digest2 <- computedDigests2
      if digest1.validity.tryToCommitmentPeriod.overlaps(digest2.validity.tryToCommitmentPeriod)
    } yield (digest1, digest2)

    allPairs should not be empty

    allPairs.foreach { case (d1, d2) =>
      withClue(
        s"Computed digests $d1 and $d2 with overlapping periods should have the same digest"
      )(
        d1.digestHash shouldBe d2.digestHash
      )
    }
  }

  protected def assertAcsDigestStatesMatch(
      acsDigestStates1: Seq[AcsCommitmentState],
      acsDigestStates2: Seq[AcsCommitmentState],
  ): Unit = {
    val allPairs = for {
      state1 <- acsDigestStates1
      state2 <- acsDigestStates2
      if state1.validity.tryToCommitmentPeriod.overlaps(state2.validity.tryToCommitmentPeriod)
    } yield (state1, state2)

    allPairs should not be empty

    allPairs.foreach { case (s1, s2) =>
      withClue(s"ACS digest states $s1 and $s2 should be match with the same digest hash") {
        inside((s1.state, s2.state)) {
          case (
                AcsCommitmentState.State.Match(digestHash1),
                AcsCommitmentState.State.Match(digestHash2),
              ) =>
            digestHash1 shouldBe digestHash2
        }
      }
    }
  }

  protected def assertAcsDigestStatesContainMismatch(
      acsDigestStates: Seq[AcsCommitmentState]
  ): Unit =
    withClue("ACS digest state with mismatch should be found") {
      val mismatch = acsDigestStates.collectFirst {
        case AcsCommitmentState(_, _, AcsCommitmentState.State.Mismatch(_, _)) =>
      }

      mismatch should not be empty
    }

}
