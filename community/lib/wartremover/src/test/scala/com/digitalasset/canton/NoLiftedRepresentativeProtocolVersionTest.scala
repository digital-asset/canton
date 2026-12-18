// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates.
// Proprietary code. All rights reserved.

package com.digitalasset.canton

import com.digitalasset.canton.NoLiftedRepresentativeProtocolVersionTest.RpvClass
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.wartremover.test.WartTestTraverser

final class NoLiftedRepresentativeProtocolVersionTest extends AnyWordSpec with Matchers {

  private def assertErrors(result: WartTestTraverser.Result, expected: Int): Assertion = {
    result.errors.length shouldBe expected
    result.errors.foreach(_ should include(NoLiftedRepresentativeProtocolVersion.message))
    succeed
  }

  "NoLiftedRepresentativeProtocolVersion" should {
    "detect calls to .representative on LiftedRepresentativeProtocolVersion" in {
      val result = WartTestTraverser(NoLiftedRepresentativeProtocolVersion) {
        RpvClass().representative
      }
      assertErrors(result, 1)
    }

    "allow other calls" in {
      val result = WartTestTraverser(NoLiftedRepresentativeProtocolVersion) {
        RpvClass().other
      }
      assertErrors(result, 0)
    }
  }
}

object NoLiftedRepresentativeProtocolVersionTest {

  /** Stand-in for the real `RepresentativeProtocolVersion`, which this project cannot depend on.
    */
  sealed trait RepresentativeProtocolVersion {
    def representative: Int = 42
    def other: Int = 42
  }

  final case class RpvClass() extends RepresentativeProtocolVersion

}
