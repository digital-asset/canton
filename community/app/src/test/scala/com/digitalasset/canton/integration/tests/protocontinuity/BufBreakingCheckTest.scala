// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.protocontinuity

import better.files.File
import com.digitalasset.canton.BaseTest
import org.scalatest.wordspec.AnyWordSpec

final class BufBreakingCheckTest extends AnyWordSpec with BaseTest {

  // sbt may run tests from a subproject directory; walk up to the repo root
  private val repoRoot: File =
    Iterator
      .iterate(File(".").path.toAbsolutePath.normalize)(_.getParent)
      .takeWhile(_ != null)
      .map(File(_))
      .find(dir => (dir / "protobuf-continuity-check").isDirectory)
      .getOrElse(sys.error("Repository root not found"))

  private val casesDir =
    repoRoot / "community/common/src/test/protobuf/com/digitalasset/canton/test/protocontinuity/breaking"
  private val backwards = repoRoot / "protobuf-continuity-check/backwards-buf.yaml"

  "BufBreakingCheck" should {
    "run buf on adding_field_protocol_alpha" in {
      val result =
        BufBreakingCheck.check(casesDir / "adding_field_protocol_alpha", backwards, repoRoot)
      result.value shouldBe BufBreakingCheck.Result(Seq.empty)
    }

    "report a deleted field when start and finish are swapped" in {
      val original = casesDir / "adding_field_protocol_alpha"
      File.temporaryDirectory("swapped-case-") { swapped =>
        (original / "finish").copyTo(swapped / "start")
        (original / "start").copyTo(swapped / "finish")
        val result = BufBreakingCheck.check(swapped, backwards, repoRoot)
        inside(result) { case Right(BufBreakingCheck.Result(breaking)) =>
          breaking.loneElement should include("was deleted")
        }
      }
    }
  }
}
