// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.util

import com.digitalasset.canton.integration.util.S3Synchronization.{DumpData, checkVersionsList}
import com.digitalasset.canton.version.ReleaseVersion
import com.digitalasset.canton.{BaseTest, ContinuityTestsVersionCap}
import org.scalatest.wordspec.AnyWordSpec

final class S3SynchronizationTest extends AnyWordSpec with BaseTest {
  "checkVersionsList" should {
    "check for missing keys in ContinuityTestsVersionCap" in {
      val majorMinor = (Int.MaxValue, 0)

      def withPatch(i: Int) = DumpData(i.toString, ReleaseVersion(Int.MaxValue, 0, i))

      // No entry is allowed as long as the latest patch is < 2
      checkVersionsList(Map(majorMinor -> List(withPatch(0)))).value
      checkVersionsList(Map(majorMinor -> List(withPatch(0), withPatch(1)))).value
      checkVersionsList(Map(majorMinor -> List(withPatch(1)))).value

      checkVersionsList(Map(majorMinor -> List(withPatch(2)))).left.value
      checkVersionsList(Map(majorMinor -> List(withPatch(100)))).left.value
    }

    "check that ContinuityTestsVersionCap is not lagging behind by more than 1 patch version" in {
      val major = 3
      val minor = 7
      val majorMinor = (major, minor) // Table contains interesting data
      def withPatch(i: Int) = DumpData(i.toString, ReleaseVersion(major, minor, i))

      val cap = ContinuityTestsVersionCap.majorMinorCap(majorMinor)
      val capPatch = cap.patch

      checkVersionsList(Map(majorMinor -> List(withPatch(capPatch)))).value
      checkVersionsList(Map(majorMinor -> List(withPatch(capPatch + 1)))).value
      checkVersionsList(Map(majorMinor -> List(withPatch(capPatch), withPatch(capPatch + 1)))).value

      checkVersionsList(
        Map(
          majorMinor -> List(withPatch(capPatch), withPatch(capPatch + 1), withPatch(capPatch + 2))
        )
      ).left.value
    }
  }
}
