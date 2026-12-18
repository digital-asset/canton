// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.util

import com.digitalasset.canton.integration.util.S3Synchronization.{
  DumpData,
  checkVersionsList,
  filterVersionList,
}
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

  "filterVersionList" should {
    // Allows to write test cases easily
    def toDumpData(version: String): DumpData = {
      val r = "^([0-9]+).([0-9]+).([0-9]+)$".r

      version match {
        case r(major, minor, patch) =>
          DumpData(version, ReleaseVersion(major.toInt, minor.toInt, patch.toInt))
        case _ => fail(s"Unable to parse $version as a release version")
      }
    }

    "take version cap flag into account" in {
      val major = 3
      val minor = 7
      val majorMinor = (major, minor) // Table contains interesting data
      def withPatch(i: Int) = DumpData(i.toString, ReleaseVersion(major, minor, i))

      val cap = ContinuityTestsVersionCap.majorMinorCap(majorMinor)
      val capPatch = cap.patch

      def check(patches: List[Int], applyVersionCap: Boolean) =
        filterVersionList(Int.MaxValue, Int.MaxValue, applyVersionCap = applyVersionCap)(
          patches.map(withPatch)
        ).map(_.version.patch)

      check(List(capPatch, capPatch + 1), applyVersionCap = true) shouldBe
        // capPatch+1 is dropped because of the cap
        List(capPatch)

      check(List(capPatch, capPatch + 1), applyVersionCap = false) shouldBe
        // No cap -> nothing is dropped
        List(capPatch, capPatch + 1)

      check(
        List(capPatch - 1, capPatch, capPatch + 1),
        applyVersionCap = true,
      ) shouldBe
        // capPatch+1 is dropped because of the cap
        List(capPatch - 1, capPatch)

      check(
        List(capPatch - 1, capPatch, capPatch + 1),
        applyVersionCap = false,
      ) shouldBe
        // No cap -> nothing is dropped
        List(capPatch - 1, capPatch, capPatch + 1)
    }

    "take number of minors into account" in {
      def check(numberOfMinors: Int)(versions: String*): Set[String] = {
        val dumpData: List[DumpData] = versions.toList.map(toDumpData)

        filterVersionList(
          numberOfMinors = numberOfMinors,
          patchesPerMinor = Int.MaxValue,
          // Keeps filtering independent of the current version
          applyVersionCap = false,
          onlyPreviousVersions = false,
        )(dumpData).map(_.version.fullVersion).toSet
      }

      val current = ReleaseVersion.current.copy(optSuffix = None).fullVersion

      check(numberOfMinors = 1)("3.7.1") shouldBe Set("3.7.1")
      // Adding current to check that the answer still includes the old version
      check(numberOfMinors = 1)("3.7.1", current) shouldBe Set("3.7.1", current)

      check(numberOfMinors = 1)("3.7.1", "3.7.2", "3.6.1") shouldBe Set("3.7.1", "3.7.2")
      check(numberOfMinors = 2)("3.7.1", "3.7.2", "3.6.1") shouldBe Set("3.7.1", "3.7.2", "3.6.1")
      check(numberOfMinors = 2)("3.7.1", "3.7.2", "3.6.1", current) shouldBe Set(
        "3.7.1",
        "3.7.2",
        "3.6.1",
        current,
      )
    }

    "take the patches per minor into account" in {
      def check(patchesPerMinor: Int)(versions: String*): Set[String] = {
        val dumpData: List[DumpData] = versions.toList.map(toDumpData)

        filterVersionList(
          numberOfMinors = Int.MaxValue,
          patchesPerMinor = patchesPerMinor,
          // Keeps filtering independent of the current version
          applyVersionCap = false,
          onlyPreviousVersions = false,
        )(dumpData).map(_.version.fullVersion).toSet
      }

      check(patchesPerMinor = 1)("3.7.1", "3.7.2") shouldBe Set("3.7.2")
      check(patchesPerMinor = 2)("3.7.1", "3.7.2") shouldBe Set("3.7.1", "3.7.2")
      check(patchesPerMinor = 2)("3.7.1", "3.7.2", "3.8.1") shouldBe Set("3.7.1", "3.7.2", "3.8.1")
    }

    "limits on patches and minors work together" in {
      def check(patchesPerMinor: Int, numberOfMinors: Int)(versions: String*): Set[String] = {
        val dumpData: List[DumpData] = versions.toList.map(toDumpData)

        filterVersionList(
          numberOfMinors = numberOfMinors,
          patchesPerMinor = patchesPerMinor,
          // Keeps filtering independent of the current version
          applyVersionCap = false,
          onlyPreviousVersions = false,
        )(dumpData).map(_.version.fullVersion).toSet
      }

      val allVersions = Seq(
        "3.7.1",
        "3.7.2",
        "3.7.3",
        "3.7.4",
        "3.8.0",
        "3.8.1",
        "3.8.2",
      )

      check(patchesPerMinor = 3, numberOfMinors = 2)(
        allVersions*
      ) shouldBe Set("3.7.2", "3.7.3", "3.7.4", "3.8.0", "3.8.1", "3.8.2")

      check(patchesPerMinor = 2, numberOfMinors = 2)(
        allVersions*
      ) shouldBe Set("3.7.3", "3.7.4", "3.8.1", "3.8.2")

      check(patchesPerMinor = 2, numberOfMinors = 1)(
        allVersions*
      ) shouldBe Set("3.8.1", "3.8.2")

      check(patchesPerMinor = 1, numberOfMinors = 1)(
        allVersions*
      ) shouldBe Set("3.8.2")
    }
  }
}
