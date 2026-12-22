// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton

import com.digitalasset.canton.version.ReleaseVersion

/** For each (major, minor) the latest release (inclusive) that can be used for continuity tests
  * than might need to be fixed upon a release.
  *
  * The table is bumped by the release process.
  */
object ContinuityTestsVersionCap {
  // DO NOT CHANGE THE FORMAT OF THIS TABLE AS IT IS CHANGED BY PROPOSE.SH SCRIPT OF PREVIOUS VERSIONS
  val majorMinorCap: Map[(Int, Int), ReleaseVersion] = Map(
    (3, 4) -> ReleaseVersion(3, 4, 11),
    (3, 5) -> ReleaseVersion(3, 5, 19),
    (3, 6) -> ReleaseVersion(3, 6, 4),
    (3, 7) -> ReleaseVersion(3, 7, 7),
    (3, 8) -> ReleaseVersion(3, 8, 1),
  )
}
