// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.daml.lf
package speedy
package gas

import com.daml.scalautil.Statement.discard
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class GasMeterTest extends AnyWordSpec with Matchers {

  "GasMeter" should {

    "start at zero" in {
      GasMeter.Empty.total shouldBe 0L
    }

    "add up charges" in {
      GasMeter.Empty.charge(3L).charge(0L).charge(4L).total shouldBe 7L
    }

    "leave the charged meter unchanged" in {
      val meter = GasMeter.Empty.charge(3L)
      discard(meter.charge(4L))
      meter.total shouldBe 3L
    }
  }
}
