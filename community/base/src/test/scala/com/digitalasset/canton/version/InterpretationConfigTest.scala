// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.version

import com.digitalasset.canton.protocol.LfInterpretationConfig
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.wordspec.AnyWordSpec

class InterpretationConfigTest extends AnyWordSpec with Matchers with TableDrivenPropertyChecks {

  "InterpretationConfig.forProtocolVersion" should {

    "be defined for all supported protocol versions" in {
      ProtocolVersion.supported.foreach(pv =>
        noException should be thrownBy
          InterpretationConfig.forProtocolVersion(pv)
      )
    }

    "not map stable protocol versions to dev LF versions" in {
      ProtocolVersion.stable.foreach { pv =>
        val config = InterpretationConfig.forProtocolVersion(pv)
        config should not be LfInterpretationConfig.Dev
        config.allowedLanguageVersions.filter(_.isDevVersion) shouldBe empty
      }
    }

    // The interpretation config of a stable protocol version must never change.
    // If this test fails, do not update it: add a new constant for a new protocol version instead.
    "not change for stable protocol versions" in {
      val cases = Table(
        ("protocol version", "allowed language versions", "error on key hash mismatch"),
        (ProtocolVersion.v36, List("2.1", "2.2", "2.3", "2.4"), false),
        (ProtocolVersion.v37, List("2.1", "2.2", "2.3", "2.4"), true),
        (ProtocolVersion.v38, List("2.1", "2.2", "2.3", "2.4"), true),
      )
      forAll(cases) { (pv, allowedVersions, errorOnMismatch) =>
        val config = InterpretationConfig.forProtocolVersion(pv)
        config.allowedLanguageVersions.map(_.pretty) shouldBe allowedVersions
        config.errorOnContractKeyHashMismatch shouldBe errorOnMismatch
      }
    }
  }
}
