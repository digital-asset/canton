// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.ledger.api.validation

import com.daml.ledger.api.v2.crypto as lapiCrypto
import com.digitalasset.canton.config.CryptoProvider
import com.digitalasset.canton.logging.NoLogging
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class CryptoValidatorTest extends AnyWordSpec with Matchers with EitherValues {

  "validateSigningAlgorithmSpec" should {
    "accept all signing algorithm specs supported by JCE" in {
      CryptoProvider.Jce.signingAlgorithms.supported.foreach { spec =>
        val specP = lapiCrypto.SigningAlgorithmSpec.fromValue(spec.toProtoEnum.value)
        CryptoValidator
          .validateSigningAlgorithmSpec(specP, "field")(NoLogging)
          .value shouldBe spec
      }
    }

    "reject an unspecified signing algorithm spec" in {
      CryptoValidator
        .validateSigningAlgorithmSpec(
          lapiCrypto.SigningAlgorithmSpec.SIGNING_ALGORITHM_SPEC_UNSPECIFIED,
          "field",
        )(NoLogging)
        .left
        .value
        .getMessage should include("not supported")
    }
  }
}
