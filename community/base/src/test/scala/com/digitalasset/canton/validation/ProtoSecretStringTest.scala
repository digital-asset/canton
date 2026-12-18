// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.validation

import com.digitalasset.canton.crypto.admin.v30
import com.digitalasset.canton.logging.pretty.CantonPrettyPrinter
import com.digitalasset.canton.version.ProtocolVersionValidation
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.{EitherValues, Inspectors}

class ProtoSecretStringTest extends AnyWordSpec with Matchers with EitherValues with Inspectors {

  private val password = "hunter2-very-secret"
  private val printer = new CantonPrettyPrinter(maxStringLength = 250, maxMessageLines = 1000)

  "ProtoSecretString" should {
    "not reveal the value in toString, show or the pretty printer" in {
      val secret = ProtoSecretString(password)
      secret.toString should (not include password and include("<redacted>"))
      secret.show should not include password
      printer.printAdHoc(secret) should not include password
    }

    "not reveal the value through the messages containing it" in {
      val exportRequest = v30.ExportKeyPairRequest(
        fingerprint = "fp",
        protocolVersion = 34,
        password = ProtoSecretString(password),
      )
      val importRequest = v30.ImportKeyPairRequest(
        keyPair = com.google.protobuf.ByteString.EMPTY,
        name = "name",
        password = ProtoSecretString(password),
      )
      forAll(Seq[Any](exportRequest, importRequest)) { message =>
        message.toString should (not include password and include("<redacted>"))
        printer.printAdHoc(message) should not include password
      }
    }

    "still hand the value to the validation and survive a wire round trip" in {
      val request =
        v30.ExportKeyPairRequest(fingerprint = "fp", protocolVersion = 34, password = password)
      val parsed = v30.ExportKeyPairRequest.parseFrom(request.toByteArray)
      ProtoValidation
        .validate(parsed.password, "password", ProtocolVersionValidation.AlwaysValidation)
        .value shouldBe password
    }

    "print an unset value as empty" in {
      ProtoSecretString("").toString should not include "<redacted>"
    }
  }
}
