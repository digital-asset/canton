// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.service

import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.buildinfo.BuildInfo
import com.digitalasset.canton.synchronizer.service.HandshakeValidator
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}
import io.grpc.Status
import io.grpc.Status.Code
import org.scalatest.wordspec.AsyncWordSpec

final class HandshakeValidatorTest extends AsyncWordSpec with BaseTest {

  "HandshakeValidator" should {
    "happy path" in {

      val tested = testedProtocolVersion.v

      // success because both support tested protocol version
      HandshakeValidator
        .clientIsCompatible(
          serverProtocolVersion = testedProtocolVersion,
          Seq(tested),
          minClientVersionP = None,
          Some(BuildInfo.version),
          disableReleaseVersionHandshakeCheck = false,
          minimumClientBinaryVersion = Map.empty,
        )
        .value shouldBe ()
    }

    "succeed even if one client version is unknown to the server" in {
      val unknownProtocolVersion = 42000
      val tested = testedProtocolVersion.v

      // success because both support tested protocol version
      HandshakeValidator
        .clientIsCompatible(
          serverProtocolVersion = testedProtocolVersion,
          Seq(tested, unknownProtocolVersion),
          minClientVersionP = None,
          Some(BuildInfo.version),
          disableReleaseVersionHandshakeCheck = false,
          minimumClientBinaryVersion = Map.empty,
        )
        .value shouldBe ()

      // failure: no common pv
      val status = HandshakeValidator
        .clientIsCompatible(
          serverProtocolVersion = testedProtocolVersion,
          Seq(unknownProtocolVersion),
          minClientVersionP = None,
          Some(BuildInfo.version),
          disableReleaseVersionHandshakeCheck = false,
          minimumClientBinaryVersion = Map.empty,
        )
        .left
        .value

      status.getDescription shouldBe s"The protocol version required by the server ($testedProtocolVersion) is not among the supported protocol versions by the client: 42000. "
      status.getCode shouldBe Status.INVALID_ARGUMENT.getCode
      status.getCause shouldBe null
    }

    "take minimum protocol version into account" in {
      if (testedProtocolVersion.isStable) {
        val tested = testedProtocolVersion.v

        // testedProtocolVersion is lower than minimum protocol version
        val status = HandshakeValidator
          .clientIsCompatible(
            serverProtocolVersion = testedProtocolVersion,
            Seq(tested),
            minClientVersionP = Some(42),
            Some(BuildInfo.version),
            disableReleaseVersionHandshakeCheck = false,
            minimumClientBinaryVersion = Map.empty,
          )
          .left
          .value

        status.getDescription shouldBe s"The version required by the synchronizer ($testedProtocolVersion) is lower than the minimum version configured by the participant (42).  "
        status.getCode shouldBe Code.INVALID_ARGUMENT
        status.getCause shouldBe null
      } else succeed
    }
  }

  "bail on mismatching binaries on dev pv" in {
    // testedProtocolVersion is lower than minimum protocol version
    val status = HandshakeValidator
      .clientIsCompatible(
        serverProtocolVersion = ProtocolVersion.dev,
        Seq(Int.MaxValue),
        minClientVersionP = Some(22),
        Some("1.4.2-wurst-salat"),
        disableReleaseVersionHandshakeCheck = false,
        minimumClientBinaryVersion = Map.empty,
      )
      .left
      .value

    status.getDescription should include(
      "The server version is running an unstable protocol version dev which requires both client"
    )

  }

  "bail if connection doesn't include a binary" in {
    // testedProtocolVersion is lower than minimum protocol version
    HandshakeValidator
      .clientIsCompatible(
        serverProtocolVersion = ProtocolVersion.latest,
        clientVersionsP = Seq(ProtocolVersion.latest.v),
        minClientVersionP = Some(ProtocolVersion.latest.v - 1),
        clientBinaryVersion = Some(ReleaseVersion.current.toProtoPrimitive),
        disableReleaseVersionHandshakeCheck = false,
        minimumClientBinaryVersion = Map.empty,
      )
      .valueOrFail("Handshake should have succeeded")

    val status = HandshakeValidator
      .clientIsCompatible(
        serverProtocolVersion = ProtocolVersion.latest,
        clientVersionsP = Seq(ProtocolVersion.latest.v),
        minClientVersionP = Some(ProtocolVersion.latest.v - 1),
        clientBinaryVersion = None,
        disableReleaseVersionHandshakeCheck = false,
        minimumClientBinaryVersion = Map.empty,
      )
      .left
      .value

    status.getDescription should include(
      s"The server is running protocol ${ProtocolVersion.latest} and does not support clients with binary"
    )
  }

  "enforce minimum client binary versions only for the matching protocol" in {
    val pv = ProtocolVersion.latest
    val minimum = ReleaseVersion.tryCreate("3.6.1")
    val minimums = Map(pv -> minimum)
    def validate(
        version: String,
        thresholds: Map[ProtocolVersion, ReleaseVersion],
        disabled: Boolean = false,
    ) =
      HandshakeValidator.clientIsCompatible(
        pv,
        Seq(pv.v),
        None,
        Some(version),
        disabled,
        thresholds,
      )

    validate("3.6.0", minimums).left.value.getDescription should include(
      "minimum required is 3.6.1"
    )
    validate("3.6.1", minimums).value shouldBe ()
    validate("3.6.2", minimums).value shouldBe ()
    validate("3.6.2-security-fix", minimums).value shouldBe ()
    validate("3.6.0", Map(ProtocolVersion.dev -> minimum)).value shouldBe ()
    validate("3.6.0", minimums, disabled = true).value shouldBe ()
    validate("not-a-version", minimums).isLeft shouldBe true
  }
}
