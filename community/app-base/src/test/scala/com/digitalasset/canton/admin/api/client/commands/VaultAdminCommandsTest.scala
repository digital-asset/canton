// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.commands

import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class VaultAdminCommandsTest extends AnyWordSpec with Matchers {

  private val password = "hunter2-very-secret"

  "VaultAdminCommands" should {
    "not reveal the password of ExportKeyPair" in {
      val cmd = VaultAdminCommands.ExportKeyPair(
        Fingerprint.tryFromString("1220" + "ab" * 32),
        ProtocolVersion.latest,
        Some(password),
      )
      cmd.toString should (not include password and include("<redacted>"))
      VaultAdminCommands
        .ExportKeyPair(cmd.fingerprint, cmd.protocolVersion, None)
        .toString should include("password=None")
    }

    "not reveal the password or the key of ImportKeyPair" in {
      val cmd = VaultAdminCommands.ImportKeyPair(
        ByteString.copyFromUtf8("private-key-material"),
        Some("name"),
        Some(password),
      )
      cmd.toString should (not include password and not include "private-key-material" and
        include("<redacted"))
    }
  }
}
