// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import com.digitalasset.canton.crypto.kms.mock.v1.MockKmsDriverFactory.mockKmsDriverName
import com.digitalasset.canton.integration.plugins.{
  EncryptedPrivateStoreStatus,
  UseBftSequencer,
  UseKmsDriver,
  UsePostgres,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
}
import monocle.macros.syntax.lens.*

/** `export-root-key.canton` can't export the root key of a node whose keys are in a KMS, which
  * doesn't give out private keys
  */
final class SecureNodeMigrationExportRootKeyKmsIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {

  registerPlugin(
    new UseKmsDriver(
      nodes = Set("participant1"),
      enableEncryptedPrivateStore = EncryptedPrivateStoreStatus.Disable,
      driverName = mockKmsDriverName,
      timeouts = timeouts,
      loggerFactory = loggerFactory,
    )
  )
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1_S1M1
      .addConfigTransform(_.focus(_.parameters.enableKeyDownload).replace(true))

  "Exporting the root key of a node with its keys in a KMS" should {

    "be refused, and write nothing" in { implicit env =>
      oldNode.keys.secret
        .list(filterFingerprint = oldNode.namespace.fingerprint.unwrap)
        .loneElement
        .kmsKeyId should not be empty

      runConsoleScript(
        "export-root-key.canton",
        "NODE_NAME" -> oldNode.name,
        "ROOT_KEY_PASSWORD" -> rootKeyPassword,
        "ROOT_KEY_FILE" -> rootKeyFile.pathAsString,
      ).left.map(_.toString).swap.getOrElse("") should include("is a KMS key")
      rootKeyFile.exists shouldBe false
    }
  }
}
