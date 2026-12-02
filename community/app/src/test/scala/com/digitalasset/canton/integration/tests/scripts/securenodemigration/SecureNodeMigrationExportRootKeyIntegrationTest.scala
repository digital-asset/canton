// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import com.digitalasset.canton.crypto.SigningPublicKey
import com.digitalasset.canton.integration.plugins.UseH2
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import monocle.macros.syntax.lens.*

import scala.sys.process.{Process, ProcessLogger}

/** Exports the root namespace key of the old node (`participant1`) with `export-root-key.canton`,
  * to keep it offline.
  */
final class SecureNodeMigrationExportRootKeyIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {

  registerPlugin(new UseH2(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P1_S1M1
      // The root key is downloaded from the node
      .addConfigTransform(_.focus(_.parameters.enableKeyDownload).replace(true))

  private def exportRootKey(
      file: java.io.File = rootKeyFile.toJava,
      password: Option[String] = Some(rootKeyPassword),
  )(implicit env: TestConsoleEnvironment): Either[String, Unit] =
    runConsoleScript(
      "export-root-key.canton",
      (Seq(
        "NODE_NAME" -> oldNode.name,
        "ROOT_KEY_FILE" -> file.getAbsolutePath,
      ) ++ password.map("ROOT_KEY_PASSWORD" -> _))*
    ).left.map(_.toString)

  private def rootPublicKey(implicit env: TestConsoleEnvironment): Array[Byte] =
    oldNode.keys.secret
      .list(filterFingerprint = oldNode.namespace.fingerprint.unwrap)
      .loneElement
      .publicKey
      .asInstanceOf[SigningPublicKey]
      .toProtoV30
      .fold(err => fail(s"Can't serialize the public key: $err"), _.publicKey.toByteArray)

  /** The public key that openssl derives from the exported file, or None if it can't read it */
  private def publicKeyOf(file: better.files.File, password: String): Option[Array[Byte]] = {
    val publicKey = tmpDir / "derived-public-key.der"
    publicKey.delete(swallowIOExceptions = true)
    val code = Process(
      Seq(
        "openssl",
        "pkey",
        "-in",
        file.pathAsString,
        "-passin",
        s"pass:$password",
        "-pubout",
        "-outform",
        "DER",
        "-out",
        publicKey.pathAsString,
      )
    ).!(ProcessLogger(_ => ()))
    Option.when(code == 0)(publicKey.byteArray)
  }

  "Exporting the root key of a node with the script" should {

    "refuse to run without a passphrase" in { implicit env =>
      exportRootKey(password = None).swap.getOrElse("") should include(
        "Environment variable ROOT_KEY_PASSWORD is not set"
      )
      rootKeyFile.exists shouldBe false
    }

    "write the root key as an encrypted PKCS#8 file that gives back the public key of the node" in {
      implicit env =>
        exportRootKey() shouldBe Right(())

        rootKeyFile.exists shouldBe true
        // it is a standard encrypted PKCS#8 file: nothing but the passphrase is needed to read it
        rootKeyFile.contentAsString should startWith("-----BEGIN ENCRYPTED PRIVATE KEY-----")
        publicKeyOf(rootKeyFile, rootKeyPassword).value shouldBe rootPublicKey
        // and it is useless without the passphrase
        publicKeyOf(rootKeyFile, "not-the-passphrase") shouldBe None
        // no temporary file is left next to it
        rootKeyFile.parent.list.map(_.name).toSeq shouldBe Seq(rootKeyFile.name)
    }

    "leave the key in the node" in { implicit env =>
      oldNode.keys.secret
        .list(filterFingerprint = oldNode.namespace.fingerprint.unwrap) should have size 1
    }

    "never overwrite an existing file" in { implicit env =>
      val before = rootKeyFile.byteArray
      exportRootKey().swap.getOrElse("") should include("already exists")
      rootKeyFile.byteArray shouldBe before
    }

    "have a console command that gives an encrypted PKCS#8 key, and only of a signing key" in {
      implicit env =>
        val pem = oldNode.keys.secret
          .download_signing_private_key_pkcs8_encrypted(
            oldNode.namespace.fingerprint,
            rootKeyPassword,
          )
        // an encrypted PKCS#8 that openssl reads with the password, and nothing in clear text
        pem should startWith("-----BEGIN ENCRYPTED PRIVATE KEY-----")
        val file = tmpDir / "from-command.pem.enc"
        file.write(pem)
        publicKeyOf(file, rootKeyPassword).value shouldBe rootPublicKey
        publicKeyOf(file, "not-the-passphrase") shouldBe None

        val encryptionKey = oldNode.keys.secret.generate_encryption_key(name = "not-signing")
        assertThrowsAndLogsCommandFailures(
          oldNode.keys.secret.download_signing_private_key_pkcs8_encrypted(
            encryptionKey.fingerprint,
            rootKeyPassword,
          ),
          _.errorMessage should include("is not a signing key"),
        )
    }

    "refuse a node that doesn't exist, and leave no directory behind" in { implicit env =>
      val file = offlineDir / "new-directory" / "nobody.pem.enc"
      runConsoleScript(
        "export-root-key.canton",
        "NODE_NAME" -> "nobody",
        "ROOT_KEY_PASSWORD" -> rootKeyPassword,
        "ROOT_KEY_FILE" -> file.pathAsString,
      ).left.map(_.toString).swap.getOrElse("") should include("No node named nobody")
      file.parent.exists shouldBe false
    }
  }
}
