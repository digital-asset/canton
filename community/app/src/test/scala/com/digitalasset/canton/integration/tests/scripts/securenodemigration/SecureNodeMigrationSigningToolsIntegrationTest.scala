// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import better.files.File
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{
  Fingerprint,
  Hash,
  Signature,
  SignatureFormat,
  SigningAlgorithmSpec,
  SigningKeyUsage,
  v30 as cryptoV30,
}
import com.digitalasset.canton.integration.plugins.UseH2
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.topology.transaction.{
  HostingParticipant,
  PartyToParticipant,
  TopologyChangeOp,
  TopologyTransaction,
}
import com.google.protobuf.ByteString
import monocle.macros.syntax.lens.*

import SecureNodeMigrationSigningToolsIntegrationTest.WrittenTransaction
import SecureNodeMigrationTestSupport.{KeyKind, TestKey}

object SecureNodeMigrationSigningToolsIntegrationTest {
  final case class WrittenTransaction(hex: String, hash: Hash)
}

/** The tools of the machine that holds a key, which run without any node:
  * `sign-topology-transaction.sh` signs a transaction that a node generated with a key that is a
  * file, `convert-signature.sh` turns what a signing provider (an HSM or a KMS) signed into the
  * same signature file, and `assemble-signed-transaction.sh` makes the signed transaction that a
  * node can load. They are tested with the root key of the old node (`participant1`), and with a
  * key of every kind that they support, which Canton verifies the signature of.
  *
  * The transactions to sign add the new node (`participant2`) as a host of a party. They are only
  * written to files, never submitted.
  */
final class SecureNodeMigrationSigningToolsIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecureNodeMigrationTestSupport {

  registerPlugin(new UseH2(loggerFactory))

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      // The root key is exported from the old node
      .addConfigTransform(_.focus(_.parameters.enableKeyDownload).replace(true))
      // The old node has a root key that the offline machine holds
      .withSetup { implicit env =>
        runConsoleScript(
          "export-root-key.canton",
          "NODE_NAME" -> oldNode.name,
          "ROOT_KEY_PASSWORD" -> rootKeyPassword,
          "ROOT_KEY_FILE" -> rootKeyFile.pathAsString,
        ).left.map(_.toString) shouldBe Right(())
      }
      // ML-DSA-65 is experimental: the nodes must allow it for Canton to verify its signatures
      .addConfigTransform(
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.crypto.enableExperimental).replace(true)
        )
      )

  private def dir: File = (tmpDir / "transactions").createDirectories()
  private def sigDir: File = (tmpDir / "signatures").createDirectories()

  private def hex(bytes: Array[Byte]): String = bytes.map("%02x".format(_)).mkString

  /** Writes `<name>.tx`, a transaction that adds the new node as a host of a party in a namespace
    */
  private def writeTransactionFor(name: String, namespace: Fingerprint)(implicit
      env: TestConsoleEnvironment
  ): WrittenTransaction = {
    val transaction = TopologyTransaction.tryCreate(
      TopologyChangeOp.Replace,
      PositiveInt.one,
      PartyToParticipant.tryCreate(
        PartyId.tryCreate(name, namespace),
        PositiveInt.one,
        Seq(HostingParticipant(oldNode.id, Submission), HostingParticipant(newNode.id, Submission)),
        None,
      ),
      testedProtocolVersion,
    )
    (dir / s"$name.tx").writeByteArray(transaction.getCryptographicEvidence.toByteArray)
    val hash = hex(transaction.hash.hash.getCryptographicEvidence.toByteArray)
    (dir / s"$name.hash").write(hash + "\n")
    WrittenTransaction(hash, transaction.hash.hash)
  }

  private def writeTransaction(name: String)(implicit env: TestConsoleEnvironment): String =
    writeTransactionFor(name, oldNode.namespace.fingerprint).hex

  // What Canton makes of a signature of each algorithm of the scripts
  private val algorithms = Map(
    "ed25519" -> (SigningAlgorithmSpec.Ed25519 -> SignatureFormat.Concat),
    "ecdsa256" -> (SigningAlgorithmSpec.EcDsaSha256 -> SignatureFormat.Der),
    "ecdsa384" -> (SigningAlgorithmSpec.EcDsaSha384 -> SignatureFormat.Der),
    "mldsa65" -> (SigningAlgorithmSpec.MlDsa65 -> SignatureFormat.Concat),
  )

  /** Canton, not the scripts, checks that the signature is of the transaction hash, by the key, in
    * the format and with the algorithm that the topology of a node accepts
    */
  private def verifyInCanton(hash: Hash, key: TestKey, signature: Signature)(implicit
      env: TestConsoleEnvironment
  ): Unit = {
    val (algorithmSpec, format) = algorithms(key.kind.algorithm)
    signature.authorizingLongTermKey shouldBe key.fingerprint
    signature.signingAlgorithmSpec shouldBe Some(algorithmSpec)
    signature.format shouldBe format
    oldNode.crypto.pureCrypto
      .verifySignature(hash, key.publicKey, signature, SigningKeyUsage.NamespaceOnly)
      .left
      .map(_.toString) shouldBe Right(())
  }

  /** The environment that puts a fake `tool` first on the `PATH` of a script. The fake runs `body`,
    * and then hands over to the real tool.
    */
  private def withFakeTool(tool: String, body: String): Seq[(String, String)] = {
    val dir = File.newTemporaryDirectory("fake-", Some(tmpDir))
    val fake = dir / tool
    fake.writeText(
      "#!/usr/bin/env bash\n" + body + "\nPATH=\"$REAL_PATH\" exec " + tool + " \"$@\"\n"
    )
    fake.toJava.setExecutable(true)
    val path = sys.env.getOrElse("PATH", "")
    Seq("PATH" -> s"${dir.pathAsString}:$path", "REAL_PATH" -> path)
  }

  private def safeName(kind: KeyKind): String = kind.label.replaceAll("[^A-Za-z0-9]", "")

  private def convertSignature(
      name: String,
      key: TestKey,
      signature: File,
      algorithm: String,
      extra: Seq[String] = Seq.empty,
      publicKey: Option[File] = None,
      output: Option[String] = None,
  ): (Int, String) =
    runShellScript("convert-signature.sh")(
      (Seq(
        "--transaction",
        (dir / s"$name.tx").pathAsString,
        "--public-key",
        publicKey.getOrElse(key.publicDer).pathAsString,
        "--raw-signature",
        signature.pathAsString,
        "--signature-algorithm",
        algorithm,
        "--output",
        (sigDir / output.getOrElse(name)).pathAsString,
      ) ++ extra)*
    )

  private def signTopologyTransaction(
      transaction: File,
      privateKey: File,
      output: String,
      expectedHash: String,
      extra: Seq[String] = Seq.empty,
      password: Seq[(String, String)] = Seq("KEY_PASSWORD" -> rootKeyPassword),
  ): (Int, String) =
    runShellScript("sign-topology-transaction.sh", password*)(
      (Seq(
        "--transaction",
        transaction.pathAsString,
        "--private-key",
        privateKey.pathAsString,
        "--expect-hash",
        expectedHash,
        "--output",
        (sigDir / output).pathAsString,
        "--yes",
      ) ++ extra)*
    )

  "The offline signing tools" should {

    "fail without writing a signature on bad input" in { implicit env =>
      writeTransaction("Alice").length should be > 0
      val tx = dir / "Alice.tx"
      val hash = (dir / "Alice.hash").contentAsString.trim

      // a transaction whose hash isn't the one that the online machine computed
      val (wrongHashCode, wrongHashOutput) =
        signTopologyTransaction(tx, rootKeyFile, "wrong-hash", "12" + "20" + "00" * 32)
      wrongHashCode should not be 0
      wrongHashOutput should include("is not the expected")

      // a hash that only starts like the real one, or goes on after it
      Seq("prefix" -> hash.dropRight(1), "longer" -> (hash + "0")).foreach { case (name, other) =>
        val (code, output) = signTopologyTransaction(tx, rootKeyFile, name, other)
        withClue(name)(code should not be 0)
        withClue(name)(output should include("is not the expected"))
      }

      // a key that the transaction doesn't mention
      val unrelated = tmpDir / "unrelated.pem.enc"
      openssl(
        "genpkey",
        "-algorithm",
        "ed25519",
        "-aes-256-cbc",
        "-pass",
        "pass:unrelated-password",
        "-out",
        unrelated.pathAsString,
      )
      val (unrelatedCode, unrelatedOutput) = signTopologyTransaction(
        tx,
        unrelated,
        "unrelated",
        hash,
        password = Seq("KEY_PASSWORD" -> "unrelated-password"),
      )
      unrelatedCode should not be 0
      unrelatedOutput should include("authorizes nothing")

      // a key whose fingerprint is in the name of a party of another namespace, which isn't the key's
      val embedded = newTestKey(keyKinds.head, "embedded")
      val embeddedEncrypted = tmpDir / "embedded.pem.enc"
      openssl(
        "pkcs8",
        "-topk8",
        "-v2",
        "aes-256-cbc",
        "-in",
        embedded.privateKey.pathAsString,
        "-passout",
        "pass:embedded-password",
        "-out",
        embeddedEncrypted.pathAsString,
      )
      val lookalike =
        writeTransactionFor(s"party${embedded.fingerprint.unwrap}", oldNode.namespace.fingerprint)
      val (embeddedCode, embeddedOutput) = signTopologyTransaction(
        dir / s"party${embedded.fingerprint.unwrap}.tx",
        embeddedEncrypted,
        "embedded",
        lookalike.hex,
        password = Seq("KEY_PASSWORD" -> "embedded-password"),
      )
      embeddedCode should not be 0
      embeddedOutput should include("authorizes nothing")

      // nobody checks the transaction with --yes and without its hash
      val (noHashCode, noHashOutput) = runShellScript(
        "sign-topology-transaction.sh",
        "KEY_PASSWORD" -> rootKeyPassword,
      )(
        "--transaction",
        tx.pathAsString,
        "--private-key",
        rootKeyFile.pathAsString,
        "--output",
        (sigDir / "no-hash").pathAsString,
        "--yes",
      )
      noHashCode should not be 0
      noHashOutput should include("--yes needs --expect-hash")

      // a hash of nothing but whitespace is no hash: it must not turn into "no check" with --yes
      val (blankCode, blankOutput) = signTopologyTransaction(tx, rootKeyFile, "blank-hash", " \t ")
      blankCode should not be 0
      blankOutput should include("expected transaction hash is empty")

      // an option without a value, and an output in a directory that doesn't exist
      runShellScript("sign-topology-transaction.sh")("--transaction")._2 should include(
        "Option '--transaction' needs a value"
      )
      val (dirCode, dirOutput) =
        signTopologyTransaction(tx, rootKeyFile, "missing-directory/alice", hash)
      dirCode should not be 0
      dirOutput should include("directory of --output")

      // a key that isn't encrypted
      val plain = tmpDir / "plain.pem"
      openssl("genpkey", "-algorithm", "ed25519", "-out", plain.pathAsString)
      val (plainCode, plainOutput) =
        signTopologyTransaction(tx, plain, "plain", hash, password = Nil)
      plainCode should not be 0
      plainOutput should include("is not an encrypted PKCS#8 private key")

      // a plain key followed by an encrypted one: openssl would read the plain key, the first of the file
      val mixed = tmpDir / "mixed.pem"
      mixed.writeText(plain.contentAsString + rootKeyFile.contentAsString)
      val (mixedCode, mixedOutput) =
        signTopologyTransaction(tx, mixed, "mixed", hash, password = Nil)
      mixedCode should not be 0
      mixedOutput should include("is not an encrypted PKCS#8 private key")

      // an algorithm that doesn't match the key
      val (mismatchCode, mismatchOutput) =
        signTopologyTransaction(
          tx,
          rootKeyFile,
          "mismatch",
          hash,
          Seq("--signature-algorithm", "ecdsa256"),
        )
      mismatchCode should not be 0
      mismatchOutput should include("doesn't match --signature-algorithm")

      // a file that isn't a transaction
      val garbage = tmpDir / "garbage.tx"
      garbage.writeText("not a transaction")
      val (garbageCode, garbageOutput) =
        signTopologyTransaction(garbage, rootKeyFile, "garbage", hash)
      garbageCode should not be 0
      garbageOutput should include("Failed to decode the transaction")
      garbageOutput should not include "Transaction hash:"

      // the wrong password for the key
      val (passwordCode, passwordOutput) = signTopologyTransaction(
        tx,
        rootKeyFile,
        "wrong-password",
        hash,
        password = Seq("KEY_PASSWORD" -> "not-the-passphrase"),
      )
      passwordCode should not be 0
      passwordOutput should include("Failed to read the private key")

      Seq(
        "wrong-hash",
        "unrelated",
        "plain",
        "embedded",
        "no-hash",
        "mismatch",
        "garbage",
        "wrong-password",
        "blank-hash",
        "prefix",
        "longer",
        "mixed",
      )
        .foreach { name =>
          (sigDir / s"$name.sig").exists shouldBe false
        }
    }

    "sign the transaction with the root key that it needs" in { implicit env =>
      val hash = (dir / "Alice.hash").contentAsString.trim
      val (code, output) = signTopologyTransaction(dir / "Alice.tx", rootKeyFile, "alice", hash)
      withClue(output)(code shouldBe 0)
      // what it shows is what the operator checks against what the online machine told
      output should include(hash)
      output should include(oldNode.namespace.fingerprint.unwrap)
      output should include(newNode.id.uid.toProtoPrimitive)
      (sigDir / "alice.sig").exists shouldBe true
      // the case of the hash and the whitespace around it, as a file or a terminal leaves it, don't matter
      val (upperCode, upperOutput) = signTopologyTransaction(
        dir / "Alice.tx",
        rootKeyFile,
        "alice-upper",
        s"  ${hash.toUpperCase}\n",
      )
      withClue(upperOutput)(upperCode shouldBe 0)
    }

    "assemble a signature and its transaction, as a proposal or not" in { implicit env =>
      writeTransaction("Bob") should not be empty
      // the same transaction under two names, signed once
      Seq("plain", "proposal").foreach(name => (dir / "Bob.tx").copyTo(dir / s"$name.tx"))
      val (code, output) = signTopologyTransaction(
        dir / "Bob.tx",
        rootKeyFile,
        "bob",
        (dir / "Bob.hash").contentAsString.trim,
      )
      withClue(output)(code shouldBe 0)

      val signature = (sigDir / "bob.sig").pathAsString
      assembleSignedTransaction(dir, "plain", Seq(signature), proposal = false)
      assembleSignedTransaction(dir, "proposal", Seq(signature), proposal = true)

      val expectedHash = Hash.tryFromHexString((dir / "Bob.hash").contentAsString.trim)
      val expectedSignature = readSignature(sigDir / "bob.sig")
      Seq("plain" -> false, "proposal" -> true).foreach { case (name, isProposal) =>
        val signed = readSignedTransaction(dir / s"$name.signed")
        signed.transaction.hash.hash shouldBe expectedHash
        signed.signatures.forgetNE.map(_.signature) shouldBe Set(expectedSignature)
        signed.isProposal shouldBe isProposal
      }
    }

    "not write a signature that doesn't verify" in { implicit env =>
      writeTransaction("Forged") should not be empty
      // an openssl that signs nothing the key could have signed
      val (code, output) = runShellScript(
        "sign-topology-transaction.sh",
        (withFakeTool(
          "openssl",
          """if [[ "$*" == *pkeyutl*-sign* ]]; then
            |  while [[ $# -gt 0 ]]; do [[ "$1" == -out ]] && out="$2"; shift; done
            |  head -c 64 /dev/zero > "$out"
            |  exit 0
            |fi""".stripMargin,
        ) :+ ("KEY_PASSWORD" -> rootKeyPassword))*
      )(
        "--transaction",
        (dir / "Forged.tx").pathAsString,
        "--private-key",
        rootKeyFile.pathAsString,
        "--expect-hash",
        (dir / "Forged.hash").contentAsString.trim,
        "--output",
        (sigDir / "forged").pathAsString,
        "--yes",
      )
      code should not be 0
      output should include("is not a valid")
      (sigDir / "forged.sig").exists shouldBe false
    }

    "refuse to sign with an openssl that can't sign a message as it is" in { implicit env =>
      writeTransaction("Libre") should not be empty
      // LibreSSL has no -rawin, and prints its usage and fails when asked
      val (code, output) = runShellScript(
        "sign-topology-transaction.sh",
        (withFakeTool(
          "openssl",
          """[[ "$1 $2" == "pkeyutl -help" ]] && { echo "unknown option" >&2; exit 1; }""",
        ) :+ ("KEY_PASSWORD" -> rootKeyPassword))*
      )(
        "--transaction",
        (dir / "Libre.tx").pathAsString,
        "--private-key",
        rootKeyFile.pathAsString,
        "--expect-hash",
        (dir / "Libre.hash").contentAsString.trim,
        "--output",
        (sigDir / "libre").pathAsString,
        "--yes",
      )
      code should not be 0
      output should include("OpenSSL 3 or later is needed")
      (sigDir / "libre.sig").exists shouldBe false
    }

    "not leave a signed file when serializing it fails" in { implicit env =>
      writeTransaction("Failing") should not be empty
      val (code, output) = signTopologyTransaction(
        dir / "Failing.tx",
        rootKeyFile,
        "failing",
        (dir / "Failing.hash").contentAsString.trim,
      )
      withClue(output)(code shouldBe 0)

      val (assembleCode, assembleOutput) = runShellScript(
        "assemble-signed-transaction.sh",
        withFakeTool(
          "buf",
          """for argument in "$@"; do [[ "$argument" == *SignedTopologyTransaction* ]] && exit 1; done""",
        )*
      )(
        "--transaction",
        (dir / "Failing.tx").pathAsString,
        "--signature",
        (sigDir / "failing.sig").pathAsString,
        "--output",
        (dir / "failing").pathAsString,
      )
      withClue(assembleOutput)(assembleCode should not be 0)
      (dir / "failing.signed").exists shouldBe false
      (dir / "failing.signed.tmp").exists shouldBe false
    }

    "assemble the signatures of several keys, but not two of the same key" in { implicit env =>
      writeTransaction("Multi") should not be empty
      val (code, output) = signTopologyTransaction(
        dir / "Multi.tx",
        rootKeyFile,
        "multi",
        (dir / "Multi.hash").contentAsString.trim,
      )
      withClue(output)(code shouldBe 0)
      // a signature of another key: the script can't verify it, but warns that the transaction doesn't
      // mention the key
      val otherFingerprint = newTestKey(keyKinds.head, "multi-other").fingerprint
      val otherFile = sigDir / "multi-other.sig"
      otherFile.writeByteArray(
        cryptoV30.Signature
          .parseFrom((sigDir / "multi.sig").byteArray)
          .withSignedBy(otherFingerprint.unwrap)
          .toByteArray
      )

      val args = Seq(
        "--transaction",
        (dir / "Multi.tx").pathAsString,
        "--signature",
        (sigDir / "multi.sig").pathAsString,
        "--signature",
        otherFile.pathAsString,
        "--output",
        (dir / "multi").pathAsString,
      )
      val (multiCode, multiOutput) = runShellScript("assemble-signed-transaction.sh")(args*)
      withClue(multiOutput)(multiCode shouldBe 0)
      multiOutput should include("doesn't mention the key")
      val signed = readSignedTransaction(dir / "multi.signed")
      signed.signatures.forgetNE.map(_.authorizingLongTermKey) shouldBe
        Set(oldNode.namespace.fingerprint, otherFingerprint)

      val (twiceCode, twiceOutput) = runShellScript("assemble-signed-transaction.sh")(
        "--transaction",
        (dir / "Multi.tx").pathAsString,
        "--signature",
        (sigDir / "multi.sig").pathAsString,
        "--signature",
        (sigDir / "multi.sig").pathAsString,
        "--output",
        (dir / "twice").pathAsString,
      )
      twiceCode should not be 0
      twiceOutput should include("a key signs a transaction once")
      (dir / "twice.signed").exists shouldBe false
      (dir / "twice.signed.tmp").exists shouldBe false
    }

    "refuse to assemble what isn't a signature of a transaction" in { _ =>
      val notASignature = tmpDir / "not-a-signature.sig"
      notASignature.writeText("not a signature")
      val (notSigCode, notSigOutput) = runShellScript("assemble-signed-transaction.sh")(
        "--transaction",
        (dir / "Alice.tx").pathAsString,
        "--signature",
        notASignature.pathAsString,
        "--output",
        (dir / "refused").pathAsString,
      )
      notSigCode should not be 0
      notSigOutput should include("is not a Canton signature")

      val (missingCode, missingOutput) = runShellScript("assemble-signed-transaction.sh")(
        "--transaction",
        (dir / "Alice.tx").pathAsString,
        "--signature",
        (sigDir / "nobody.sig").pathAsString,
        "--output",
        (dir / "refused").pathAsString,
      )
      missingCode should not be 0
      missingOutput should include("does not exist")

      // at least one signature
      val (noSigCode, noSigOutput) = runShellScript("assemble-signed-transaction.sh")(
        "--transaction",
        (dir / "Alice.tx").pathAsString,
        "--output",
        (dir / "refused").pathAsString,
      )
      noSigCode should not be 0
      noSigOutput should include("Missing required arguments")

      // an empty file is a valid proto3 message without any field, but not a signature
      val empty = tmpDir / "empty.sig"
      empty.writeText("")
      val (emptyCode, emptyOutput) = runShellScript("assemble-signed-transaction.sh")(
        "--transaction",
        (dir / "Alice.tx").pathAsString,
        "--signature",
        empty.pathAsString,
        "--output",
        (dir / "refused").pathAsString,
      )
      emptyCode should not be 0
      emptyOutput should include("is empty")

      // a message that decodes, but lacks what Canton needs of a signature: the format and who signed
      val bytes = ByteString.copyFrom(Array[Byte](1, 2, 3))
      val complete = cryptoV30.Signature.defaultInstance
        .withSignature(bytes)
        .withSignedBy("1220ab")
        .withFormat(cryptoV30.SignatureFormat.SIGNATURE_FORMAT_CONCAT)
      Seq(
        "only-bytes" -> cryptoV30.Signature.defaultInstance.withSignature(bytes),
        "no-format" -> complete.withFormat(cryptoV30.SignatureFormat.SIGNATURE_FORMAT_UNSPECIFIED),
        "no-signature" -> complete.withSignature(ByteString.EMPTY),
        "no-signer" -> complete.withSignedBy(""),
      ).foreach { case (name, incomplete) =>
        val file = tmpDir / s"$name.sig"
        file.writeByteArray(incomplete.toByteArray)
        val (code, output) = runShellScript("assemble-signed-transaction.sh")(
          "--transaction",
          (dir / "Alice.tx").pathAsString,
          "--signature",
          file.pathAsString,
          "--output",
          (dir / "refused").pathAsString,
        )
        withClue(name)(code should not be 0)
        withClue(name)(output should include("is not a Canton signature: it lacks"))
      }

      // a file that isn't a transaction, or no file content at all
      val signature = (sigDir / "alice.sig").pathAsString
      Seq("garbage" -> "not a transaction", "empty" -> "").foreach { case (name, content) =>
        val file = tmpDir / s"$name.tx"
        file.writeText(content)
        val (code, output) = runShellScript("assemble-signed-transaction.sh")(
          "--transaction",
          file.pathAsString,
          "--signature",
          signature,
          "--output",
          (dir / "refused").pathAsString,
        )
        withClue(name)(code should not be 0)
        withClue(name)(output should include("Failed to decode the transaction"))
      }

      (dir / "refused.signed").exists shouldBe false
    }

    // A key that is a file, of every kind that the scripts support
    keyKinds.foreach { kind =>
      s"sign with a ${kind.label} key that is a file, and Canton verifies the signature" in {
        implicit env =>
          val name = s"file${safeName(kind)}"
          val key = newTestKey(kind, name)
          val encrypted = tmpDir / "provider" / s"$name.pem.enc"
          openssl(
            "pkcs8",
            "-topk8",
            "-v2",
            "aes-256-cbc",
            "-in",
            key.privateKey.pathAsString,
            "-passout",
            "pass:file-key-password",
            "-out",
            encrypted.pathAsString,
          )
          val transaction = writeTransactionFor(name, key.fingerprint)

          val (code, output) = signTopologyTransaction(
            dir / s"$name.tx",
            encrypted,
            name,
            transaction.hex,
            password = Seq("KEY_PASSWORD" -> "file-key-password"),
          )
          withClue(output)(code shouldBe 0)
          output should include(key.fingerprint.unwrap)
          val signature = readSignature(sigDir / s"$name.sig")
          verifyInCanton(transaction.hash, key, signature)
          // the algorithm is detected from the key, and can be given
          signTopologyTransaction(
            dir / s"$name.tx",
            encrypted,
            s"$name-explicit",
            transaction.hex,
            Seq("--signature-algorithm", kind.algorithm),
            Seq("KEY_PASSWORD" -> "file-key-password"),
          )._1 shouldBe 0

          assembleSignedTransaction(
            dir,
            name,
            Seq((sigDir / s"$name.sig").pathAsString),
            proposal = false,
          )
      }
    }

    // A key in a signing provider: the provider returns the signature, in its own format
    keyKinds.foreach { kind =>
      s"convert the signature that a provider made with a ${kind.label} key, and Canton verifies it" in {
        implicit env =>
          val name = s"provider${safeName(kind)}"
          val key = newTestKey(kind, name)
          val transaction = writeTransactionFor(name, key.fingerprint)

          val (code, output) = convertSignature(
            name,
            key,
            providerSign(key, transaction.hash, name),
            kind.algorithm,
          )
          withClue(output)(code shouldBe 0)
          output should include(transaction.hex)
          output should include(key.fingerprint.unwrap)
          verifyInCanton(transaction.hash, key, readSignature(sigDir / s"$name.sig"))
          assembleSignedTransaction(dir, name, Seq((sigDir / s"$name.sig").pathAsString))
      }
    }

    // Only ECDSA signatures have a digest to sign and the r || s format
    keyKinds.filter(_.algorithm.startsWith("ecdsa")).foreach { kind =>
      s"convert the signature of a provider that signs the digest, ${kind.label}" in {
        implicit env =>
          val name = s"digest${safeName(kind)}"
          val key = newTestKey(kind, name)
          val transaction = writeTransactionFor(name, key.fingerprint)

          val (code, output) = convertSignature(
            name,
            key,
            providerSign(key, transaction.hash, name, digestOnly = true),
            kind.algorithm,
          )
          withClue(output)(code shouldBe 0)
          verifyInCanton(transaction.hash, key, readSignature(sigDir / s"$name.sig"))
      }

      s"convert the signature of a provider that returns r || s, ${kind.label}" in { implicit env =>
        val name = s"p1363${safeName(kind)}"
        val key = newTestKey(kind, name)
        val transaction = writeTransactionFor(name, key.fingerprint)
        val size = kind.p1363Size.value
        val der = providerSign(key, transaction.hash, name)
        val raw = tmpDir / "provider" / s"$name.p1363"
        raw.writeByteArray(derToP1363(der.byteArray, size))

        val (code, output) =
          convertSignature(name, key, raw, kind.algorithm, Seq("--signature-format", "p1363"))
        withClue(output)(code shouldBe 0)
        verifyInCanton(transaction.hash, key, readSignature(sigDir / s"$name.sig"))

        // without saying so, it is not the DER that Canton expects
        val (plainCode, plainOutput) =
          convertSignature(name, key, raw, kind.algorithm, output = Some(s"$name-plain"))
        plainCode should not be 0
        plainOutput should include("is not a valid")
        // and a signature of another size is not the one of the curve
        val short = tmpDir / "provider" / s"$name.short"
        short.writeByteArray(raw.byteArray.dropRight(1))
        val (shortCode, shortOutput) =
          convertSignature(
            name,
            key,
            short,
            kind.algorithm,
            Seq("--signature-format", "p1363"),
            output = Some(s"$name-short"),
          )
        shortCode should not be 0
        shortOutput should include(s"has $size bytes")
        Seq(s"$name-plain", s"$name-short").foreach { refused =>
          (sigDir / s"$refused.sig").exists shouldBe false
        }
      }
    }

    "refuse what a provider signed that isn't right" in { implicit env =>
      val ed25519 = keyKinds.head
      val key = newTestKey(ed25519, "refuse")
      val other = newTestKey(ed25519, "refuse-other")
      val transaction = writeTransactionFor("refuse", key.fingerprint)
      val otherTransaction = writeTransactionFor("refuse-other", other.fingerprint)
      val signature = providerSign(key, transaction.hash, "refuse")

      def refused(
          expected: String,
          signature: File = signature,
          algorithm: String = "ed25519",
          extra: Seq[String] = Seq.empty,
          publicKey: Option[File] = None,
          key: TestKey = key,
      ): Unit = {
        val (code, output) = convertSignature("refuse", key, signature, algorithm, extra, publicKey)
        withClue(output) {
          code should not be 0
          output should include(expected)
        }
        (sigDir / "refuse.sig").exists shouldBe false
        (sigDir / "refuse.sig.tmp").exists shouldBe false
      }

      // the signature of the hash of another transaction
      refused(
        "is not a valid ed25519 signature",
        providerSign(key, otherTransaction.hash, "refuse-wrong"),
      )
      // a key that the transaction doesn't mention, whose signature of the hash is valid
      refused(
        "authorizes nothing",
        providerSign(other, transaction.hash, "refuse-unrelated"),
        key = other,
      )
      // something that isn't a signature
      val garbage = tmpDir / "provider" / "garbage.signature"
      garbage.writeText("not a signature")
      refused("is not a valid ed25519 signature", garbage)
      // an algorithm that doesn't go with the key
      refused("doesn't match --signature-algorithm ecdsa256", algorithm = "ecdsa256")
      refused("Invalid value for --signature-algorithm", algorithm = "rsa")
      // the format of ECDSA for an Ed25519 signature
      refused(
        "is for ecdsa256 and ecdsa384",
        extra = Seq("--signature-format", "p1363"),
      )
      refused("Invalid value for --signature-format", extra = Seq("--signature-format", "raw"))
      // a public key in PEM, which isn't the DER that the provider can export
      val pem = tmpDir / "provider" / "refuse.pub.pem"
      openssl("pkey", "-in", key.privateKey.pathAsString, "-pubout", "-out", pem.pathAsString)
      refused("is not a DER file", publicKey = Some(pem))
      // a public key file that is another key followed by the bytes that the fingerprint of an Ed25519
      // key is taken from: the key that verifies must be the one that is named
      val trailing = tmpDir / "provider" / "refuse.trailing.der"
      trailing.writeByteArray(
        other.publicDer.byteArray ++ Array[Byte](0x04, 0x20) ++ key.publicDer.byteArray.takeRight(
          32
        )
      )
      refused(
        "authorizes nothing",
        providerSign(other, transaction.hash, "refuse-trailing"),
        publicKey = Some(trailing),
        key = other,
      )
      // a file that doesn't exist
      val missing = tmpDir / "provider" / "missing"
      refused("--raw-signature file", missing)
      refused("--public-key file", publicKey = Some(missing))
      refused(
        "--transaction file",
        extra = Seq("--transaction", missing.pathAsString),
      )
    }

    "refuse to convert a signature without an output prefix that can be written" in {
      implicit env =>
        val key = newTestKey(keyKinds.head, "arguments")
        val transaction = writeTransactionFor("arguments", key.fingerprint)
        val signature = providerSign(key, transaction.hash, "arguments")
        val arguments = Seq(
          "--transaction",
          (dir / "arguments.tx").pathAsString,
          "--public-key",
          key.publicDer.pathAsString,
          "--raw-signature",
          signature.pathAsString,
          "--signature-algorithm",
          "ed25519",
        )
        def convertWith(args: Seq[String]) = runShellScript("convert-signature.sh")(args*)

        val (noOutputCode, noOutput) = convertWith(arguments)
        noOutputCode should not be 0
        noOutput should include("Missing required arguments")
        val (noValueCode, noValue) = convertWith(arguments :+ "--output")
        noValueCode should not be 0
        noValue should include("needs a value")
        val (noDirectoryCode, noDirectory) =
          convertWith(arguments ++ Seq("--output", (sigDir / "nodir" / "x").pathAsString))
        noDirectoryCode should not be 0
        noDirectory should include("does not exist")
    }
  }
}
