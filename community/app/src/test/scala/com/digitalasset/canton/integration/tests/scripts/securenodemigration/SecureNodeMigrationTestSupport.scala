// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import better.files.*
import com.digitalasset.canton.console.HeadlessConsole.HeadlessConsoleError
import com.digitalasset.canton.console.LocalParticipantReference
import com.digitalasset.canton.crypto.{
  CryptoKeyFormat,
  Fingerprint,
  Hash,
  Signature,
  SigningKeySpec,
  SigningKeyUsage,
  SigningPublicKey,
  v30 as cryptoV30,
}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.examples.java.cycle as M
import com.digitalasset.canton.integration.tests.scripts.ScriptsIntegrationTest
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  HasCycleUtils,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.protocol.TopologyLimitsView
import com.digitalasset.canton.topology.Party
import com.digitalasset.canton.topology.transaction.{
  SignedTopologyTransaction,
  TopologyTransactionDeserializationContext,
}
import com.digitalasset.canton.version.ProtocolVersionValidation
import com.digitalasset.canton.{ConsoleScriptRunner, HasTempDirectory}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.ByteString
import org.bouncycastle.asn1.{ASN1Integer, ASN1Sequence}

import scala.sys.process.{Process, ProcessLogger}

object SecureNodeMigrationTestSupport {

  /** A kind of signing key that a signing provider (an HSM or a KMS) can hold, as the scripts
    * support it. `algorithm` is the `--signature-algorithm` of the scripts, `generate` what openssl
    * generates the key with, `p1363Size` the size of an ECDSA signature `r || s`, as some providers
    * return it.
    */
  final case class KeyKind(
      label: String,
      algorithm: String,
      generate: Seq[String],
      keySpec: SigningKeySpec,
      p1363Size: Option[Int],
  )

  /** A signing key in a signing provider: the private key is a file that only the test, as the
    * provider, reads. What the scripts get is the public key, as the provider exports it.
    */
  final case class TestKey(
      kind: KeyKind,
      privateKey: File,
      publicDer: File,
      publicKey: SigningPublicKey,
  ) {
    def fingerprint: Fingerprint = publicKey.fingerprint
  }
}

/** What the tests of the secure node migration share: they run on a test environment of two
  * participants, the old node (`participant1`) and the new node (`participant2`).
  */
trait SecureNodeMigrationTestSupport extends HasCycleUtils with HasTempDirectory {
  self: CommunityIntegrationTest =>
  import SecureNodeMigrationTestSupport.*

  protected val scriptsDir: File = ScriptsIntegrationTest.examplesPath / "secure-node-migration"
  protected val rootKeyPassword = "root-key-password"

  // Deleted after the test, by HasTempDirectory
  protected def tmpDir: File = tempDirectory.directory

  // The machine that holds the root key, offline
  protected def offlineDir: File = (tmpDir / "offline").createDirectories()
  protected def rootKeyFile: File = offlineDir / "root-key.pem.enc"

  protected def oldNode(implicit env: TestConsoleEnvironment): LocalParticipantReference =
    env.participant1
  protected def newNode(implicit env: TestConsoleEnvironment): LocalParticipantReference =
    env.participant2

  /** Runs a console script on the nodes of the test environment, as `canton run` would. The script
    * reads its parameters from `sys.env`, which can't be changed in the JVM of the test: they are
    * substituted in the script source.
    */
  protected def runConsoleScript(name: String, vars: (String, String)*)(implicit
      env: TestConsoleEnvironment
  ): Either[HeadlessConsoleError, Unit] = {
    val code = (scriptsDir / name).contentAsString
    code should include("sys.env")
    val scriptEnv = vars
      .map { case (k, v) => s"\"\"\"$k\"\"\" -> \"\"\"$v\"\"\"" }
      .mkString("val scriptEnv: Map[String, String] = Map(", ", ", ")\n")
    val file = (tmpDir / "scripts").createDirectories() / name
    file.overwrite(scriptEnv + code.replace("sys.env", "scriptEnv"))
    ConsoleScriptRunner.run(env.environment, file.toJava, logger)
  }

  protected def runShellScript(name: String, extraEnv: (String, String)*)(
      args: String*
  ): (Int, String) = {
    val output = new StringBuffer()
    val code = Process((scriptsDir / name).pathAsString +: args, scriptsDir.toJava, extraEnv*)
      .!(ProcessLogger(line => output.append(line).append('\n').discard))
    (code, output.toString)
  }

  protected def openssl(args: String*): Unit =
    Process("openssl" +: args).! shouldBe 0

  protected def currentPtp(party: Party)(implicit env: TestConsoleEnvironment) =
    newNode.topology.party_to_participant_mappings
      .list(env.daId, filterParty = party.filterString)
      .loneElement

  protected def cycleIds(node: LocalParticipantReference, party: Party): Set[String] =
    node.ledger_api.javaapi.state.acs
      .filter(M.Cycle.COMPANION)(party)
      .map(_.id.contractId)
      .toSet

  protected val keyKinds: Seq[KeyKind] = Seq(
    KeyKind(
      "Ed25519",
      "ed25519",
      Seq("-algorithm", "ed25519"),
      SigningKeySpec.EcCurve25519,
      None,
    ),
    KeyKind(
      "ECDSA P-256",
      "ecdsa256",
      Seq("-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256"),
      SigningKeySpec.EcP256,
      Some(64),
    ),
    KeyKind(
      "ECDSA secp256k1",
      "ecdsa256",
      Seq("-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:secp256k1"),
      SigningKeySpec.EcSecp256k1,
      Some(64),
    ),
    KeyKind(
      "ECDSA P-384",
      "ecdsa384",
      Seq("-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-384"),
      SigningKeySpec.EcP384,
      Some(96),
    ),
    KeyKind(
      "ML-DSA-65",
      "mldsa65",
      Seq("-algorithm", "ML-DSA-65"),
      SigningKeySpec.MlDsa65,
      None,
    ),
  )

  protected def newTestKey(kind: KeyKind, name: String): TestKey = {
    val dir = (tmpDir / "provider").createDirectories()
    val privateKey = dir / s"$name.pem"
    val publicDer = dir / s"$name.pub.der"
    openssl((("genpkey" +: kind.generate) ++ Seq("-out", privateKey.pathAsString))*)
    openssl(
      "pkey",
      "-in",
      privateKey.pathAsString,
      "-pubout",
      "-outform",
      "DER",
      "-out",
      publicDer.pathAsString,
    )
    val publicKey = SigningPublicKey
      .create(
        CryptoKeyFormat.DerX509Spki,
        ByteString.copyFrom(publicDer.byteArray),
        kind.keySpec,
        NonEmpty.mk(Set, SigningKeyUsage.Namespace),
      )
      .valueOrFail(s"public key of ${kind.label}")
    TestKey(kind, privateKey, publicDer, publicKey)
  }

  /** What the provider does when it is asked to sign the transaction hash: it signs the 34 bytes as
    * the message and returns the signature in its own format. Some providers (Google Cloud KMS)
    * only sign the digest that ECDSA signs: `digestOnly` does that.
    */
  protected def providerSign(
      key: TestKey,
      hash: Hash,
      name: String,
      digestOnly: Boolean = false,
  ): File = {
    val dir = (tmpDir / "provider").createDirectories()
    val message = dir / s"$name.message"
    message.writeByteArray(hash.getCryptographicEvidence.toByteArray)
    val signature = dir / s"$name.signature"
    val digest = key.kind.algorithm match {
      case "ecdsa256" => Some("sha256")
      case "ecdsa384" => Some("sha384")
      case _ => None
    }
    digest.filter(_ => digestOnly) match {
      case Some(algorithm) =>
        val digestFile = dir / s"$name.digest"
        openssl(
          "dgst",
          s"-$algorithm",
          "-binary",
          "-out",
          digestFile.pathAsString,
          message.pathAsString,
        )
        openssl(
          "pkeyutl",
          "-sign",
          "-inkey",
          key.privateKey.pathAsString,
          "-pkeyopt",
          s"digest:$algorithm",
          "-in",
          digestFile.pathAsString,
          "-out",
          signature.pathAsString,
        )
      case None =>
        val digestOptions = digest.toList.flatMap(Seq("-digest", _))
        val arguments = Seq("pkeyutl", "-sign", "-rawin") ++ digestOptions ++ Seq(
          "-inkey",
          key.privateKey.pathAsString,
          "-in",
          message.pathAsString,
          "-out",
          signature.pathAsString,
        )
        openssl(arguments*)
    }
    signature
  }

  /** Converts an ECDSA signature from DER to `r || s` (as PKCS#11 returns it). */
  protected def derToP1363(der: Array[Byte], size: Int): Array[Byte] = {
    val sequence = ASN1Sequence.getInstance(der)
    def fixed(index: Int): Array[Byte] = {
      val bytes = ASN1Integer.getInstance(sequence.getObjectAt(index)).getPositiveValue.toByteArray
      val unsigned = bytes.dropWhile(_ == 0)
      Array.fill[Byte](size / 2 - unsigned.length)(0) ++ unsigned
    }
    fixed(0) ++ fixed(1)
  }

  /** The Canton signature that a script wrote */
  protected def readSignature(file: File): Signature =
    Signature
      .fromProtoV30(
        ProtocolVersionValidation.PV(testedProtocolVersion),
        cryptoV30.Signature.parseFrom(file.byteArray),
      )
      .valueOrFail(s"signature file $file")

  /** The signed transaction that `assemble-signed-transaction.sh` wrote, as Canton reads it */
  protected def readSignedTransaction(
      file: File
  ): SignedTopologyTransaction.GenericSignedTopologyTransaction =
    SignedTopologyTransaction
      .fromTrustedByteString(TopologyTransactionDeserializationContext(TopologyLimitsView.default))(
        ByteString.copyFrom(file.byteArray)
      )
      .valueOrFail(s"signed transaction file $file")

  protected def assembleSignedTransaction(
      dir: File,
      file: String,
      signatures: Seq[String],
      proposal: Boolean = true,
  ): Unit = {
    val args = Seq("--transaction", (dir / s"$file.tx").pathAsString) ++
      signatures.flatMap(Seq("--signature", _)) ++
      Seq("--output", (dir / file).pathAsString) ++ (if (proposal) Seq("--proposal") else Seq.empty)
    val (code, output) = runShellScript("assemble-signed-transaction.sh")(args*)
    withClue(output)(code shouldBe 0)
    (dir / s"$file.signed").exists shouldBe true
  }
}
