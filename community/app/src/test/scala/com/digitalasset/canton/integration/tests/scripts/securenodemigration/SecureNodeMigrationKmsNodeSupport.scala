// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import better.files.*
import com.digitalasset.canton.config.IdentityConfig
import com.digitalasset.canton.crypto.kms.mock.v1.MockKmsDriverFactory.mockKmsDriverName
import com.digitalasset.canton.crypto.{Signature, SigningKeySpec, SigningKeyUsage, SigningPublicKey}
import com.digitalasset.canton.integration.plugins.{EncryptedPrivateStoreStatus, UseKmsDriver}
import com.digitalasset.canton.integration.tests.scripts.offlinerootkey.OfflineRootKeyScriptsIntegrationTest.{
  assemblePath,
  offlineRootKeyPath,
  preparePath,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  TestConsoleEnvironment,
}
import com.google.protobuf.ByteString
import monocle.macros.syntax.lens.*

import scala.sys.process.Process

/** A new node (`participant2`) as the secure node migration wants it: its root namespace key is
  * held OFFLINE (it never exists on the node) and all the keys of the node live in a KMS (the mock
  * KMS driver of the tests). The node only gets an intermediate namespace key, in the KMS, whose
  * NamespaceDelegation is signed by the offline root key.
  *
  * The old node (`participant1`) is a normal node, which allows to download its keys.
  *
  * Usage: `registerPlugin(kmsNodePlugin)` in the test class (in addition to the storage and
  * sequencer plugins), and use `kmsNodeEnvironment` as environment definition. Its setup
  * initializes the new node, connects both nodes to the synchronizer and uploads the cantonExamples
  * DAR to both.
  *
  * The "offline machine" is the test-side `global_secret` crypto, and the certificates are made
  * with the scripts of `offline-root-key` (`prepare-cert.sh`, `assemble-cert.sh`) like an operator
  * would. After the setup, `offlineRootKey` is the public key of the root namespace key of the new
  * node and `intermediateKey` the one of its intermediate key (in the KMS).
  */
trait SecureNodeMigrationKmsNodeSupport extends SecureNodeMigrationTestSupport {
  self: CommunityIntegrationTest =>

  protected val newNodeName = "participant2"
  protected val newNodeIdentifier = "newnode"
  private val intermediateKeyName = "newnode-intermediate-namespace"

  /** Public key of the offline root namespace key of the new node (set by the setup) */
  protected var offlineRootKey: SigningPublicKey = _

  /** Public key of the intermediate namespace key of the new node, in the KMS (set by the setup) */
  protected var intermediateKey: SigningPublicKey = _

  /** Puts the keys of the new node (only) in the mock KMS. The test registers it. */
  protected def kmsNodePlugin: UseKmsDriver =
    new UseKmsDriver(
      nodes = Set(newNodeName),
      enableEncryptedPrivateStore = EncryptedPrivateStoreStatus.Disable,
      driverName = mockKmsDriverName,
      timeouts = timeouts,
      loggerFactory = loggerFactory,
    )

  protected def kmsNodeEnvironment: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1
      .addConfigTransforms(
        // The new node waits for its identity (node id and namespace delegations) to be provided
        ConfigTransforms.updateParticipantConfig(newNodeName)(
          _.focus(_.init.identity).replace(IdentityConfig.Manual)
        ),
        // The old node's keys can be downloaded
        // (a global parameter: the new node's KMS keys can't be downloaded anyway)
        _.focus(_.parameters.enableKeyDownload).replace(true),
        ConfigTransforms.enableInteractiveSubmissionTransforms,
      )
      .withSetup { implicit env =>
        import env.*
        initNewNodeWithOfflineRootKey()
        participants.local.synchronizers.connect_local(sequencer1, daName)
        participants.local.dars.upload(CantonExamplesPath)
      }

  private def writeKey(file: File, key: SigningPublicKey): Unit =
    file.outputStream.apply(os =>
      key.toProtoV30.valueOrFail("serializing public key").publicKey.writeTo(os)
    )

  private def algorithmOf(spec: SigningKeySpec): String = spec match {
    case SigningKeySpec.EcCurve25519 => "ed25519"
    case SigningKeySpec.EcP256 | SigningKeySpec.EcSecp256k1 => "ecdsa256"
    case SigningKeySpec.EcP384 => "ecdsa384"
    case SigningKeySpec.MlDsa65 => "mldsa65"
  }

  /** Offline machine: signs the prepared hash of a certificate with the root key */
  private def signOffline(hashFile: File, sigFile: File)(implicit
      env: TestConsoleEnvironment
  ): Unit = {
    val signature: Signature = env.global_secret.sign(
      ByteString.copyFrom(hashFile.byteArray),
      offlineRootKey.fingerprint,
      SigningKeyUsage.NamespaceOnly,
    )
    sigFile.outputStream.apply(os => signature.toProtoV30.signature.writeTo(os))
  }

  /** Initializes the new node with an offline root namespace key and an intermediate key in the
    * KMS, as the operator procedure does:
    *   1. (online) the node generates the intermediate key in the KMS and exports its public key
    *   1. (offline) the root key is generated, and signs the root and the intermediate
    *      NamespaceDelegation prepared by `prepare-cert.sh`
    *   1. (online) `assemble-cert.sh` makes the certificates, and `init_id` with the certificates
    *      initializes the node. The node then creates the rest of its keys in the KMS and its
    *      onboarding topology transactions on its own
    */
  protected def initNewNodeWithOfflineRootKey(
      keySpec: SigningKeySpec = SigningKeySpec.EcCurve25519
  )(implicit env: TestConsoleEnvironment): Unit = {
    import env.*
    val node = participants.local.find(_.name == newNodeName).value
    val certDir = (tmpDir / "new-node-certs").createDirectories()
    val processLogger = mkProcessLogger()

    node.health.wait_for_ready_for_id()

    intermediateKey = node.keys.secret
      .generate_signing_key(intermediateKeyName, SigningKeyUsage.NamespaceOnly)
    offlineRootKey = global_secret.keys.secret.generate_key(keySpec, SigningKeyUsage.All)

    val rootPub = certDir / "public_root_key.der"
    val intermediatePub = certDir / "public_intermediate_key.der"
    writeKey(rootPub, offlineRootKey)
    node.keys.public.download_to(intermediateKey.id, intermediatePub.pathAsString)

    def prepare(kind: String, extra: Seq[String], output: File): Unit =
      Process(
        Seq(preparePath.pathAsString, kind, "--root-pub-key", rootPub.pathAsString) ++ extra ++
          Seq(
            "--protocol-version",
            testedProtocolVersion.toString,
            "--output",
            output.pathAsString,
          ),
        cwd = offlineRootKeyPath.toJava,
      ).!(processLogger) shouldBe 0

    def assemble(prefix: File): Unit = {
      signOffline(File(s"$prefix.hash"), File(s"$prefix.sig"))
      Process(
        Seq(
          assemblePath.pathAsString,
          "--prepared-transaction",
          s"$prefix.prep",
          "--signature",
          s"$prefix.sig",
          "--signature-algorithm",
          algorithmOf(keySpec),
          "--output",
          prefix.pathAsString,
        ),
        cwd = offlineRootKeyPath.toJava,
      ).!(processLogger) shouldBe 0
    }

    val rootPrefix = certDir / "root"
    val intermediatePrefix = certDir / "intermediate"
    prepare("--root-delegation", Seq("--target-pub-key", rootPub.pathAsString), rootPrefix)
    prepare(
      "--intermediate-delegation",
      Seq("--canton-target-pub-key", intermediatePub.pathAsString),
      intermediatePrefix,
    )
    assemble(rootPrefix)
    assemble(intermediatePrefix)

    node.topology.init_id(
      newNodeIdentifier,
      offlineRootKey.fingerprint.toProtoPrimitive,
      delegationFiles = Seq(s"$rootPrefix.cert", s"$intermediatePrefix.cert"),
    )
    eventually() {
      node.is_initialized shouldBe true
    }
  }
}
