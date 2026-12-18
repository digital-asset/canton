// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.offlinerootkey

import better.files.*
import com.digitalasset.canton.ConsoleScriptRunner
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.console.HeadlessConsole.HeadlessConsoleError
import com.digitalasset.canton.console.{CommandFailure, InstanceReference}
import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.scripts.offlinerootkey.OfflineRootKeyScriptsIntegrationTest.offlineRootKeyPath
import com.digitalasset.canton.integration.tests.scripts.offlinerootkey.TakeRootKeyOfflineScriptsIntegrationTest.{
  revokeIntermediateKeyScript,
  takeRootKeyOfflineScript,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.topology.admin.grpc.TopologyStoreId
import com.digitalasset.canton.topology.transaction.DelegationRestriction.CanSignAllButNamespaceDelegations
import com.digitalasset.canton.topology.transaction.TopologyMapping
import monocle.macros.syntax.lens.*

import scala.sys.process.{Process, ProcessLogger}

object TakeRootKeyOfflineScriptsIntegrationTest {
  lazy val takeRootKeyOfflineScript: File = offlineRootKeyPath / "take-root-key-offline.canton"
  lazy val revokeIntermediateKeyScript: File = offlineRootKeyPath / "revoke-intermediate-key.canton"
}

/** Runs take-root-key-offline.canton and revoke-intermediate-key.canton as a user would, through
  * the console script runner, on every node of the environment:
  *   1. a dry run (CONFIRM_DELETE=no) exports the root key and pre-signs the revocations, but keeps
  *      the root key
  *   1. a re-run resumes from the files of the dry run, and stops on a file that doesn't match
  *   1. it reuses the intermediate key and deletes the root key; the node keeps authorizing
  *      topology changes with the intermediate key
  *   1. the intermediate key is revoked with the pre-signed revocations, without the root key
  *   1. the exported root key is an encrypted PKCS#8 file that openssl reads with the password
  *   1. a participant joins a new synchronizer with the intermediate key, and the revocations,
  *      which don't cover it, are applied where they can be
  */
sealed trait TakeRootKeyOfflineScriptsIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment {

  private val password = "test-password"
  private val revocationPassword = "test-revocation-password"

  private lazy val tmpDir = File.newTemporaryDirectory("root-key-move-offline-scripts")

  private def exportDir(run: String): File = tmpDir / run / "export"
  private def revocationDir(run: String): File = tmpDir / run / "revocations"

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransform(_.focus(_.parameters.enableKeyDownload).replace(true))
      .withSetup { implicit env =>
        import env.*
        participant1.synchronizers.connect_local(sequencer1, alias = daName)
      }

  override def afterAll(): Unit =
    try tmpDir.delete(swallowIOExceptions = true)
    finally super.afterAll()

  private def envNodes(implicit env: TestConsoleEnvironment): Seq[InstanceReference] = {
    import env.*
    Seq[InstanceReference](participant1, sequencer1, mediator1)
  }

  private def rootKeyFp(node: InstanceReference): Fingerprint = node.namespace.fingerprint

  private def rootKeyInVault(node: InstanceReference): Boolean =
    node.keys.secret.list(filterFingerprint = rootKeyFp(node).unwrap).nonEmpty

  /** Stores in which take-root-key-offline.canton delegates and pre-signs a revocation */
  private def delegationStores(implicit env: TestConsoleEnvironment): Seq[TopologyStoreId] =
    Seq(env.daId)

  private def intermediateDelegations(node: InstanceReference, store: TopologyStoreId) =
    node.topology.namespace_delegations
      .list(store = store, filterNamespace = node.namespace.toProtoPrimitive)
      .filter(_.item.target.fingerprint != rootKeyFp(node))
      .filter(_.item.restriction == CanSignAllButNamespaceDelegations)

  private def intermediateKeyFp(node: InstanceReference)(implicit
      env: TestConsoleEnvironment
  ): Fingerprint =
    intermediateDelegations(node, env.daId).loneElement.item.target.fingerprint

  /** Runs the script with the given environment variables. The scripts read their inputs from
    * `sys.env`, which can't be changed in this JVM, so they are run with a map instead.
    */
  private def runCantonScript(script: File, vars: (String, String)*)(implicit
      env: TestConsoleEnvironment
  ): Either[HeadlessConsoleError, Unit] = {
    val code = script.contentAsString
    code should include("sys.env")
    val scriptEnv = vars
      .map { case (k, v) => s"\"\"\"$k\"\"\" -> \"\"\"$v\"\"\"" }
      .mkString("val scriptEnv: Map[String, String] = Map(", ", ", ")\n")
    val file = (tmpDir / "scripts").createDirectories() / script.name
    file.overwrite(scriptEnv + code.replace("sys.env", "scriptEnv"))
    ConsoleScriptRunner.run(env.environment, file.toJava, logger)
  }

  private def runOfflineRootKey(
      node: InstanceReference,
      run: String,
      confirmDelete: Boolean,
      overrides: (String, String)*
  )(implicit env: TestConsoleEnvironment): Either[HeadlessConsoleError, Unit] = {
    val vars = Map(
      "NODE_NAME" -> node.name,
      "ROOT_KEY_PASSWORD" -> password,
      "EXPORT_DIR" -> exportDir(run).pathAsString,
      "REVOCATION_PASSWORD" -> revocationPassword,
      "REVOCATION_DIR" -> revocationDir(run).pathAsString,
      "CONFIRM_DELETE" -> (if (confirmDelete) "yes" else "no"),
    ) ++ overrides
    runCantonScript(takeRootKeyOfflineScript, vars.toSeq*)
  }

  private def exportFile(node: InstanceReference, run: String): File =
    exportDir(run) / s"${node.name}-root-namespace-${rootKeyFp(node).unwrap}.key.enc"

  private def opensslReads(file: File, pwd: String): Boolean =
    Process(Seq("openssl", "pkey", "-in", file.pathAsString, "-passin", s"pass:$pwd", "-noout"))
      .!(ProcessLogger(_ => ())) == 0

  private def revocationFiles(node: InstanceReference, run: String): Seq[File] =
    revocationDir(run).list(_.name.startsWith(s"${node.name}-revoke-intermediate-")).toSeq

  private def scriptError(result: Either[HeadlessConsoleError, Unit]): String =
    result.left.value.toString

  "take-root-key-offline.canton" should {

    "refuse to run with the same password or nested directories for the revocations" in {
      implicit env =>
        import env.*

        scriptError(
          runOfflineRootKey(
            participant1,
            "invalid",
            confirmDelete = true,
            "REVOCATION_PASSWORD" -> password,
          )
        ) should include("REVOCATION_PASSWORD must differ from ROOT_KEY_PASSWORD")

        scriptError(
          runOfflineRootKey(
            participant1,
            "invalid",
            confirmDelete = true,
            "REVOCATION_DIR" -> (exportDir("invalid") / "revocations").pathAsString,
          )
        ) should include("must not be the same as, inside or around EXPORT_DIR")

        rootKeyInVault(participant1) shouldBe true
        intermediateDelegations(participant1, daId) shouldBe empty
    }

    "export the root key and pre-sign the revocations, but do not delete root key" in {
      implicit env =>
        import env.*

        envNodes.foreach { node =>
          runOfflineRootKey(node, "dry-run", confirmDelete = false).value

          rootKeyInVault(node) shouldBe true
          exportFile(node, "dry-run").exists shouldBe true
          revocationFiles(node, "dry-run") should have size delegationStores.size.toLong
          eventually()(
            delegationStores.foreach(intermediateDelegations(node, _) should have size 1)
          )
        }

        participant1.health.ping(participant1)
    }

    "resume from the revocations of a previous run, without rewriting them" in { implicit env =>
      envNodes.foreach { node =>
        val files = revocationFiles(node, "dry-run")
        val hashes = files.map(_.sha256)

        runOfflineRootKey(node, "dry-run", confirmDelete = false).value

        rootKeyInVault(node) shouldBe true
        revocationFiles(node, "dry-run") should have size delegationStores.size.toLong
        files.map(_.sha256) shouldBe hashes
      }
    }

    "stop on a revocation that can't be read with the revocation password" in { implicit env =>
      envNodes.foreach { node =>
        revocationFiles(node, "dry-run").foreach(_.writeText("not a revocation"))
        loggerFactory.suppressWarningsAndErrors {
          scriptError(
            runOfflineRootKey(node, "dry-run", confirmDelete = true)
          )
        } should include("can't be read with REVOCATION_PASSWORD")
        rootKeyInVault(node) shouldBe true
      }
    }

    "reuse the intermediate key and delete the root key" in { implicit env =>
      import env.*

      val intermediateKeys = envNodes.map(node => node.name -> intermediateKeyFp(node)).toMap

      envNodes.foreach { node =>
        runOfflineRootKey(node, "offline", confirmDelete = true).value

        rootKeyInVault(node) shouldBe false
        intermediateKeyFp(node) shouldBe intermediateKeys(node.name)
        revocationFiles(node, "offline") should have size delegationStores.size.toLong
      }

      // topology changes (e.g. OwnerToKeyMapping) are now authorized by the intermediate key
      participant1.health.ping(participant1)
      envNodes.foreach(_.keys.secret.rotate_node_keys(synchronizerId = daId))
    }

    "stop if the root key is already offline" in { implicit env =>
      envNodes.foreach { node =>
        scriptError(
          runOfflineRootKey(node, "already-offline", confirmDelete = true)
        ) should include("is not in the vault")
      }
    }
  }

  "revoke-intermediate-key.canton" should {

    "refuse revocations encrypted with another password" in { implicit env =>
      import env.*

      loggerFactory.suppressWarningsAndErrors {
        scriptError(
          runCantonScript(
            revokeIntermediateKeyScript,
            "NODE_NAME" -> participant1.name,
            "REVOCATION_PASSWORD" -> password,
            "REVOCATION_FILES" -> revocationFiles(participant1, "offline")
              .map(_.pathAsString)
              .mkString(","),
          )
        )
      } should include("Failed to read")
      delegationStores.foreach(
        intermediateDelegations(participant1, _) should have size 1
      )
    }

    "refuse files that are not a revocation of the node's intermediate key" in { implicit env =>
      import env.*

      val suffix = daId.toProtoPrimitive.replaceAll("[^A-Za-z0-9._-]", "_")
      // a valid, encrypted transaction that doesn't revoke anything
      val delegation = participant1.topology.transactions
        .list(
          daId,
          filterMappings = Seq(TopologyMapping.Code.NamespaceDelegation),
          filterNamespace = participant1.namespace.toProtoPrimitive,
        )
        .result
        .map(_.transaction)
        .head
      val notARevocation = (tmpDir / "forged").createDirectories() /
        s"participant1-revoke-intermediate-not-a-revocation-$suffix.tx.enc"
      participant1.topology.transactions
        .export_single_to_file(delegation, notARevocation.pathAsString, Some(revocationPassword))
      // a genuine revocation, but of another node's namespace
      val otherNodeRevocation = revocationFiles(sequencer1, "offline").loneElement

      Seq(notARevocation, otherNodeRevocation).foreach { file =>
        val error = loggerFactory.suppressWarningsAndErrors {
          scriptError(
            runCantonScript(
              revokeIntermediateKeyScript,
              "NODE_NAME" -> participant1.name,
              "REVOCATION_PASSWORD" -> revocationPassword,
              "REVOCATION_FILES" -> file.pathAsString,
            )
          )
        }
        clue(s"${file.name}: $error") {
          error should (include("Failed to read") or include("must hold exactly one") or
            include("doesn't revoke"))
        }
      }
      delegationStores.foreach(intermediateDelegations(participant1, _) should have size 1)
    }

    "revoke the intermediate key with the pre-signed revocations, without the root key" in {
      implicit env =>
        envNodes.foreach { node =>
          rootKeyInVault(node) shouldBe false

          runCantonScript(
            revokeIntermediateKeyScript,
            "NODE_NAME" -> node.name,
            "REVOCATION_PASSWORD" -> revocationPassword,
            "REVOCATION_FILES" -> revocationFiles(node, "offline")
              .map(_.pathAsString)
              .mkString(","),
          ).value
        }

        eventually() {
          envNodes.foreach { node =>
            delegationStores.foreach(intermediateDelegations(node, _) shouldBe empty)
          }
        }
    }

    "succeed when run again on revocations that are already applied" in { implicit env =>
      envNodes.foreach { node =>
        runCantonScript(
          revokeIntermediateKeyScript,
          "NODE_NAME" -> node.name,
          "REVOCATION_PASSWORD" -> revocationPassword,
          "REVOCATION_FILES" -> revocationFiles(node, "offline")
            .map(_.pathAsString)
            .mkString(","),
        ).value

        delegationStores.foreach(intermediateDelegations(node, _) shouldBe empty)
      }
    }
  }

  "the exported root key" should {

    "be an encrypted PKCS#8 file that openssl reads with the password only" in { implicit env =>
      envNodes.foreach { node =>
        val file = exportFile(node, "offline")
        file.contentAsString should startWith("-----BEGIN ENCRYPTED PRIVATE KEY-----")
        opensslReads(file, password) shouldBe true
        opensslReads(file, "not-the-password") shouldBe false
      }
    }
  }

  "a participant with the root key offline" should {

    "fail to connect to a new synchronizer" in { implicit env =>
      import env.*

      rootKeyInVault(participant1) shouldBe false
      loggerFactory.assertThrowsAndLogsSeq[CommandFailure](
        participant1.synchronizers.connect_local(sequencer2, alias = acmeName),
        logs =>
          forAtLeast(1, logs)(
            _.message should include("CANNOT_ISSUE_SYNCHRONIZER_TRUST_CERTIFICATE")
          ),
      )
    }
  }

  "a participant not connected to any synchronizer" should {

    "refuse to move the root key offline" in { implicit env =>
      import env.*

      participant2.synchronizers.list_registered() shouldBe empty
      scriptError(
        runOfflineRootKey(participant2, "disconnected", confirmDelete = true)
      ) should include("doesn't know any synchronizer")
      rootKeyInVault(participant2) shouldBe true
    }
  }

  "a participant connected to two synchronizers" should {

    "apply the supplied revocation and fail listing the delegation that is still active" in {
      implicit env =>
        import env.*

        participant2.synchronizers.connect_local(sequencer1, alias = daName)
        participant2.synchronizers.connect_local(sequencer2, alias = acmeName)

        runOfflineRootKey(participant2, "partial", confirmDelete = true).value
        rootKeyInVault(participant2) shouldBe false

        val stores = Seq(daId, acmeId)
        eventually()(stores.foreach(intermediateDelegations(participant2, _) should have size 1))

        val files = revocationFiles(participant2, "partial")
        files should have size 2L

        val daRevocation = files.filter(_.name.contains(s"${daName.unwrap}")).loneElement
        val acmeIntermediateKey =
          intermediateDelegations(participant2, acmeId).loneElement.item.target.fingerprint

        // only the revocation for the da synchronizer is supplied
        val error = loggerFactory.suppressWarningsAndErrors {
          scriptError(
            runCantonScript(
              revokeIntermediateKeyScript,
              "NODE_NAME" -> participant2.name,
              "REVOCATION_PASSWORD" -> revocationPassword,
              "REVOCATION_FILES" -> daRevocation.pathAsString,
            )
          )
        }

        error should include("no revocation was supplied for the active delegation(s)")
        error should include(acmeIntermediateKey.toString)
        // the covered delegation is removed before the script fails, the other one stays active
        eventually()(intermediateDelegations(participant2, daId) shouldBe empty)
        intermediateDelegations(participant2, acmeId) should have size 1
    }
  }
}

class TakeRootKeyOfflineScriptsIntegrationTestPostgres
    extends TakeRootKeyOfflineScriptsIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(
          Set(InstanceName.tryCreate("sequencer1")),
          Set(InstanceName.tryCreate("sequencer2")),
        )
      ),
    )
  )
}
