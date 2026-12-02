// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.scripts.securenodemigration

import better.files.*
import com.digitalasset.canton.console.HeadlessConsole.HeadlessConsoleError
import com.digitalasset.canton.console.LocalParticipantReference
import com.digitalasset.canton.examples.java.cycle as M
import com.digitalasset.canton.integration.tests.scripts.ScriptsIntegrationTest
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  HasCycleUtils,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.topology.Party
import com.digitalasset.canton.{ConsoleScriptRunner, HasTempDirectory}

import scala.sys.process.Process

/** What the tests of the secure node migration share: they run on a test environment of two
  * participants, the old node (`participant1`) and the new node (`participant2`).
  */
trait SecureNodeMigrationTestSupport extends HasCycleUtils with HasTempDirectory {
  self: CommunityIntegrationTest =>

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
}
