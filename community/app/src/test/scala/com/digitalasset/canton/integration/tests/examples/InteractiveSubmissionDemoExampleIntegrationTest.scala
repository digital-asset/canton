// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.examples

import better.files.File
import com.daml.ledger.api.v2.interactive.interactive_submission_service.PreparedTransaction
import com.digitalasset.canton.config.CryptoProvider
import com.digitalasset.canton.crypto.{Fingerprint, SigningKeySpec}
import com.digitalasset.canton.integration.plugins.UseH2
import com.digitalasset.canton.integration.tests.examples.ExampleIntegrationTest.interactiveSubmissionFolder
import com.digitalasset.canton.integration.{CommunityIntegrationTest, ConfigTransform}
import com.digitalasset.canton.logging.LoggingContextWithTrace
import com.digitalasset.canton.platform.apiserver.services.command.interactive.GeneratorsInteractiveSubmission
import com.digitalasset.canton.platform.apiserver.services.command.interactive.codec.{
  PrepareTransactionData,
  PreparedTransactionEncoder,
}
import com.digitalasset.canton.protocol.hash.HashTracer
import com.digitalasset.canton.topology.Namespace
import com.digitalasset.canton.util.{HexString, ResourceUtil}
import com.digitalasset.canton.version.{CommonGenerators, HashingSchemeVersion}
import com.digitalasset.daml.lf.transaction.SerializationVersion
import io.circe.Decoder
import monocle.macros.syntax.lens.*
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

import scala.sys.process.Process

// An entry of key_specs.json, which defines the --key-spec values of the example scripts
private final case class KeySpecEntry(
    name: String,
    keySpec: String,
    algorithmSpec: String,
    signatureFormat: String,
)

sealed abstract class InteractiveSubmissionDemoExampleIntegrationTest
    extends ExampleIntegrationTest(
      interactiveSubmissionFolder / "interactive-submission.conf"
    )
    with CommunityIntegrationTest
    with ScalaCheckPropertyChecks {

  private lazy val generators = new CommonGenerators(testedProtocolVersion)
  private lazy val generatorsInteractiveSubmission =
    new GeneratorsInteractiveSubmission(
      generators.lf,
      generators.topology,
      exclusiveMaxSerializationVersion = SerializationVersion.V2,
    )

  import generatorsInteractiveSubmission.*

  private implicit val loggingContext: LoggingContextWithTrace = LoggingContextWithTrace.ForTesting

  private val encoder = new PreparedTransactionEncoder(loggerFactory)
  private val portsFiles =
    (interactiveSubmissionFolder / "canton_ports.json").deleteOnExit()
  override protected def additionalConfigTransform: Seq[ConfigTransform] = Seq(
    _.focus(_.parameters.portsFile).replace(Option(portsFiles.pathAsString))
  )
  private val processLogger = mkProcessLogger()

  override def beforeAll(): Unit = {
    checkKeySpecsFile()
    runAndAssertCommandSuccess(
      Process(Seq("./setup.sh"), cwd = interactiveSubmissionFolder.toJava),
      processLogger,
    )
    super.beforeAll()
  }

  override def afterAll(): Unit = {
    super.afterAll()
    // Delete the temp files created by the test
    List(
      File("participant_id"),
      File("synchronizer_id"),
      interactiveSubmissionFolder / "com",
      interactiveSubmissionFolder / "google",
      interactiveSubmissionFolder / "scalapb",
      File("canton_ports.json"),
    ).foreach(_.delete(swallowIOExceptions = true))
    interactiveSubmissionFolder
      .glob("*.der")
      .foreach(_.delete(swallowIOExceptions = true))
  }

  private def setupTest(implicit env: FixtureParam): Unit = {
    import env.environment
    runScript(interactiveSubmissionFolder / "bootstrap.canton")(environment)
    environment.writePortsFile()
  }

  private lazy val keySpecEntries: Seq[KeySpecEntry] = {
    implicit val decoder: Decoder[KeySpecEntry] =
      Decoder.forProduct4("name", "key_spec", "algorithm_spec", "signature_format")(
        KeySpecEntry.apply
      )
    val entries = for {
      json <- io.circe.parser.parse(
        (interactiveSubmissionFolder / "key_specs.json").contentAsString
      )
      entries <- json.as[Seq[KeySpecEntry]]
    } yield entries
    entries.fold(error => fail(s"Cannot read key_specs.json: $error"), identity)
  }

  // The --key-spec value of the example scripts for a signing key spec
  private def keySpecArgument(keySpec: SigningKeySpec): String =
    keySpecEntries
      .find(_.keySpec == keySpec.toProtoEnum.name)
      .getOrElse(fail(s"Add an entry for $keySpec to key_specs.json"))
      .name

  // key_specs.json has an entry for each key spec that Canton supports, and only for those. The signing algorithm and
  // signature format of an entry are supported by Canton for the key spec.
  private def checkKeySpecsFile(): Unit = {
    val keySpecs = CryptoProvider.Jce.signingKeys.supported.forgetNE
    val algorithms = CryptoProvider.Jce.signingAlgorithms.supported.forgetNE
    keySpecs.foreach(keySpecArgument)
    keySpecEntries.foreach { entry =>
      val keySpec = keySpecs
        .find(_.toProtoEnum.name == entry.keySpec)
        .getOrElse(
          fail(s"key_specs.json has ${entry.name} for ${entry.keySpec}, which is not supported")
        )
      val algorithm = algorithms
        .find(algorithm =>
          algorithm.toProtoEnum.name == entry.algorithmSpec &&
            algorithm.supportedSigningKeySpecs.forgetNE.contains(keySpec)
        )
        .getOrElse(fail(s"${entry.algorithmSpec} of ${entry.name} does not support $keySpec"))
      if (
        !algorithm.supportedSignatureFormats.forgetNE.exists(
          _.toProtoEnum.name == entry.signatureFormat
        )
      )
        fail(s"${entry.signatureFormat} of ${entry.name} is not a signature format of $algorithm")
    }
  }

  private val supportedHashingSchemeVersions =
    HashingSchemeVersion
      .getHashingSchemeVersionsForProtocolVersion(testedProtocolVersion)
      .forgetNE
      .toList

  // TODO(i33946): Implement V4 hashing scheme in the python demo and re-enable the test
  supportedHashingSchemeVersions
    .filterNot(_ == HashingSchemeVersion.V4)
    .foreach(testExternalSubmissionDemo)

  def testExternalSubmissionDemo(hashingSchemeVersion: HashingSchemeVersion): Unit = {
    s"run the interactive submission demo ($hashingSchemeVersion)" in { implicit env =>
      import env.*
      setupTest

      runAndAssertCommandSuccess(
        Process(
          Seq(
            "python",
            (interactiveSubmissionFolder / "interactive_submission.py").pathAsString,
            "--synchronizer-id",
            sequencer1.synchronizer_id.toProtoPrimitive,
            "--participant-id",
            participant1.id.uid.toProtoPrimitive,
            "--protocol-version",
            testedProtocolVersion.toString,
            "run-demo",
            "--hashing-scheme-version",
            hashingSchemeVersion.index.toString,
            "-a", // Automatically accept all transactions (by default the script stops to ask users to explicitly confirm)
          ),
          cwd = interactiveSubmissionFolder.toJava,
        ),
        processLogger,
      )

      // The default key spec of the script
      partyKeySpecs("alice") shouldBe Set(SigningKeySpec.MlDsa65)
    }

    def hashFromExamplePythonImplementation(preparedTransaction: PreparedTransaction): String = {
      val tempFile = File.newTemporaryFile(prefix = "prepared_transaction_proto").deleteOnExit()
      ResourceUtil.withResource(tempFile.newFileOutputStream()) { fos =>
        preparedTransaction.writeTo(fos)
      }
      Process(
        Seq(
          "python",
          "daml_transaction_util.py",
          "--version",
          hashingSchemeVersion.index.toString,
          "--hash",
          tempFile.pathAsString,
        ),
        cwd = interactiveSubmissionFolder.toJava,
      ).!!.stripLineEnd
    }

    def buildHash(
        preparedTransactionData: PrepareTransactionData,
        hashTracer: HashTracer,
        hashingSchemeVersion: HashingSchemeVersion,
    ) =
      preparedTransactionData.computeHash(hashingSchemeVersion, testedProtocolVersion, hashTracer)

    s"produce hash consistent with canton implementation ($hashingSchemeVersion)" in {
      implicit env =>
        import env.*
        forAll {
          (
            preparedTransactionData: PrepareTransactionData,
          ) =>
            val hashTracer = HashTracer.StringHashTracer(traceSubNodes = true)
            val expectedHash = buildHash(
              preparedTransactionData,
              hashTracer,
              hashingSchemeVersion,
            )

            val result = for {
              encoded <- encoder.encode(
                preparedTransactionData
              )
            } yield {

              val pythonHash = hashFromExamplePythonImplementation(encoded)
              val hashEqual = pythonHash == HexString.toHexString(expectedHash.value.unwrap)
              if (!hashEqual) {
                // helpful for debugging, only printed if the test fails
                logger.debug(hashTracer.result)
              }
              assert(hashEqual)
              succeed
            }

            timeouts.default.await_("Encoding")(result)
        }
    }
  }

  // The key specs that the parties of the scripts have registered in the topology of participant1
  private def partyKeySpecs(partyHint: String)(implicit env: FixtureParam): Set[SigningKeySpec] = {
    import env.*
    participant1.topology.party_to_participant_mappings
      .list(sequencer1.synchronizer_id, filterParty = partyHint)
      .flatMap(_.item.partySigningKeysWithThreshold.toList)
      .flatMap(_.keys.forgetNE)
      .map(_.keySpec)
      .toSet
  }

  private def namespaceDelegationKeySpecs(implicit
      env: FixtureParam
  ): Map[Fingerprint, SigningKeySpec] = {
    import env.*
    participant1.topology.namespace_delegations
      .list(sequencer1.synchronizer_id)
      .map(delegation => delegation.item.target.fingerprint -> delegation.item.target.keySpec)
      .toMap
  }

  private def runInFolder(command: Seq[String]): Unit =
    runAndAssertCommandSuccess(
      Process(command, cwd = interactiveSubmissionFolder.toJava),
      processLogger,
    )

  // The key specs of the namespace delegations that running the script adds to participant1
  private def namespaceDelegationKeySpecsAddedBy(
      script: => Unit
  )(implicit env: FixtureParam): Set[SigningKeySpec] = {
    val delegationsBefore = namespaceDelegationKeySpecs.keySet
    script
    (namespaceDelegationKeySpecs -- delegationsBefore).values.toSet
  }

  private def runPythonSubmissionDemo(keySpecArg: String)(implicit env: FixtureParam): Unit = {
    import env.*
    runInFolder(
      Seq(
        "python",
        (interactiveSubmissionFolder / "interactive_submission.py").pathAsString,
        "--synchronizer-id",
        sequencer1.synchronizer_id.toProtoPrimitive,
        "--participant-id",
        participant1.id.uid.toProtoPrimitive,
        "--protocol-version",
        testedProtocolVersion.toString,
        "--key-spec",
        keySpecArg,
        "run-demo",
        "-a", // Automatically accept all transactions (by default the script stops to ask users to explicitly confirm)
      )
    )
  }

  // Creates a party with the create-party command of interactive_submission.py, which also writes the keys to files
  private def createPartyWithPython(partyName: String, keySpecArg: String)(implicit
      env: FixtureParam
  ): Unit = {
    import env.*
    runInFolder(
      Seq(
        "python",
        (interactiveSubmissionFolder / "interactive_submission.py").pathAsString,
        "--synchronizer-id",
        sequencer1.synchronizer_id.toProtoPrimitive,
        "--participant-id",
        participant1.id.uid.toProtoPrimitive,
        "--protocol-version",
        testedProtocolVersion.toString,
        "--key-spec",
        keySpecArg,
        "create-party",
        "--name",
        partyName,
      )
    )
  }

  private def runBashTopologyDemo(keySpecArg: String)(implicit env: FixtureParam): Unit = {
    import env.*
    runInFolder(
      Seq(
        "./interactive_topology_example.sh",
        participant1.config.adminApi.address + ":" + participant1.config.adminApi.port.unwrap.toString,
        sequencer1.synchronizer_id.toProtoPrimitive,
        "--protocol-version",
        testedProtocolVersion.toString,
        "--key-spec",
        keySpecArg,
      )
    )
  }

  private def runPythonTopologyDemo(keySpecArg: String)(implicit env: FixtureParam): Unit = {
    import env.*
    runInFolder(
      Seq(
        "python",
        (interactiveSubmissionFolder / "interactive_topology_example.py").pathAsString,
        "--synchronizer-id",
        sequencer1.synchronizer_id.toProtoPrimitive,
        "--protocol-version",
        testedProtocolVersion.toString,
        "--key-spec",
        keySpecArg,
        "run-demo",
      )
    )
  }

  // Onboards the party with external_party_onboarding.sh and waits until participant1 hosts it
  private def onboardPartyWithBash(
      partyName: String,
      keySpecArg: String,
      privateKeyFile: Option[String] = None,
  )(implicit env: FixtureParam): Unit = {
    import env.*
    runInFolder(
      Seq("./external_party_onboarding.sh", "--name", partyName, "--key-spec", keySpecArg) ++
        privateKeyFile.toList.flatMap(Seq("--private-key", _))
    )
    eventually() {
      participant1.parties.hosted(partyName) should not be empty
    }
  }

  private def namespacesOf(partyName: String)(implicit env: FixtureParam): Set[Namespace] = {
    import env.*
    participant1.parties.hosted(partyName).map(_.party.uid.namespace).toSet
  }

  // One test per key spec runs all scripts: Canton starts once per key spec, not once per script.
  // The scripts also succeed if they ignore --key-spec, so the tests check the keys they registered.
  CryptoProvider.Jce.signingKeys.supported.forgetNE.toSeq.sortBy(_.name).foreach { keySpec =>
    val keySpecArg = keySpecArgument(keySpec)

    s"run the example scripts with $keySpec keys" in { implicit env =>
      setupTest

      // Python submission demo: onboards alice and bob and submits transactions as them
      runPythonSubmissionDemo(keySpecArg)
      partyKeySpecs("alice") shouldBe Set(keySpec)
      partyKeySpecs("bob") shouldBe Set(keySpec)

      // Python create-party: onboards a party and writes its keys to files
      val createdPartyName = s"Created${keySpecArg.replace("-", "")}"
      createPartyWithPython(createdPartyName, keySpecArg)
      partyKeySpecs(createdPartyName) shouldBe Set(keySpec)

      // Topology demos: each adds a namespace delegation
      namespaceDelegationKeySpecsAddedBy(runBashTopologyDemo(keySpecArg)) shouldBe Set(keySpec)
      namespaceDelegationKeySpecsAddedBy(runPythonTopologyDemo(keySpecArg)) shouldBe Set(keySpec)

      // Bash onboarding without --private-key generates a key
      val partyName = s"Party${keySpecArg.replace("-", "")}"
      val generatedKey = interactiveSubmissionFolder / s"${partyName}_private_key.der"
      generatedKey.delete(swallowIOExceptions = true)
      onboardPartyWithBash(partyName, keySpecArg)
      partyKeySpecs(partyName) shouldBe Set(keySpec)

      // Onboard a second party with the key of the first one, using --private-key: both parties must be in the same
      // namespace. A script that ignores --private-key generates a new key, so the namespaces would differ.
      // The public key file of the first run is deleted, so the script has to derive it from the private key.
      (interactiveSubmissionFolder / s"${partyName}_public_key.der")
        .delete(swallowIOExceptions = true)
      val partyNameOfExistingKey = s"Reuse$partyName"
      onboardPartyWithBash(partyNameOfExistingKey, keySpecArg, Some(generatedKey.name))
      partyKeySpecs(partyNameOfExistingKey) shouldBe Set(keySpec)
      namespacesOf(partyNameOfExistingKey) shouldBe namespacesOf(partyName)
    }
  }

  "do error handling in bash" in { implicit env =>
    import env.*
    runScript(interactiveSubmissionFolder / "bootstrap.canton")(environment)

    env.environment.writePortsFile()

    runAndAssertCommandFailure(
      Process(
        Seq(
          "./interactive_topology_example.sh",
          participant1.config.adminApi.address + ":" + participant1.config.adminApi.port.unwrap.toString,
          "invalid_Store",
          "--protocol-version",
          testedProtocolVersion.toString,
        ),
        cwd = interactiveSubmissionFolder.toJava,
      ),
      processLogger,
      "Invalid unique identifier `invalid_Store` with missing namespace",
    )

    List("./interactive_topology_example.sh", "./external_party_onboarding.sh").foreach { script =>
      runAndAssertCommandFailure(
        Process(Seq(script, "--key-spec", "rsa"), cwd = interactiveSubmissionFolder.toJava),
        mkProcessLogger(logErrors = false),
        "unknown key spec 'rsa'",
      )
    }

    // The key file guards of the onboarding script
    (interactiveSubmissionFolder / "Existing_private_key.der").touch()
    List(
      Seq("--name", "Existing") -> "Existing_private_key.der already exists",
      Seq("--private-key", "") -> "--private-key needs the path of a private key file",
      Seq("--private-key", "missing.der") -> "cannot read missing.der as a DER private key",
    ).foreach { case (arguments, message) =>
      runAndAssertCommandFailure(
        Process(
          "./external_party_onboarding.sh" +: arguments,
          cwd = interactiveSubmissionFolder.toJava,
        ),
        mkProcessLogger(logErrors = false),
        message,
      )
    }
  }

  "do error handling in python" in { implicit env =>
    setupTest

    runAndAssertCommandFailure(
      Process(
        Seq(
          "python",
          (interactiveSubmissionFolder / "interactive_topology_example.py").pathAsString,
          "--synchronizer-id",
          "invalid_Store",
          "--protocol-version",
          testedProtocolVersion.toString,
          "run-demo",
        ),
        cwd = interactiveSubmissionFolder.toJava,
      ),
      mkProcessLogger(logErrors = false),
      "Invalid unique identifier `invalid_Store` with missing namespace",
    )

    runAndAssertCommandFailure(
      Process(
        Seq(
          "python",
          (interactiveSubmissionFolder / "interactive_topology_example.py").pathAsString,
          "--key-spec",
          "rsa",
          "run-demo",
        ),
        cwd = interactiveSubmissionFolder.toJava,
      ),
      mkProcessLogger(logErrors = false),
      "invalid choice: 'rsa'",
    )
  }

  "run external multi-hosted party onboarding via ledger api" in { implicit env =>
    setupTest
    (interactiveSubmissionFolder / "Wurst_private_key.der").delete(swallowIOExceptions = true)
    runAndAssertCommandSuccess(
      Process(
        Seq(
          "./external_party_onboarding.sh",
          "--name",
          "Wurst",
          "--multi-hosted",
        ),
        cwd = interactiveSubmissionFolder.toJava,
      ),
      processLogger,
    )

    import env.*
    eventually() {
      participant1.parties
        .hosted("Wurst")
        .map(_.participants.map(_.participant).toSet) shouldBe Seq(
        Set(participant1.id, participant2.id)
      )
    }

    // The default key spec of the script
    partyKeySpecs("Wurst") shouldBe Set(SigningKeySpec.MlDsa65)

  }

}

final class InteractiveSubmissionDemoExampleIntegrationTestH2
    extends InteractiveSubmissionDemoExampleIntegrationTest {
  registerPlugin(new UseH2(loggerFactory))
}
