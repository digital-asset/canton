// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.security

import cats.data.EitherT
import com.daml.ledger.api.v2.commands.Command
import com.daml.ledger.api.v2.event.Event
import com.daml.ledger.api.v2.state_service.GetActiveContractsResponse.ContractEntry
import com.daml.ledger.javaapi.data
import com.digitalasset.canton.admin.api.client.commands.LedgerApiCommands
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{CryptoPureApi, Salt, SaltSeed}
import com.digitalasset.canton.damltestslf23.java.da.types
import com.digitalasset.canton.damltestslf23.java.universal.UniversalContract
import com.digitalasset.canton.data.*
import com.digitalasset.canton.error.MediatorError.{DuplicateConfirmationRequest, InvalidMessage}
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UseH2,
  UsePostgres,
  UseProgrammableSequencer,
}
import com.digitalasset.canton.integration.util.TestSubmissionService.CommandsWithMetadata
import com.digitalasset.canton.integration.util.{AutomaticAssignment, MultiSynchronizerFeatureFlag}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.UnlessShutdown.Outcome
import com.digitalasset.canton.logging.SuppressionRule.LevelAndAbove
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.digitalasset.canton.participant.ledger.api.client.JavaDecodeUtil
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers
import com.digitalasset.canton.participant.pruning.AcsCommitmentProcessor
import com.digitalasset.canton.participant.sync.SyncServiceError.{
  SyncServiceAlarm,
  SyncServiceSynchronizerDisconnect,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.LocalRejectError.MalformedRejects.{
  CreatesExistingContracts,
  ModelConformance,
}
import com.digitalasset.canton.resource.{DbStorage, MemoryStorage}
import com.digitalasset.canton.sequencing.client.SendResult
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.synchronizer.sequencer.{
  HasProgrammableSequencer,
  ProgrammableSequencer,
}
import com.digitalasset.canton.topology.PartyId
import com.digitalasset.canton.util.MaliciousParticipantNode
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.{
  LedgerCommandId,
  LedgerUserId,
  LfPartyId,
  ReassignmentCounter,
  config,
}
import com.digitalasset.daml.lf.crypto.Hash
import com.digitalasset.daml.lf.data.ImmArray
import com.digitalasset.daml.lf.transaction.{CreationTime, Transaction}
import monocle.macros.GenLens
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion
import org.slf4j.event.Level

import java.util
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.annotation.nowarn
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success}

/** Tests various flavors of a participant committing inconsistent transactions:
  *   - Transactions that are not consistent with the ledger state. (E.g. a contract is archived,
  *     the transaction archives it again.)
  *   - Inconsistent reassignments (E.g. archive a contract that has been unassigned or vice versa.)
  *   - Transaction that are internally inconsistent. (E.g. the same transaction archives a contract
  *     twice.)
  *   - Transactions that become inconsistent with the ledger state due to partial rollbacks.
  *     (Namely, the creation of a transient contract is rolled back whereas the archival is
  *     committed.)
  *   - inconsistent use of contract keys
  *
  * Currently, the test checks the following:
  *   - The affected participant does not crash right away.
  *   - Update streams of the ledger API (with transaction shapes "ledger effect" and "acs delta")
  *   - State of the Canton ACS
  *   - State of the ledger ACS (including incomplete reassignments)
  *   - The participant can restart and ping afterwards
  *
  * In the future, the test will also check:
  *   - Well-defined behavior of ACS commitment processor
  *
  * The comments "Scenario row N" refer to the scenario tables of the design doc "Semantics for
  * inconsistent transactions" (Appendix A), which enumerate prior state and request shape.
  *
  * TODO(i12904): Update description
  */
abstract sealed class LedgerConsistencyIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SecurityTestHelpers
    with HasProgrammableSequencer
    with HasCycleUtils {

  // Disabling the check on purpose, since this test class tests various scenarios with inconsistent state
  override val enableAcsDigestConsistencyCheck: Boolean = false

  // Using AtomicRef, because this gets read from various threads.
  private lazy val pureCryptoRef: AtomicReference[CryptoPureApi] = new AtomicReference()

  override def pureCrypto: CryptoPureApi = pureCryptoRef.get()

  private var maliciousP1: MaliciousParticipantNode = _

  private var defaultMaintainer: PartyId = _
  private var defaultObserver: PartyId = _

  private var mgmtContract: UniversalContract.Contract = _

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransform(ConfigTransforms.disableAutomaticAssignment)
      .addConfigTransforms(
        ProgrammableSequencer.configOverride(this.getClass.toString, loggerFactory),
        // participant1 tolerates a failed validation without crashing
        ConfigTransforms.updateParticipantConfig("participant1")(
          _.focus(_.parameters.crashAfterFailedValidation).replace(false)
        ),
        // participant2 is supposed to crash on a failed validation
        ConfigTransforms.updateParticipantConfig("participant2")(
          _.focus(_.parameters.crashAfterFailedValidation).replace(true)
        ),
      )
      .withSetup { implicit env =>
        import env.*

        val darPaths = Seq(CantonExamplesPath, CantonTestsLF23Path)

        // Connect all participants to da
        participants.local.synchronizers.connect_local(sequencer1, alias = daName)
        darPaths.foreach(participants.local.dars.upload(_))

        // Connect participant1 to acme
        participant1.synchronizers.connect_local(sequencer2, alias = acmeName)
        darPaths.foreach(participant1.dars.upload(_, synchronizerId = Some(acmeId)))

        // Also enable multi-sync
        MultiSynchronizerFeatureFlag.enable(Seq(participant1), daId)
        MultiSynchronizerFeatureFlag.enable(Seq(participant2), daId)
        MultiSynchronizerFeatureFlag.enable(Seq(participant1), acmeId)

        pureCryptoRef.set(sequencer1.crypto.pureCrypto)

        // Increase the reconciliation interval to a large value to effectively disable the AcsCommitmentProcessor.
        // Otherwise, it could complain about mismatches, as some tests fork the ledger.
        // TODO(i31578): remove this
        sequencer1.topology.synchronizer_parameters
          .propose_update(
            daId,
            _.update(reconciliationInterval = config.PositiveDurationSeconds.ofDays(100000)),
          )

        // Disable automatic assignments. They are not under test here, and when they fire long after the
        // triggering unassignment, their completions leak into the tracking window of later tests.
        initializedSynchronizers.values.foreach(synchronizer =>
          AutomaticAssignment.disable(
            synchronizer.synchronizerOwners,
            synchronizer.synchronizerId,
          )
        )

        maliciousP1 = MaliciousParticipantNode(
          participant1,
          daId,
          testedProtocolVersion,
          testedTransactionLimits,
          timeouts,
          loggerFactory,
        )

        defaultMaintainer = participant1.adminParty
        defaultObserver = participant1.adminParty

        // Create the mgmt contract for calling contract key operations just once during setup
        mgmtContract = JavaDecodeUtil
          .decodeAllCreated(UniversalContract.COMPANION)(
            participant1.ledger_api.javaapi.commands.submit(
              Seq(defaultMaintainer),
              createCommands(keyText = "mgmt"),
            )
          )
          .loneElement
      }

  private lazy val unexpectedMediatorApproval: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      SyncServiceAlarm,
      _ shouldBe "Mediator approved a request that has been locally rejected.",
    ),
    "Unexpected mediator approval",
  )
  private lazy val indexerWarnings: (LogEntry => Assertion, String) = (
    _.loggerName should include("ParallelIndexerSubscription"),
    "Indexer warnings",
  )
  private lazy val duplicateCreate: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      CreatesExistingContracts,
      _ shouldBe "Rejected transaction would create contract(s) that already exist ",
    ),
    "Creation of existing contract",
  )
  private lazy val viewReconstructionFailure: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      ModelConformance,
      _ should include("Reconstructed view differs from received view."),
    ),
    "view reconstruction error",
  )
  private def archiveBeforeCreation(
      created: Int,
      referenced: Int,
  ): (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      ModelConformance,
      _ should fullyMatch regex raw"Rejected transaction due to a failed model conformance check: Contract id \S+ created in node NodeId\($created\) is referenced before in NodeId\($referenced\)",
    ),
    "model conformance check: contract referenced before its creation",
  )
  private lazy val internalConsistencyFailure: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      ModelConformance,
      _ should fullyMatch regex raw"Rejected transaction due to a failed model conformance check: ErrorWithInternalConsistencyCheck\(.*\)",
    ),
    "internal consistency failure",
  )
  private lazy val failedActivenessCheckApproved: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      SyncServiceAlarm,
      _ should fullyMatch regex raw"Request RequestId\(\S+\) with failed activeness check is approved\.",
    ),
    "Failed activeness check",
  )
  private lazy val failedUnassignmentActivenessCheckApproved: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      SyncServiceAlarm,
      _ should fullyMatch regex raw"Unassignment request RequestId\(\S+\) with failed activeness check is approved\.",
    ),
    "Failed unassignment activeness check",
  )
  private lazy val failedAssignmentActivenessCheckApproved: (LogEntry => Assertion, String) = (
    _.shouldBeCantonError(
      SyncServiceAlarm,
      _ should fullyMatch regex raw"Assignment request RequestId\(\S+\) with failed activeness check is approved\.",
    ),
    "Failed assignment activeness check",
  )

  "A participant" when {
    "a contract is non-existent" can {
      // Scenario row 1: archive of a non-existent contract
      "archive the contract" in { implicit env =>
        import env.*

        val (_, instance) = mkCreateData()

        val (_, events) = runMaliciously()(
          archiveMaliciously(
            instance.contractId,
            disclosedContracts = Map(instance.contractId -> instance),
          ),
          LogEntry.assertLogSeq(
            Seq(failedActivenessCheckApproved, unexpectedMediatorApproval, indexerWarnings)
          ),
        )

        events.assertStatusOk(participant1)
        // FIXME(i29855): the contract was not active, so the archive should not be an ACS delta, and
        //  the indexer should not warn about a missing activation. Instead,
        //  exercisedIdOf(events, acsDelta = false) should succeed.
        exercisedIdOf(events) shouldBe instance.contractId
        assertInactive(instance.contractId)
      }

      // Scenario row 9: unassign of a non-existent contract
      "unassign the contract" in { implicit env =>
        import env.*

        val (_, instance) = mkCreateData()

        val (_, events) = runMaliciously()(
          unassignMaliciously(instance),
          LogEntry.assertLogSeq(
            Seq(
              failedUnassignmentActivenessCheckApproved,
              unexpectedMediatorApproval,
              indexerWarnings,
            )
          ),
        )

        events.assertStatusOk(participant1)
        assertUnassigned(events, instance.contractId)
        // TODO(i35161): Clarify if this should be unassignedCount = 1.
        assertInactive(instance.contractId, unassignedCount = 0)
      }

      "not create a contract twice within the same transaction" in { implicit env =>
        import env.*

        // Series of failed attempts to commit a transaction creating the same contract twice.

        val (singleCreateTree, instance) = mkCreateData()

        // Duplicate root view in the transaction tree. The mediator will reject this due to non-unique view hashes.
        val doubleCreateTree = modifyRootViews { case views => views ++ views }(singleCreateTree)

        val (_, events1) = loggerFactory.assertLoggedWarningsAndErrorsSeq(
          trackingLedgerEvents(Seq(participant1), Seq.empty)(
            maliciousP1.submitTransactionTree(doubleCreateTree)
          ),
          LogEntry.assertLogSeq(
            Seq(
              (
                _.warningMessage should include regex raw"Unable to create transaction tree: " +
                  raw"A transaction tree must contain a hash at most once. Found the hash SHA-256:\S+ twice\.",
                "Non-unique root hash",
              )
            ),
            Seq(_.shouldBeCantonErrorCode(InvalidMessage)),
          ),
        )
        events1.assertNoTransactions()
        assertInactive(instance.contractId)

        // Modify the salt of ViewParticipantData.
        // This would recover the uniqueness of view hashes, but it will fail the model conformance check.
        val createTreeModifiedSalt =
          modifyRootViews { case views => views.map(withFreshSalt) }(singleCreateTree)

        val (_, events2) = runMaliciously()(
          maliciousP1.submitTransactionTree(createTreeModifiedSalt),
          LogEntry.assertLogSeq(
            Seq(viewReconstructionFailure, unexpectedMediatorApproval)
          ),
        )
        events2.assertNoTransactions()
        assertInactive(instance.contractId)
      }

      // Scenario row 6: archive, then create, of a non-existent contract
      "archive a transient contract before its creation" in { implicit env =>
        import env.*

        // Overall strategy: execute the command sequence archive; create; dummy by
        // submitting the command sequence dummy; create; archive and
        // using an interceptor to reverse the order of commands.
        // The dummy command is needed so that the transformation does not change the position of create in the tree,
        // because that would change contract ids as well.

        val (_, events) = runMaliciously()(
          maliciousP1
            .submitCommand(
              commandsWithMetadata(dummyCommands ++ createAndArchiveCommands()),
              transactionTreeInterceptor = modifyRootViews { case views => views.reverse },
            ),
          LogEntry.assertLogSeq(
            Seq(
              archiveBeforeCreation(created = 1, referenced = 0),
              (
                // FIXME(i29855): the contract was not active before, so the archival should not be an
                //  ACS delta and this warning should not occur.
                _.warningMessage should include(
                  "Activation is missing for a deactivation for deactivated event with type"
                ),
                "warning that deactivations were found without corresponding active events",
              ),
              unexpectedMediatorApproval,
            )
          ),
        )

        events.assertStatusOk(participant1)
        val cid = inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(ev1, ev2, ev3) =>
            // FIXME(i29855): the archival should not be an ACS delta, because the contract was not
            //  active before. Instead, exercisedIdOfEvent(ev1, acsDelta = false) should succeed.
            val exercisedId = exercisedIdOfEvent(ev1)
            val createdCid = createdIdOfEvent(ev2)

            exercisedId shouldBe createdCid

            exercisedIdOfEvent(ev3, consuming = false).coid shouldBe mgmtContract.id.contractId

            exercisedId
        }
        assertActive(cid)
      }

      // Scenario row 1, via a dropped view: the create's view fails conformance, the archive is committed
      "rollback creation and commit archival of a transient contract" in { implicit env =>
        import env.*

        val (_, events) = runMaliciously()(
          maliciousP1
            .submitCommand(
              commandsWithMetadata(createAndArchiveCommands()),
              // Replace the ViewParticipantData salt of view 0, the view that creates the contract
              // in order to cause a model conformance error.
              transactionTreeInterceptor = modifyRootViews { case create +: rest =>
                withFreshSalt(create) +: rest
              },
            ),
          LogEntry.assertLogSeq(
            Seq(viewReconstructionFailure, unexpectedMediatorApproval, indexerWarnings)
          ),
        )

        events.assertStatusOk(participant1)
        // FIXME(i29855): the contract was not active (its create was in the dropped view), so the
        //  archive should not be an ACS delta, and the indexer should not warn about a missing
        //  activation. Instead, exercisedIdOf(events, acsDelta = false) should succeed.
        val cid = exercisedIdOf(events)
        assertInactive(cid)
      }

      // Scenario row 2: archive, archive of a non-existent contract
      "archive the contract twice within the same transaction" in { implicit env =>
        import env.*

        val (_, instance) = mkCreateData()

        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            archiveCmdsWithMetadata(
              instance.contractId,
              // the participant never had the contract, so we need to disclose it for
              // the engine to be able to interpret the archival commands
              disclosedContracts = Map(instance.contractId -> instance),
            ),
            transactionInterceptor = appendCopyOfLastRoot,
          ),
          LogEntry.assertLogSeq(
            Seq(
              failedActivenessCheckApproved,
              internalConsistencyFailure,
              unexpectedMediatorApproval,
              indexerWarnings,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) { case Seq(ev1, ev2) =>
          // FIXME(i29855): the contract was not active, so neither archive should be an ACS delta,
          //  and the indexer should not warn about missing activations. Instead,
          //  exercisedIdOfEvent(ev1, acsDelta = false) shouldBe instance.contractId and
          //  exercisedIdOfEvent(ev2, acsDelta = false) shouldBe instance.contractId should succeed.
          exercisedIdOfEvent(ev1) shouldBe instance.contractId
          exercisedIdOfEvent(ev2) shouldBe instance.contractId
        }
        assertInactive(instance.contractId)
      }

      // Scenario row 5: create, archive, archive of a non-existent contract
      "create the contract and archive it twice within the same transaction" in { implicit env =>
        import env.*

        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            commandsWithMetadata(createAndArchiveCommands()),
            transactionInterceptor = appendCopyOfLastRoot,
          ),
          LogEntry.assertLogSeq(Seq(internalConsistencyFailure, unexpectedMediatorApproval)),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(create, archive1, archive2) =>
            val cid = createdIdOfEvent(create, acsDelta = false)
            exercisedIdOfEvent(archive1, acsDelta = false) shouldBe cid
            exercisedIdOfEvent(archive2, acsDelta = false) shouldBe cid
            assertInactive(cid)
        }
      }

      // Scenario row 7: archive, create, archive of a non-existent contract
      "archive the contract, create it and archive it again" in { implicit env =>
        import env.*

        // Overall strategy: submit dummy; create; archive, append a copy of the archive
        // (dummy; create; archive; archive), and swap the first and the last view
        // (archive; create; archive; dummy). The create keeps its position in the tree, so that its
        // contract id does not change.
        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            commandsWithMetadata(dummyCommands ++ createAndArchiveCommands()),
            transactionInterceptor = appendCopyOfLastRoot,
            transactionTreeInterceptor = modifyRootViews { case Seq(dummy, create, a1, a2) =>
              Seq(a2, create, a1, dummy)
            },
          ),
          LogEntry.assertLogSeq(
            Seq(archiveBeforeCreation(created = 1, referenced = 0), unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(archive1, create, archive2, dummy) =>
            val cid = createdIdOfEvent(create, acsDelta = false)
            exercisedIdOfEvent(archive1, acsDelta = false) shouldBe cid
            exercisedIdOfEvent(archive2, acsDelta = false) shouldBe cid
            exercisedIdOfEvent(dummy, consuming = false).coid shouldBe mgmtContract.id.contractId
            assertInactive(cid)
        }
      }

      // Scenario row 8: archive, archive, create of a non-existent contract
      "archive the contract twice and then create it" in { implicit env =>
        import env.*

        // Overall strategy: submit dummy; dummy; create; archive, append a copy of the archive, and
        // move both archives to the front (archive; archive; create; dummy; dummy). The create keeps
        // its position in the tree, so that its contract id does not change.
        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            commandsWithMetadata(dummyCommands ++ dummyCommands ++ createAndArchiveCommands()),
            transactionInterceptor = appendCopyOfLastRoot,
            transactionTreeInterceptor = modifyRootViews { case Seq(d1, d2, create, a1, a2) =>
              Seq(a1, a2, create, d1, d2)
            },
          ),
          LogEntry.assertLogSeq(
            Seq(
              archiveBeforeCreation(created = 2, referenced = 1),
              unexpectedMediatorApproval,
              indexerWarnings,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(archive1, archive2, create, dummy1, dummy2) =>
            val cid = createdIdOfEvent(create)
            // FIXME(i29855): the contract was not active, so neither archive should be an ACS delta,
            //  and the indexer should not warn about missing activations. Instead,
            //  exercisedIdOfEvent(archive1, acsDelta = false) shouldBe cid and
            //  exercisedIdOfEvent(archive2, acsDelta = false) shouldBe cid should succeed.
            exercisedIdOfEvent(archive1) shouldBe cid
            exercisedIdOfEvent(archive2) shouldBe cid
            forEvery(Seq(dummy1, dummy2)) {
              exercisedIdOfEvent(_, consuming = false).coid shouldBe mgmtContract.id.contractId
            }
            assertActive(cid)
        }
      }

      "query the contract by key" in { implicit env =>
        import env.*

        // Create the data of a non-existent contract to be looked up
        val (_, nonExistent) = mkCreateData(keyText = "myKey")

        // Query the non-existent contract by key
        val (_, events) = runMaliciously()(
          maliciousP1
            .submitCommand(
              queryByKeyCmdsWithMetadata(
                "myKey",
                disclosedContracts = Map(nonExistent.contractId -> nonExistent),
              ),
              // Use interceptor to change the result of QueryByKey to yield the id of nonExistent
              transactionInterceptor = modifyQueryByKeyResult(_ => Vector(nonExistent.contractId)),
            ),
          LogEntry.assertLogSeq(Seq(failedActivenessCheckApproved, unexpectedMediatorApproval)),
        )

        events.assertStatusOk(participant1)
        exercisedIdOf(events, consuming = false).coid shouldBe mgmtContract.id.contractId
        assertInactive(nonExistent.contractId)
      }

      "still restart" in { implicit env =>
        assertPingSucceedsAfterRestart()
      }
    }

    // Setup: scenario row 11 (archive of an active contract, consistent)
    "a contract is archived" can {
      // Scenario row 22: create of an archived contract
      "create the contract" in { implicit env =>
        import env.*

        val (transactionTree, instance, _) = assignNonExistentContract()

        archive(instance.contractId)

        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(transactionTree),
          LogEntry.assertLogSeq(
            Seq(failedActivenessCheckApproved, duplicateCreate, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        val cid = createdIdOf(events)
        assertActive(cid, assignedCount = 1)
      }

      // Scenario row 20: archive of an archived contract
      "archive the contract again" in { implicit env =>
        import env.*

        // Participant1 submits the duplicate archival and must fail gracefully, because crashAfterFailedValidation == false.
        val maintainer = participant1.adminParty

        // Participant2 must crash, because crashAfterFailedValidation == true.
        val observer = participant2.adminParty

        val instance = create(maintainer, observer)
        archive(instance.contractId, maintainer)

        // The second archival succeeds only because
        // - we are replacing the local verdict of participant1 by "approve"
        //   (participant2 does not need to approve, as it merely hosts an observer.)
        // - we have configured crashAfterFailedValidation = false on participant1
        loggerFactory.assertLoggedWarningsAndErrorsSeq(
          {
            replacingConfirmationResponses(
              participant1,
              sequencer1,
              daId,
              withLocalVerdict(localApprove),
            ) {
              val (_, events2) = trackingLedgerEvents(Seq(participant1), Seq.empty) {
                archiveMaliciously(instance.contractId, maintainer).futureValueUS
                  .valueOrFail("Submission failed")
              }

              events2.assertStatusOk(participant1)
              exercisedIdOf(events2) shouldBe instance.contractId
              assertInactive(instance.contractId)
            }

            // The ping serves several purposes:
            // - verify that participant2 is broken
            // - force disconnect from da
            participant2.health.maybe_ping(participant2, 2.seconds) shouldBe empty
            eventually() {
              participant2.synchronizers.list_connected() shouldBe empty
            }
          },
          LogEntry.assertLogSeq(
            Seq(
              unexpectedMediatorApproval,
              failedActivenessCheckApproved,
              (
                _.shouldBeCantonError(
                  SyncServiceSynchronizerDisconnect,
                  _ should (startWith(
                    "Synchronizer 'synchronizer1' fatally disconnected"
                  ) and
                    include regex raw"Request RequestId\(\S+\) with failed activeness check is approved\."),
                  loggerAssertion = _ should include("participant=participant2"),
                ),
                "Synchronizer disconnect",
              ),
            ),
            mayContain =
              // Tolerate arbitrary further messages from participant2.
              Seq(
                _.loggerName should include("participant=participant2"),
                _.shouldBeCantonErrorCode(AcsCommitmentProcessor.Errors.InternalError),
              ),
          ),
        )

        // Now assign the contract to double-check the state of the indexer
        val (_, events3) = runMaliciously()(
          assignMaliciously(instance, maintainer),
          LogEntry.assertLogSeq(
            Seq(
              failedAssignmentActivenessCheckApproved,
              unexpectedMediatorApproval, // WARN, as the contract is known to be archived
            )
          ),
        )
        assertAssigned(events3, instance.contractId)
        assertActive(instance.contractId, assignedCount = 1)
      }

      // Scenario row 28: assign of an archived contract
      "assign the contract" in { implicit env =>
        import env.*

        val instance = create()
        archive(instance.contractId)

        // Assign the contract
        val (_, events) = runMaliciously()(
          assignMaliciously(instance),
          LogEntry.assertLogSeq(
            Seq(failedAssignmentActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        assertAssigned(events, instance.contractId)
        assertActive(instance.contractId, assignedCount = 1)
      }

      // Scenario row 27: unassign of an archived contract
      "unassign the contract" in { implicit env =>
        import env.*

        val instance = create()
        archive(instance.contractId)

        val (_, events) = runMaliciously()(
          unassignMaliciously(instance),
          LogEntry.assertLogSeq(
            Seq(failedUnassignmentActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        assertUnassigned(events, instance.contractId)
        assertInactive(instance.contractId, unassignedCount = 1)

        // Now assign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          assignMaliciously(instance, reassignmentCounter = ReassignmentCounter(2))
        )
        assertAssigned(events2, instance.contractId)
        assertActive(instance.contractId, unassignedCount = 1, assignedCount = 1)
      }

      "query the contract by key" in { implicit env =>
        import env.*

        val instance = create(keyText = "myKey")
        archive(instance.contractId)

        val (_, events) =
          runMaliciously()(
            maliciousP1
              .submitCommand(
                queryByKeyCmdsWithMetadata("myKey"),
                // Use interceptor to change the result of QueryByKey to yield the id of instance
                transactionInterceptor = modifyQueryByKeyResult(_ => Vector(instance.contractId)),
              ),
            LogEntry.assertLogSeq(Seq(failedActivenessCheckApproved, unexpectedMediatorApproval)),
          )

        events.assertStatusOk(participant1)
        exercisedIdOf(events, consuming = false).coid shouldBe mgmtContract.id.contractId
        assertInactive(instance.contractId)
      }

      "still restart" in { implicit env =>
        assertPingSucceedsAfterRestart()
      }
    }

    // Setup: scenario row 18 (unassign of an active contract, consistent)
    "a contract has been unassigned" can {
      // Scenario row 22: create of an unassigned contract
      "create the contract" in { implicit env =>
        import env.*

        val (transactionTree, instance, _) = unassignNonExistentContract()

        // Create contract
        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(transactionTree),
          LogEntry.assertLogSeq(
            Seq(failedActivenessCheckApproved, duplicateCreate, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        createdIdOf(events) shouldBe instance.contractId
        assertActive(instance.contractId, unassignedCount = 1, assignedCount = 1)
      }

      // Scenario row 20: archive of an unassigned contract
      "archive the contract" in { implicit env =>
        import env.*

        val (_, instance, counter) = unassignNonExistentContract()

        val (_, events) = runMaliciously()(
          archiveMaliciously(instance.contractId),
          LogEntry.assertLogSeq(
            Seq(failedActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        exercisedIdOf(events) shouldBe instance.contractId
        assertInactive(instance.contractId, unassignedCount = 1, assignedCount = 1)

        // Now assign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          assignMaliciously(instance, reassignmentCounter = ReassignmentCounter(counter + 1)),
          LogEntry.assertLogSeq(
            Seq(
              failedAssignmentActivenessCheckApproved,
              unexpectedMediatorApproval, // WARN, as the contract is known to be archived
            )
          ),
        )
        assertAssigned(events2, instance.contractId)
        assertActive(instance.contractId, unassignedCount = 1, assignedCount = 2)
      }

      // Scenario row 27: unassign of an unassigned contract
      "unassign the contract again" in { implicit env =>
        import env.*

        val (_, instance, counter) = unassignNonExistentContract()

        // Unassign the contract again
        val (_, events) = runMaliciously()(
          unassignMaliciously(
            instance,
            reassignmentCounter = ReassignmentCounter(counter + 1),
          ),
          LogEntry.assertLogSeq(
            Seq(failedUnassignmentActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        assertUnassigned(events, instance.contractId)
        assertInactive(
          instance.contractId,
          unassignedCount =
            1, // TODO(i35161): Clarify if this should be two, due to two previous unassignments.
          assignedCount = 1,
        )

        // Now assign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          assignMaliciously(instance, reassignmentCounter = ReassignmentCounter(counter + 2))
        )
        assertAssigned(events2, instance.contractId)
        assertActive(instance.contractId, unassignedCount = 1, assignedCount = 2)
      }

      "query the contract by key" in { implicit env =>
        import env.*

        val (_, instance, _) = unassignNonExistentContract(keyText = "myKey")

        val (_, events) =
          runMaliciously()(
            maliciousP1
              .submitCommand(
                queryByKeyCmdsWithMetadata("myKey"),
                // Use interceptor to change the result of QueryByKey to yield the id of instance
                transactionInterceptor = modifyQueryByKeyResult(_ => Vector(instance.contractId)),
              ),
            LogEntry.assertLogSeq(Seq(failedActivenessCheckApproved, unexpectedMediatorApproval)),
          )

        events.assertStatusOk(participant1)
        exercisedIdOf(events, consuming = false).coid shouldBe mgmtContract.id.contractId
        assertInactive(instance.contractId, unassignedCount = 1, assignedCount = 1)
      }

      "still restart" in { implicit env =>
        assertPingSucceedsAfterRestart()
      }
    }

    "a contract has been created" can {
      // Scenario row 13 (create of an active contract), stopped by deduplication; see the assigned case
      "not create the contract again" in { implicit env =>
        import env.*

        val (transactionTree, instance) = mkCreateData()

        // Create the contract for the first time
        val (_, events1) = runMaliciously()(
          maliciousP1.submitTransactionTree(transactionTree)
        )
        events1.assertStatusOk(participant1)

        // Create the contract for the second time
        val (_, events2) = runMaliciously(suppressionRule = LevelAndAbove(Level.INFO))(
          maliciousP1.submitTransactionTree(transactionTree),
          LogEntry.assertLogSeq(
            Seq(
              (
                _.shouldBeCantonError(
                  DuplicateConfirmationRequest,
                  _ should fullyMatch regex raw"The request UUID \(\S+\) is a duplicate of a previous request with an identical UUID\. It cannot be re-used until \S+\.",
                ),
                "Mediator deduplication",
              )
            ),
            mayContain = Seq(_ => succeed),
          ),
        )

        events2.assertNoTransactions()
        assertActive(instance.contractId)
      }

      // Scenario row 19: assign of an active contract
      "assign the contract" in { implicit env =>
        import env.*

        val instance = create()

        val (_, events) = runMaliciously()(
          assignMaliciously(instance),
          LogEntry.assertLogSeq(
            Seq(failedAssignmentActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        assertAssigned(events, instance.contractId)
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 2, // FIXME(i31723): a contract should have only one active entry
          unassignedCount = 0,
          assignedCount = 1,
        )
        lookupActiveContractInstances(
          instance.contractId.coid
        ).loneElement.contractId shouldBe instance.contractId

        // Now unassign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          unassignMaliciously(instance, reassignmentCounter = ReassignmentCounter(2))
        )
        assertUnassigned(events2, instance.contractId)
        // FIXME(i31723): The ledger ACS ignores the deactivation. Instead assertInactive(instance.contractId, unassignedCount = 1, assignedCount = 1) should succeed.
        assertLedgerAcsEntries(instance.contractId, 1, 1, 1)
        lookupActiveContractInstances(instance.contractId.coid) shouldBe empty
      }

      // Scenario row 12: archive, archive of an active contract
      "archive the contract twice within the same transaction" in { implicit env =>
        import env.*

        val instance = create()

        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            archiveCmdsWithMetadata(instance.contractId),
            transactionInterceptor = appendCopyOfLastRoot,
          ),
          LogEntry.assertLogSeq(Seq(internalConsistencyFailure, unexpectedMediatorApproval)),
        )

        events.assertStatusOk(participant1)

        val txEvents = events.awaitTransactions(participant1).loneElement.events
        forEvery(txEvents)(exercisedIdOfEvent(_) shouldBe instance.contractId)
        txEvents should have size 2

        assertInactive(instance.contractId)

        // Now assign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          assignMaliciously(instance),
          LogEntry.assertLogSeq(
            Seq(
              failedAssignmentActivenessCheckApproved,
              unexpectedMediatorApproval, // WARN, as the contract is known to be archived
            )
          ),
        )
        assertAssigned(events2, instance.contractId)
        assertActive(instance.contractId, assignedCount = 1)
      }

      // Scenario row 11: archive of an active contract (consistent), then a key lookup
      "archive and then query the contract by key" in { implicit env =>
        import env.*

        val instance = create(keyText = "myKey")

        val cmds =
          commandsWithMetadata(archiveCommands(instance.contractId) ++ queryByKeyCommands("myKey"))

        val (_, events) =
          runMaliciously()(
            maliciousP1
              .submitCommand(
                cmds,
                // Use interceptor to change the result of QueryByKey to yield the id of instance
                transactionInterceptor = modifyQueryByKeyResult(_ => Vector(instance.contractId)),
              ),
            LogEntry.assertLogSeq(Seq(internalConsistencyFailure, unexpectedMediatorApproval)),
          )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) { case Seq(ev1, ev2) =>
          exercisedIdOfEvent(ev1) shouldBe instance.contractId
          exercisedIdOfEvent(ev2, consuming = false).coid shouldBe mgmtContract.id.contractId
        }
        assertInactive(instance.contractId)
      }

      "query by key even when it yields no contract" in { implicit env =>
        import env.*

        val instance = create(keyText = "myKey")

        val (_, events) =
          // Maintainers do not validate negative key queries. Therefore, the request gets approved despite the incorrect lookup.
          trackingLedgerEvents(Seq(participant1), Seq.empty)(
            maliciousP1
              .submitCommand(
                queryByKeyCmdsWithMetadata("myKey"),
                // Use interceptor to change the result of QueryByKey to yield empty resolution
                transactionInterceptor = modifyQueryByKeyResult(_ => Vector.empty),
              )
              .futureValueUS
              .valueOrFail("Submission failed")
          )

        events.assertStatusOk(participant1)
        exercisedIdOf(events, consuming = false).coid shouldBe mgmtContract.id.contractId
        assertActive(instance.contractId)
      }

      "rollback the request when query by key yields a contract with the wrong key" in {
        implicit env =>
          import env.*

          val instance = create(keyText = "myKey")

          maliciousP1
            .submitCommand(
              queryByKeyCmdsWithMetadata("myKey2"),
              // Use interceptor to change the result of QueryByKey to yield instance
              transactionInterceptor = modifyQueryByKeyResult(_ => Vector(instance.contractId)),
            )
            .leftOrFailShutdown("Expected submission failure")
            .futureValue should fullyMatch regex raw"(?s)Unable to create transaction tree: InvalidTransactionViewError\(.* does not have a matching key in the contract instance\n\)"

          assertActive(instance.contractId)
      }

      "query contracts by key yielding contracts in the wrong order" in { implicit env =>
        import env.*

        val instance = create(keyText = "myKey")

        // First create a contract and then query it in the same transaction.
        val cmds =
          commandsWithMetadata(createCommands(keyText = "myKey") ++ queryByKeyCommands("myKey"))

        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            cmds,
            // Reverse the key resolution, so that the local contract comes last.
            // This triggers an internal consistency failure, as local contracts must come first.
            transactionInterceptor = modifyQueryByKeyResult(_.reverse),
          ),
          LogEntry.assertLogSeq(Seq(internalConsistencyFailure, unexpectedMediatorApproval)),
        )

        events.assertStatusOk(participant1)
        val createdCid = inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(ev1, ev2) =>
            val createdCid = createdIdOfEvent(ev1)
            // Recall that created refers to the contract created by cmds, whereas
            // instance.contractId refers to a contract created previously.
            createdCid should not be instance.contractId
            exercisedIdOfEvent(ev2, consuming = false).coid shouldBe mgmtContract.id.contractId
            createdCid
        }
        assertActive(createdCid)
      }

      "query contracts by key yielding inconsistent results" in { implicit env =>
        import env.*

        val instance1 = create(keyText = "myKey")
        val instance2 = create(keyText = "myKey")

        // Query a key twice
        val cmds = commandsWithMetadata(queryByKeyCommands("myKey") ++ queryByKeyCommands("myKey"))

        val reverse = new AtomicBoolean(false)

        val (_, events) = runMaliciously()(
          maliciousP1.submitCommand(
            cmds,
            // Reverse the key resolution in some but not all QueryByKey nodes.
            // This will fail the internal consistency check, as all queries should yield the same result.
            transactionInterceptor =
              modifyQueryByKeyResult(cids => if (reverse.getAndSet(true)) cids.reverse else cids),
          ),
          LogEntry.assertLogSeq(Seq(internalConsistencyFailure, unexpectedMediatorApproval)),
        )

        events.assertStatusOk(participant1)

        val txEvents = events.awaitTransactions(participant1).loneElement.events
        forEvery(txEvents)(
          exercisedIdOfEvent(_, consuming = false).coid shouldBe mgmtContract.id.contractId
        )
        txEvents should have size 2

        assertActive(instance1.contractId)
        assertActive(instance2.contractId)
      }

      "still restart" in { implicit env =>
        assertPingSucceedsAfterRestart()
      }
    }

    // Setup: scenario row 10 (assign of a non-existent contract, consistent)
    "a contract has been assigned" can {
      // Scenario row 13: create of an active contract
      "create the contract" in { implicit env =>
        import env.*

        val (transactionTree, instance, _) = assignNonExistentContract()

        // Now run the real creation
        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(transactionTree),
          LogEntry.assertLogSeq(
            Seq(failedActivenessCheckApproved, duplicateCreate, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        createdIdOf(events) shouldBe instance.contractId
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 2, // FIXME(i31723): the contract should have only one active entry
          unassignedCount = 0,
          assignedCount = 1,
        )
        lookupActiveContractInstances(
          instance.contractId.coid
        ).loneElement.contractId shouldBe instance.contractId

        // Now unassign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          unassignMaliciously(
            instance,
            // TODO(i35161): The counter needs to be reset to 1. Does that make sense?
            reassignmentCounter = ReassignmentCounter(1),
          ),
          LogEntry.assertLogSeq(
            Seq.empty,
            Seq(
              // The creation resets the reassignment counter to 0. Therefore, we must submit with 1 to make conflict detection happy.
              // This, however, triggers the following warning when committing the unassignment.
              _.shouldBeCantonError(
                SyncServiceAlarm,
                _ should startWith regex raw"Request \S+: An error occurred while persisting commit set: Chain\(AcsError\(ReassignmentCounterShouldIncrease\(",
              )
            ),
          ),
        )
        assertUnassigned(events2, instance.contractId)
        // FIXME(i31723): The ledger ACS ignores the deactivation. Instead assertInactive(instance.contractId, unassignedCount = 1, assignedCount = 1) should succeed.
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 1,
          unassignedCount = 1,
          assignedCount = 1,
        )
        lookupActiveContractInstances(instance.contractId.coid) shouldBe empty
      }

      // Scenario row 19: assign of an active contract
      "assign the contract again" in { implicit env =>
        import env.*

        val (_, instance, counter) = assignNonExistentContract()

        // Assign the contract again
        val (_, events) = runMaliciously()(
          assignMaliciously(instance, reassignmentCounter = ReassignmentCounter(counter + 1)),
          LogEntry.assertLogSeq(
            Seq(failedAssignmentActivenessCheckApproved, unexpectedMediatorApproval)
          ),
        )

        events.assertStatusOk(participant1)
        assertAssigned(events, instance.contractId)
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 2, // FIXME(i31723): the contract should have only one active entry
          unassignedCount = 0,
          assignedCount = 2,
        )
        lookupActiveContractInstances(
          instance.contractId.coid
        ).loneElement.contractId shouldBe instance.contractId

        // Now unassign the contract to double-check the state of the indexer
        val (_, events2) = runMaliciously()(
          unassignMaliciously(instance, reassignmentCounter = ReassignmentCounter(counter + 2))
        )
        assertUnassigned(events2, instance.contractId)
        // FIXME(i31723): The ledger ACS ignores the deactivation. Instead assertInactive(instance.contractId, unassignedCount = 1, assignedCount = 2) should succeed.
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 1,
          unassignedCount = 1,
          assignedCount = 2,
        )
        lookupActiveContractInstances(instance.contractId.coid) shouldBe empty
      }

      // Scenario row 15: archive, then create, of an active contract
      "archive the contract and create it again" in { implicit env =>
        import env.*

        // Overall strategy:
        // Firstly, assign the contract.
        // Then, execute the command sequence archive; create; dummy by
        // submitting the command sequence dummy; create; archive and
        // using an interceptor to reverse the order of commands.
        // The dummy command is needed so that the transformation does not change the position of create in the tree,
        // because that would change contract ids as well.

        val (transactionTree, instance, _) =
          assignNonExistentContract(mkCreateCmds = _ => dummyCommands ++ createAndArchiveCommands())

        val revertedTransactionTree =
          modifyRootViews { case views => views.reverse }(transactionTree)

        val (_, events) = runMaliciously()(
          maliciousP1
            .submitTransactionTree(revertedTransactionTree),
          LogEntry.assertLogSeq(
            Seq(
              archiveBeforeCreation(created = 1, referenced = 0),
              duplicateCreate,
              failedActivenessCheckApproved,
              unexpectedMediatorApproval,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(ev1, ev2, ev3) =>
            // both the archive and create should be emitted on the LAPI
            exercisedIdOfEvent(ev1) shouldBe instance.contractId
            createdIdOfEvent(ev2) shouldBe instance.contractId
            exercisedIdOfEvent(ev3, consuming = false).coid shouldBe mgmtContract.id.contractId
        }

        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 1,
          unassignedCount = 0,
          assignedCount = 1,
        )
        assertActive(instance.contractId, assignedCount = 1)
      }

      // Scenario row 16: archive, create, archive of an active contract
      "archive the contract, create it and archive it again" in { implicit env =>
        import env.*

        // Overall strategy, in two requests:
        // 1. Make the contract active: build (but don't submit) the transaction tree of
        //    dummy; create; archive, a copy of the archive; assign that contract in a separate request.
        // 2. Submit the tree, with the first and the last view swapped:
        //    archive; create; archive; dummy. The create keeps its position in the tree, so the
        //    contract id does not change.
        val (transactionTree, instance, _) = assignNonExistentContract(
          mkCreateCmds = _ => dummyCommands ++ createAndArchiveCommands(),
          transactionInterceptor = appendCopyOfLastRoot,
        )

        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(
            modifyRootViews { case Seq(dummy, create, a1, a2) => Seq(a2, create, a1, dummy) }(
              transactionTree
            )
          ),
          LogEntry.assertLogSeq(
            Seq(
              archiveBeforeCreation(created = 1, referenced = 0),
              duplicateCreate,
              failedActivenessCheckApproved,
              unexpectedMediatorApproval,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(archive1, create, archive2, dummy) =>
            // FIXME(i29855): the contract was active, so the first archive should be an ACS delta.
            //  Instead, exercisedIdOfEvent(archive1) shouldBe instance.contractId should succeed.
            exercisedIdOfEvent(archive1, acsDelta = false) shouldBe instance.contractId
            createdIdOfEvent(create, acsDelta = false) shouldBe instance.contractId
            exercisedIdOfEvent(archive2, acsDelta = false) shouldBe instance.contractId
            exercisedIdOfEvent(dummy, consuming = false).coid shouldBe mgmtContract.id.contractId
        }
        // FIXME(i29855):  today no archive is an ACS delta (see above), so the assigned contract stays
        //  active on the ledger API. Once the first archive is a delta, it closes that activation,
        //  and assertInactive(instance.contractId, assignedCount = 1) should succeed instead.
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 1,
          unassignedCount = 0,
          assignedCount = 1,
        )
        lookupActiveContractInstances(instance.contractId.coid) shouldBe empty
      }

      // Scenario row 17: archive, archive, create of an active contract
      "archive the contract twice and then create it" in { implicit env =>
        import env.*

        // Overall strategy, in two requests:
        // 1. Make the contract active: build the transaction tree of
        //    dummy; dummy; create; archive, a copy of the archive; assign that contract in a
        //    separate request.
        // 2. Submit the tree, with both archives moved to the front:
        //    archive; archive; create; dummy; dummy. The create keeps its position in the tree, so
        //    the contract id does not change.
        val (transactionTree, instance, _) = assignNonExistentContract(
          mkCreateCmds = _ => dummyCommands ++ dummyCommands ++ createAndArchiveCommands(),
          transactionInterceptor = appendCopyOfLastRoot,
        )

        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(
            modifyRootViews { case Seq(d1, d2, create, a1, a2) => Seq(a1, a2, create, d1, d2) }(
              transactionTree
            )
          ),
          LogEntry.assertLogSeq(
            Seq(
              archiveBeforeCreation(created = 2, referenced = 1),
              duplicateCreate,
              failedActivenessCheckApproved,
              unexpectedMediatorApproval,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) {
          case Seq(archive1, archive2, create, dummy1, dummy2) =>
            exercisedIdOfEvent(archive1) shouldBe instance.contractId
            // FIXME(i29855): the first archive already closed the activation, so the second archive
            //  should not be an ACS delta. Instead,
            //  exercisedIdOfEvent(archive2, acsDelta = false) shouldBe instance.contractId should
            //  succeed.
            exercisedIdOfEvent(archive2) shouldBe instance.contractId
            createdIdOfEvent(create) shouldBe instance.contractId
            forEvery(Seq(dummy1, dummy2)) {
              exercisedIdOfEvent(_, consuming = false).coid shouldBe mgmtContract.id.contractId
            }
        }
        assertActive(instance.contractId, assignedCount = 1)
      }

      // Scenario row 14: create, then archive, of an active contract
      "create and archive the contract within the same transaction" in { implicit env =>
        import env.*

        // Overall strategy:
        // Firstly, assign the contract.
        // Then, submit the command sequence create; archive.

        val (transactionTree, instance, _) =
          assignNonExistentContract(mkCreateCmds = _ => createAndArchiveCommands())

        val (_, events) = runMaliciously()(
          maliciousP1.submitTransactionTree(transactionTree),
          LogEntry.assertLogSeq(
            Seq(
              duplicateCreate,
              failedActivenessCheckApproved,
              unexpectedMediatorApproval,
            )
          ),
        )

        events.assertStatusOk(participant1)
        inside(events.awaitTransactions(participant1).loneElement.events) { case Seq(ev1, ev2) =>
          // FIXME(i29855): the archival should be an ACS delta, because the contract was already
          //  active. exercisedIdOfEvent(ev2) should succeed.
          createdIdOfEvent(ev1, acsDelta = false) shouldBe instance.contractId
          exercisedIdOfEvent(ev2, acsDelta = false) shouldBe instance.contractId
        }
        // FIXME(i29855): the archival is not an ACS delta, so the assigned contract stays active
        //  on the ledger API.
        //  Instead, assertInactive(instance.contractId, assignedCount = 1) should succeed.
        assertLedgerAcsEntries(
          instance.contractId,
          activeCount = 1,
          unassignedCount = 0,
          assignedCount = 1,
        )
        lookupActiveContractInstances(instance.contractId.coid) shouldBe empty
      }

      "still restart" in { implicit env =>
        assertPingSucceedsAfterRestart()
      }
    }
  }

  private def create(
      maintainer: PartyId = defaultMaintainer,
      observer: PartyId = defaultObserver,
      keyText: String = "dummyKey",
  )(implicit
      env: TestConsoleEnvironment
  ): ContractInstance = {
    import env.*
    val contract = JavaDecodeUtil
      .decodeAllCreated(UniversalContract.COMPANION)(
        participant1.ledger_api.javaapi.commands.submit(
          Seq(maintainer),
          createCommands(maintainer, observer, keyText),
        )
      )
      .loneElement

    lookupActiveContractInstances(contract.id.contractId).loneElement
  }

  private def createCommands(
      maintainer: PartyId = defaultMaintainer,
      observer: PartyId = defaultObserver,
      keyText: String,
  ): Seq[data.Command] =
    mkUniversalContract(maintainer, observer, keyText).create().commands().asScala.toSeq

  private def mkUniversalContract(
      maintainer: PartyId = defaultMaintainer,
      observer: PartyId = defaultObserver,
      keyText: String = "dummyKey",
  ): UniversalContract = new UniversalContract(
    List(maintainer.toProtoPrimitive).asJava,
    new util.ArrayList[String](),
    List(observer.toProtoPrimitive).asJava,
    List(maintainer.toProtoPrimitive).asJava,
    keyText,
  )

  private def mkCreateData(
      maintainer: PartyId = defaultMaintainer,
      keyText: String = "dummyKey",
      mkCreateCmds: String => Seq[data.Command] =
        createCommands(defaultMaintainer, defaultObserver, _),
      transactionInterceptor: (LfSubmittedTransaction, Transaction.Metadata) => (
          LfSubmittedTransaction,
          Transaction.Metadata,
      ) = (tx, metadata) => tx -> metadata,
  )(implicit
      env: TestConsoleEnvironment
  ): (GenTransactionTree, ContractInstance) = {
    import env.*

    val createCmd = commandsWithMetadata(mkCreateCmds(keyText), actAs = maintainer)

    // Run Phase 1, make it fail with an exception, use the exception to extract the transaction tree
    case class InterceptException(tree: GenTransactionTree) extends RuntimeException
    val InterceptException(tree) = maliciousP1
      .submitCommand(
        createCmd,
        transactionInterceptor = transactionInterceptor,
        transactionTreeInterceptor = tree => throw InterceptException(tree),
      )
      .value
      .transform {
        case Failure(ex: InterceptException) => Success(Outcome(ex))
        case other => fail(s"Unexpected submission outcome: $other")
      }
      .futureValueUS

    val newContractInstance: NewContractInstance =
      tree.rootViews.toSeq
        .flatMap(_.tryUnwrap.viewParticipantData.tryUnwrap.createdCore.map(_.contract))
        .loneElement
    val contractInstance = newContractInstance.traverseCreatedAt {
      case t: CreationTime.CreatedAt => Right(t)
      case t: CreationTime => Left(s"Unsupported created at time: $t")
    }.value

    (tree, contractInstance)
  }

  private def archive(
      cid: LfContractId,
      maintainer: PartyId = defaultMaintainer,
  )(implicit env: TestConsoleEnvironment): data.Transaction = {
    import env.*
    participant1.ledger_api.javaapi.commands.submit(Seq(maintainer), archiveCommands(cid))
  }

  private def archiveMaliciously(
      cid: LfContractId,
      maintainer: PartyId = defaultMaintainer,
      disclosedContracts: Map[LfContractId, GenContractInstance] = Map.empty,
  )(implicit
      env: TestConsoleEnvironment
  ): EitherT[FutureUnlessShutdown, String, SendResult.Success] =
    maliciousP1.submitCommand(archiveCmdsWithMetadata(cid, maintainer, disclosedContracts))

  private def archiveCmdsWithMetadata(
      cid: LfContractId,
      maintainer: PartyId = defaultMaintainer,
      disclosedContracts: Map[LfContractId, GenContractInstance] = Map.empty,
  )(implicit
      env: TestConsoleEnvironment
  ): CommandsWithMetadata =
    commandsWithMetadata(archiveCommands(cid), actAs = maintainer, disclosedContracts)

  private def dummyCommands: Seq[data.Command] =
    mgmtContract.id.exerciseTouch(new util.ArrayList[String]()).commands.asScala.toSeq

  private def createAndArchiveCommands(): Seq[data.Command] =
    mkUniversalContract().createAnd().exerciseArchive().commands().asScala.toSeq

  private def commandsWithMetadata(
      commands: Seq[data.Command],
      actAs: PartyId = defaultMaintainer,
      disclosedContracts: Map[LfContractId, GenContractInstance] = Map.empty,
  )(implicit env: TestConsoleEnvironment): CommandsWithMetadata = {
    import env.*
    CommandsWithMetadata(
      commands.map(c => Command.fromJavaProto(c.toProtoCommand)),
      Seq(actAs),
      disclosedContracts = disclosedContracts,
      ledgerTime = environment.now.toLf,
    )
  }

  /** Rewrites the root views of a transaction tree. */
  private def modifyRootViews(
      f: PartialFunction[Seq[MerkleTree[TransactionView]], Seq[MerkleTree[TransactionView]]]
  )(
      tree: GenTransactionTree
  ): GenTransactionTree =
    GenTransactionTree.Optics.rootViewsUnsafe
      .andThen(MerkleSeq.Optics.toSeq[TransactionView](pureCrypto, testedProtocolVersion))
      .modify(f)(tree)

  /** Replaces the salt of a view's participant data. The view then no longer matches what its
    * informees reconstruct, so it fails their model conformance check.
    */
  private def withFreshSalt(view: MerkleTree[TransactionView]): MerkleTree[TransactionView] =
    MerkleTree.Optics
      .unblinded[TransactionView]
      .andThen(TransactionView.Optics.viewParticipantDataUnsafe)
      .andThen(MerkleTree.Optics.unblinded[ViewParticipantData])
      .andThen(GenLens[ViewParticipantData](_.salt))
      .replace(Salt.tryDeriveSalt(SaltSeed.generate()(pureCrypto), 0, pureCrypto))(view)

  /** Appends a copy of the transaction's last root node, with a fresh node id and node seed. Used
    * to archive the same contract once more in the same transaction.
    */
  private def appendCopyOfLastRoot(
      tx: LfSubmittedTransaction,
      metadata: Transaction.Metadata,
  ): (LfSubmittedTransaction, Transaction.Metadata) = {
    val lastRoot = tx.roots.toSeq.lastOption.value
    val copyId = LfNodeId(tx.nodes.keys.map(_.index).maxOption.value + 1)
    val newTx = LfSubmittedTransaction(
      LfVersionedTransaction(
        tx.version,
        tx.nodes + (copyId -> tx.nodes.get(lastRoot).value),
        tx.roots.slowAppend(ImmArray(copyId)),
      )
    )
    val newMetadata = metadata
      .focus(_.nodeSeeds)
      .modify(_.slowAppend(ImmArray(copyId -> Hash.fromString("deadbeef" * 8).value)))
    newTx -> newMetadata
  }

  private def archiveCommands(cid: LfContractId): Seq[data.Command] =
    new UniversalContract.ContractId(cid.coid)
      .exerciseArchive()
      .commands()
      .asScala
      .toSeq

  private def queryByKeyCmdsWithMetadata(
      keyText: String,
      disclosedContracts: Map[LfContractId, GenContractInstance] = Map.empty,
  )(implicit
      env: TestConsoleEnvironment
  ): CommandsWithMetadata =
    commandsWithMetadata(queryByKeyCommands(keyText), disclosedContracts = disclosedContracts)

  private def queryByKeyCommands(keyText: String): Seq[data.Command] =
    mgmtContract.id
      .exerciseDelegateLookup(
        new types.Tuple2(
          List(defaultMaintainer.toProtoPrimitive).asJava,
          keyText,
        ),
        Long.MaxValue,
        new util.ArrayList[String](),
      )
      .commands()
      .asScala
      .toSeq

  def modifyQueryByKeyResult(f: Vector[LfContractId] => Vector[LfContractId])(
      tx: LfSubmittedTransaction,
      metadata: Transaction.Metadata,
  ): (LfSubmittedTransaction, Transaction.Metadata) = {

    val modifiedNodes = tx.nodes.map {
      case (nid, qbk: LfNodeQueryByKey) =>
        nid -> qbk.focus(_.result).modify(f).focus(_.exhaustive).replace(true)
      case keyValue => keyValue
    }

    LfSubmittedTransaction(
      LfVersionedTransaction(tx.version, modifiedNodes, tx.roots)
    ) -> metadata
  }

  @nowarn("msg=Marked as deprecated in proto file")
  private def assignNonExistentContract(
      maintainer: PartyId = defaultMaintainer,
      keyText: String = "dummyKey",
      mkCreateCmds: String => Seq[data.Command] =
        createCommands(defaultMaintainer, defaultObserver, _),
      transactionInterceptor: (LfSubmittedTransaction, Transaction.Metadata) => (
          LfSubmittedTransaction,
          Transaction.Metadata,
      ) = (tx, metadata) => tx -> metadata,
  )(implicit
      env: TestConsoleEnvironment
  ): (GenTransactionTree, ContractInstance, Long) = {
    import env.*

    // Create a contract
    val (transactionTree, instance) =
      mkCreateData(maintainer, keyText, mkCreateCmds, transactionInterceptor)
    assertInactive(instance.contractId)

    // Assign
    val (_, assignEvents) = runMaliciously()(
      assignMaliciously(instance, maintainer)
    )
    assignEvents.assertStatusOk(participant1)

    assertActive(instance.contractId, assignedCount = 1)

    val counter = assignEvents
      .awaitAssignments(participant1)
      .loneElement
      .assignedWrapper
      .events
      .loneElement
      .reassignmentCounter

    (transactionTree, instance, counter)
  }

  private def assignMaliciously(
      instance: ContractInstance,
      maintainer: PartyId = defaultMaintainer,
      reassignmentCounter: ReassignmentCounter = ReassignmentCounter(1),
  )(implicit
      env: TestConsoleEnvironment
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    import env.*

    val data = UnassignmentData(
      ReassignmentSubmitterMetadata(
        maintainer.toLf,
        participant1.id,
        LedgerCommandId.assertFromString("kartoffelsuppe"),
        None,
        LedgerUserId.assertFromString(LedgerApiCommands.defaultUserId),
        None,
        maxSequencingTime = None,
      ),
      ContractsReassignmentBatch(
        instance,
        Source(UniversalContract.PACKAGE_ID),
        Target(UniversalContract.PACKAGE_ID),
        reassignmentCounter,
      ),
      Set(participant1.id),
      Source(acmeId.opaque),
      Target(daId.opaque),
      Target(participant1.testing.fetch_synchronizer_time(daId)),
      participant1.testing.fetch_synchronizer_time(acmeId),
    )(UnassignmentData.protocolVersionRepresentativeFor(testedProtocolVersion))

    maliciousP1.submitAssignmentRequest(maintainer.toLf, data)
  }

  private def unassignNonExistentContract(
      maintainer: PartyId = defaultMaintainer,
      keyText: String = "dummyKey",
      mkCreateCmds: String => Seq[data.Command] =
        createCommands(defaultMaintainer, defaultObserver, _),
  )(implicit
      env: TestConsoleEnvironment
  ): (GenTransactionTree, ContractInstance, Long) = {
    import env.*
    val (transactionTree, instance, counter) =
      assignNonExistentContract(maintainer, keyText, mkCreateCmds)

    participant1.ledger_api.commands.submit_unassign(
      defaultMaintainer,
      Seq(instance.contractId),
      daId,
      acmeId,
    )

    (transactionTree, instance, counter + 1)
  }

  private def unassignMaliciously(
      instance: ContractInstance,
      maintainer: PartyId = defaultMaintainer,
      reassignmentCounter: ReassignmentCounter = ReassignmentCounter(1),
  )(implicit
      env: TestConsoleEnvironment
  ): EitherT[FutureUnlessShutdown, String, Unit] = {
    import env.*

    val helpers = ReassignmentDataHelpers(
      contract = instance,
      sourceSynchronizer = Source(daId),
      targetSynchronizer = Target(acmeId),
      pureCrypto = pureCrypto,
      submitterTargetTimestamp = Target(participant1.testing.fetch_synchronizer_time(acmeId)),
    )
    val tree = helpers
      .fullUnassignmentTree(
        maintainer.toLf,
        participant1,
        MediatorGroupRecipient(NonNegativeInt.zero),
      )(reassignmentCounter = reassignmentCounter)

    maliciousP1.submitUnassignmentRequest(tree)
  }

  private def runMaliciously[A](
      confirmingParties: Set[LfPartyId] = Set(defaultMaintainer.toLf),
      suppressionRule: SuppressionRule = LevelAndAbove(Level.WARN),
  )(
      body: => EitherT[FutureUnlessShutdown, ?, A],
      logAssertion: Seq[LogEntry] => Assertion = LogEntry.assertLogSeq(Seq.empty),
  )(implicit
      env: TestConsoleEnvironment
  ): (A, TrackingResult) = {
    import env.*

    loggerFactory
      .assertLogsSeq(suppressionRule)(
        replacingConfirmationResponses(
          participant1,
          sequencer1,
          daId,
          withLocalVerdict(localApprove, _ => confirmingParties),
        ) {
          trackingLedgerEvents(Seq(participant1), Seq.empty) {
            body.futureValueUS.valueOrFail("Submission failed")
          }
        },
        logAssertion,
      )
  }

  // TODO(i31723): Note that in several cases create events have acsDelta = true even though the contract has been previously active.
  //  Need to clarify if this is desired behavior.
  private def createdIdOf(events: TrackingResult, acsDelta: Boolean = true)(implicit
      env: TestConsoleEnvironment
  ): LfContractId = {
    import env.*

    events.assertStatusOk(participant1)
    val tx = events.awaitTransactions(participant1).loneElement
    val event = tx.events.loneElement
    createdIdOfEvent(event, acsDelta)
  }

  private def createdIdOfEvent(event: Event, acsDelta: Boolean = true): LfContractId = {
    val created = event.event.created.value
    created.acsDelta shouldBe acsDelta
    val cidStr = created.contractId
    LfContractId.assertFromString(cidStr)
  }

  // TODO(i31723): Note that in several cases consuming exercise events have acsDelta = true even though the contract has been previously inactive.
  //  Need to clarify if this is desired behavior.
  private def exercisedIdOf(
      events: TrackingResult,
      consuming: Boolean = true,
      acsDelta: Boolean = true,
  )(implicit
      env: TestConsoleEnvironment
  ): LfContractId = {
    import env.*

    val tx = events.awaitTransactions(participant1).loneElement
    val event = tx.events.loneElement
    exercisedIdOfEvent(event, consuming, acsDelta)
  }

  private def exercisedIdOfEvent(
      event: Event,
      consuming: Boolean = true,
      acsDelta: Boolean = true,
  ): LfContractId = {
    val exercise = event.event.exercised.value
    exercise.consuming shouldBe consuming
    exercise.acsDelta shouldBe consuming && acsDelta
    val cidStr = exercise.contractId
    LfContractId.assertFromString(cidStr)
  }

  def assertUnassigned(events: TrackingResult, contractId: LfContractId)(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    import env.*

    events
      .allUnassigned(participant1)
      .loneElement shouldBe contractId.coid
  }

  def assertAssigned(events: TrackingResult, contractId: LfContractId)(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    import env.*

    events
      .allAssigned(participant1)
      .loneElement shouldBe contractId.coid
  }

  def assertActive(
      contractId: LfContractId,
      unassignedCount: Long = 0,
      assignedCount: Long = 0,
  )(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    assertLedgerAcsEntries(contractId, activeCount = 1, unassignedCount, assignedCount)
    lookupActiveContractInstances(contractId.coid).loneElement.contractId shouldBe contractId
  }

  private def assertLedgerAcsEntries(
      contractId: LfContractId,
      activeCount: Long,
      unassignedCount: Long,
      assignedCount: Long,
  )(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    import env.*

    val contractEntries = participant1.ledger_api.state.acs
      .of_party(defaultMaintainer)
      .filter(_.contractId == contractId.coid)
      .map(_.entry)

    contractEntries.collect { case entry: ContractEntry.ActiveContract =>
      entry
    } should have size activeCount
    contractEntries.collect { case entry: ContractEntry.IncompleteUnassigned =>
      entry
    } should have size unassignedCount
    contractEntries.collect { case entry: ContractEntry.IncompleteAssigned =>
      entry
    } should have size assignedCount
  }

  /** Looks-up contract instances. Yields only instances that are active in the Canton ACS.
    */
  private def lookupActiveContractInstances(
      contractIdStr: String
  )(implicit env: TestConsoleEnvironment): Seq[ContractInstance] = {
    import env.*
    participant1.testing.acs_search(daName, exactId = contractIdStr, limit = PositiveInt.one)
  }

  def assertInactive(
      contractId: LfContractId,
      unassignedCount: Long = 0,
      assignedCount: Long = 0,
  )(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    assertLedgerAcsEntries(contractId, 0, unassignedCount, assignedCount)
    lookupActiveContractInstances(contractId.coid) shouldBe empty
  }

  def assertPingSucceedsAfterRestart()(implicit
      env: TestConsoleEnvironment
  ): Assertion = {
    import env.*

    // Restart unless the participant has in-memory storage.
    participant1.underlying.value.storage match {
      case _: MemoryStorage => // skip restart
      case _: DbStorage =>
        participant1.stop()
        participant1.start()
        participant1.synchronizers.reconnect_all()
    }

    assertPingSucceeds(participant1, participant1)
  }
}

// Need to test all storage backends to cover all relevant code paths.
final class LedgerConsistencyIntegrationTestPostgres extends LedgerConsistencyIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2")),
    )
  )
  registerPlugin(new UseProgrammableSequencer(this.getClass.toString, loggerFactory))
}

// Need to test all storage backends to cover all relevant code paths.
final class LedgerConsistencyIntegrationTestH2 extends LedgerConsistencyIntegrationTest {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2")),
    )
  )
  registerPlugin(new UseProgrammableSequencer(this.getClass.toString, loggerFactory))
}

// Need to test all storage backends to cover all relevant code paths.
final class LedgerConsistencyIntegrationTestInMemory extends LedgerConsistencyIntegrationTest {
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer.tryCreate(Set("sequencer1"), Set("sequencer2")),
    )
  )
  registerPlugin(new UseProgrammableSequencer(this.getClass.toString, loggerFactory))
}
