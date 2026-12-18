// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.repair

import cats.syntax.either.*
import com.daml.ledger.api.v2.event.CreatedEvent
import com.daml.ledger.api.v2.event.Event.Event
import com.daml.ledger.api.v2.transaction_filter.TransactionShape.TRANSACTION_SHAPE_LEDGER_EFFECTS
import com.daml.ledger.api.v2.transaction_filter.{
  EventFormat,
  Filters,
  TransactionFormat,
  UpdateFormat,
}
import com.daml.test.evidence.scalatest.ScalaTestSupport.TagContainer
import com.daml.test.evidence.tag.EvidenceTag
import com.daml.test.evidence.tag.Security.{Attack, SecurityTest, SecurityTestSuite}
import com.digitalasset.canton.admin.api.client.commands.LedgerApiCommands.UpdateService
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.{CommandFailure, FeatureFlag}
import com.digitalasset.canton.crypto.TestSalt
import com.digitalasset.canton.data.{CantonTimestamp, ViewPosition}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.http.json.tests.upgrades.v1.java.foo.Foo as FooV1
import com.digitalasset.canton.integration.*
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.util.{EntitySyntax, PartiesAllocator}
import com.digitalasset.canton.participant.admin.data.ContractImportMode.{Accept, Validation}
import com.digitalasset.canton.participant.admin.data.RepairContract
import com.digitalasset.canton.participant.util.JavaCodegenUtil.ContractIdSyntax
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.ContractIdAbsolutizer.ContractIdAbsolutizationDataV1
import com.digitalasset.canton.sequencing.protocol.MediatorGroupRecipient
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.topology.{Party, PartyId}
import com.digitalasset.canton.util.TestEngine
import com.digitalasset.canton.{
  NeedsNewLfContractIds,
  ReassignmentCounter,
  SynchronizerAlias,
  config,
}
import com.digitalasset.daml.lf.crypto
import com.digitalasset.daml.lf.data.{ImmArray, Ref}
import com.digitalasset.daml.lf.transaction.CreationTime
import com.digitalasset.daml.lf.value.Value
import com.digitalasset.daml.lf.value.Value.{ValueParty, ValueRecord}
import monocle.Monocle.toAppliedFocusOps
import org.scalatest.{Assertion, Tag}

import java.util.UUID
import scala.annotation.nowarn
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.CollectionHasAsScala
import scala.language.implicitConversions

/** The RepairService"Integration"Test is more of a unit test addressing coverage of the
  * RepairService matrix of actually encountered contract states and expected contract states, but
  * implemented using the integration test framework. Accordingly, the test checks are based on
  * testing.pcs_search to test the outcomes (not always visible via the ledger api in the case of
  * move).
  */
trait RepairServiceIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with EntitySyntax
    with RepairTestUtil
    with NeedsNewLfContractIds
    with SecurityTestSuite {

  // Workaround to avoid false errors reported by IDEA.
  implicit def tagToContainer(tag: EvidenceTag): Tag = new TagContainer(tag)

  protected def cantonTestsPath: String

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransforms(
        ConfigTransforms.enableAdvancedCommands(FeatureFlag.Repair),
        ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag,
      )

  override val defaultParticipant: String = "participant1"

  private var initialized = false

  // Placing this helper in every test enables running any subset of tests in any order and provides syntactic sugar
  // providing parties Alice and Bob to every test.
  protected def withParticipantsInitialized[A](
      test: (PartyId, PartyId) => A
  )(implicit env: TestConsoleEnvironment): A = {
    import env.*

    if (!initialized) {
      // Disable reconciliation as we will issue repair commands that will result
      // in different contracts on P1 and P2 on the da and acme synchronizers.
      Seq(sequencer1 -> daId, sequencer2 -> acmeId).foreach { case (sequencer, synchronizerId) =>
        sequencer.topology.synchronizer_parameters.propose_update(
          synchronizerId = synchronizerId,
          _.update(
            reconciliationInterval = config.PositiveDurationSeconds.ofDays(365),
            // Flake prevention: Increase confirmation response and mediator reaction timeouts to avoid request timed out warnings on CI
            mediatorReactionTimeout = config.NonNegativeFiniteDuration.ofMinutes(2),
            confirmationResponseTimeout = config.NonNegativeFiniteDuration.ofMinutes(2),
          ),
        )
      }

      participant1.synchronizers.connect_local(sequencer1, alias = daName)
      participant1.synchronizers.connect_local(sequencer2, alias = acmeName)

      Seq(daId, acmeId).foreach { synchronizerId =>
        Seq(cantonTestsPath, FooV1Path, FooV2Path).foreach { packageId =>
          participant1.dars.upload(packageId, synchronizerId = synchronizerId)
        }
      }

      eventually()(assert(participant1.synchronizers.is_connected(daId)))

      participant2.synchronizers.connect_local(sequencer2, alias = acmeName)
      // do not synchronise the vetting transactions:
      participant2.dars.upload(CantonExamplesPath, synchronizeVetting = false)
      eventually()(
        assert(participant2.synchronizers.is_connected(acmeId))
      )

      PartiesAllocator(Set(participant1, participant2))(
        newParties = Seq(aliceS -> participant1, bobS -> participant1),
        targetTopology = Map(
          aliceS -> Map(
            daId -> (PositiveInt.one, Set(participant1.id -> Submission)),
            acmeId -> (PositiveInt.one, Set(
              participant1.id -> Submission,
              participant2.id -> Submission,
            )),
          ),
          bobS -> Map(
            daId -> (PositiveInt.one, Set(participant1.id -> Submission)),
            acmeId -> (PositiveInt.one, Set(participant1.id -> Submission)),
          ),
        ),
      )

      // ensure all participants have observed a point after the topology changes before disconnecting them
      participants.local.foreach(_.testing.fetch_synchronizer_times())

      participant1.synchronizers.disconnect(acmeName)
      participant1.synchronizers.disconnect(daName)
      initialized = true
    }

    val alice = aliceS.toPartyId(participant1)
    val bob = bobS.toPartyId(participant1)
    test(alice, bob)
  }

  def withSynchronizerConnected[A](
      synchronizerAlias: SynchronizerAlias
  )(code: => A)(implicit env: TestConsoleEnvironment): A = {
    import env.*
    participant1.synchronizers.reconnect(synchronizerAlias)
    try {
      code
    } finally {
      participant1.synchronizers.disconnect(synchronizerAlias)
    }
  }

  def withContractFromParticipant2AndAcme[A](alice: PartyId, bob: PartyId)(
      code: RepairContract => A
  )(implicit env: TestConsoleEnvironment): A = {
    import env.*

    val contract = createContractInstance(participant2, acmeId, alice, bob)

    try {
      code(contract)
    } finally {
      withSynchronizerConnected(acmeName) {
        withClue(
          "Failed to observe contract on acme on participant1 to ensure p1.acme reaches clean head"
        )(
          eventually() {
            participant1.testing
              .pcs_search(acmeName, contract.contract.contractId.coid)
              .nonEmpty shouldBe true
          }
        )
      }
    }
  }
}

sealed trait RepairServiceIntegrationTestStableLf extends RepairServiceIntegrationTest {
  override protected def cantonTestsPath: String = CantonTestsPath

  "RepairService" should {

    "prevent concurrent change_assignation" when {
      "a repair command is being processed" in { implicit env =>
        import env.*
        withParticipantsInitialized { (alice, bob) =>
          val cidActive = withSynchronizerConnected(daName) {
            createContract(participant1, alice, bob).toLf
          }
          val repairStarted = Promise[Unit]()
          val releaseRepair = Promise[Unit]()
          try {
            // Create a fake repair command that we push to the queue
            val repairF = participant1.underlying.value.sync.repairService.testExecutionQueue
              .execute(
                _ => {
                  repairStarted.success(())
                  releaseRepair.future
                },
                "Test repair command",
              )
              .unwrap

            // Wait for the fake repair to enter the queue via Promise for thread-safe signaling
            timeouts.default.await_("repair command started")(repairStarted.future)

            val changeAssignationF = Future(
              participant1.repair.change_assignation(
                Seq(cidActive),
                daName,
                acmeName,
                skipInactive = false,
              )
            )

            always() {
              repairF.isCompleted shouldBe false
              // change_assignation should not run until the repair command is completed
              changeAssignationF.isCompleted shouldBe false
            }

            releaseRepair.success(())

            timeouts.default.await_("repair command")(repairF)
            timeouts.default.await_("change_assignation command")(changeAssignationF)
          } finally {
            releaseRepair.trySuccess(()).discard
          }
        }
      }
    }

    "prevent concurrent synchronizer reconnect" when {
      "a repair command is being processed" in { implicit env =>
        import env.*
        withParticipantsInitialized { (_, _) =>
          val repairStarted = Promise[Unit]()
          val releaseRepair = Promise[Unit]()
          try {
            // Create a fake repair command that we push to the queue
            val repairF = participant1.underlying.value.sync.repairService.testExecutionQueue
              .execute(
                _ => {
                  repairStarted.success(())
                  releaseRepair.future
                },
                "Test repair command",
              )
              .unwrap

            // Wait for the fake repair to enter the queue via Promise for thread-safe signaling
            timeouts.default.await_("repair command started")(repairStarted.future)

            val synchronizerReconnectF = Future(participant1.synchronizers.reconnect(daName))

            always() {
              repairF.isCompleted shouldBe false
              // Synchronizer reconnection should not run until the repair command is completed
              synchronizerReconnectF.isCompleted shouldBe false
            }

            releaseRepair.success(())

            timeouts.default.await_("repair command")(repairF)
            timeouts.default.await_("reconnect command")(synchronizerReconnectF)
          } finally {
            releaseRepair.trySuccess(()).discard
            participant1.synchronizers.disconnect(daName)
          }
        }
      }
    }
  }

  "RepairService.add_contract" should {
    "add contract" when {
      "contract doesn't exist yet (local version)" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          withContractFromParticipant2AndAcme(alice, bob) { contractInstance =>
            import env.*
            participant1.repair.add(
              daId,
              testedProtocolVersion,
              Seq(contractInstance),
              contractImportMode = Validation,
            )

            withSynchronizerConnected(daName) {
              eventually() {
                val res = participant1.testing.pcs_search(
                  daName,
                  exactId = contractInstance.contract.contractId.coid,
                )
                res.headOption.map(_._1) shouldBe Some(true)
              }
            }
          }
        }
      }

      "contract doesn't exist yet (remote version)" in { implicit env =>
        import env.*
        def queryContracts(): Seq[CreatedEvent] =
          participant1.ledger_api.state.acs.of_all().collect {
            case entry if entry.synchronizerId.contains(daId.logical) => entry.event
          }

        withParticipantsInitialized { (alice, bob) =>
          val c1 = createContractInstance(participant2, acmeId, alice, bob)
          val c2 = createContractInstance(participant2, acmeId, alice, bob)

          val acsBeforeRepair = queryContracts().toSet
          participant1_.repair.add(
            daId,
            testedProtocolVersion,
            Seq(c1, c2),
            contractImportMode = Validation,
          )

          withSynchronizerConnected(daName) {
            eventually() {
              val acsAfterRepair = queryContracts()
              val newContracts = acsAfterRepair.filterNot(acsBeforeRepair)

              newContracts should have size 2

              newContracts.zip(Seq(c1, c2)).foreach {
                case (queriedCreatedEvent, expectedRepairContract) =>
                  queriedCreatedEvent.contractId shouldBe expectedRepairContract.contractId.coid
                  CantonTimestamp
                    .fromProtoTimestamp(queriedCreatedEvent.createdAt.value)
                    .value
                    .underlying shouldBe expectedRepairContract.contract.createdAt.time

                  queriedCreatedEvent.representativePackageId shouldBe expectedRepairContract.representativePackageId
              }
            }
          }
        }
      }

      "contract is purged" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val created = withSynchronizerConnected(daName) {
            createContract(participant1, alice, bob)
          }
          val repairContract = readContractInstance(participant1, daId, created)

          participant1.repair.purge(daName, Seq(repairContract.contract.contractId))
          participant1.repair.add(
            daId,
            testedProtocolVersion,
            Seq(repairContract),
            contractImportMode = Validation,
          )
        }
      }
    }

    "not add contract" when {
      "contract is archived" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contractInstance = withSynchronizerConnected(daName) {
            createArchivedContractInstance(participant1, daId, alice, bob)
          }

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair.add(
              daId,
              testedProtocolVersion,
              Seq(contractInstance),
              contractImportMode = Validation,
            ),
            _.commandFailureMessage should include(
              "Cannot add previously archived contract ContractId("
            ),
          )
        }
      }

      "a different contract with same contract id is active" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val (contractUsd, contractChf) = withSynchronizerConnected(daName) {
            (
              createContractInstance(participant1, daId, alice, bob, "EUR"),
              createContractInstance(participant1, daId, alice, bob, "CHF"),
            )
          }

          val contractChfWithUsdContractId = {
            val fci = contractChf.contract
            contractChf.copy(contract =
              LfFatContractInst.fromCreateNode(
                fci.toCreateNode.copy(coid = contractUsd.contract.contractId),
                fci.createdAt,
                fci.authenticationData,
              )
            )
          }

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair.add(
              daId,
              testedProtocolVersion,
              Seq(contractChfWithUsdContractId),
              contractImportMode = Accept,
            ),
            _.commandFailureMessage should include(
              "exists in synchronizer, but does not match with contract being added"
            ),
          )
        }
      }

      "contract authentication behavior based on ContractImportMode" should {

        // Helper to generate a completely novel, unauthenticated contract by faking the Contract ID.
        // This avoids polluting the sequencer, ensuring the node doesn't crash upon reconnection.
        def generateTamperedContract(alice: PartyId, bob: PartyId, currency: String)(implicit
            env: TestConsoleEnvironment
        ): RepairContract = {
          import env.*

          val baseContract = withSynchronizerConnected(daName) {
            createContractInstance(participant1, daId, alice, bob, currency)
          }

          // Mutate the last character of the hex string to create a syntactically valid but cryptographically faked ID
          val originalCidStr = baseContract.contract.contractId.coid
          val newLastChar = if (originalCidStr.last == '0') '1' else '0'
          val fakeCidStr = originalCidStr.init + newLastChar
          val fakeCid = LfContractId.assertFromString(fakeCidStr)

          val fci = baseContract.contract
          baseContract.copy(contract =
            LfFatContractInst.fromCreateNode(
              fci.toCreateNode.copy(coid = fakeCid), // The faked ID alone makes it fail auth
              fci.createdAt,
              fci.authenticationData,
            )
          )
        }

        "fail validation when tampered and mode is Validation" in { implicit env =>
          withParticipantsInitialized { (alice, bob) =>
            import env.*
            val tamperedContract = generateTamperedContract(alice, bob, "YEN")

            // Validation mode strictly checks the hash/signature and must reject the faked ID
            loggerFactory.assertThrowsAndLogs[CommandFailure](
              participant1.repair.add(
                acmeId,
                testedProtocolVersion,
                Seq(tamperedContract),
                contractImportMode = Validation,
              ),
              _.commandFailureMessage should include("Failed to authenticate contract with id"),
            )
          }
        }

        "bypass validation when tampered and mode is Accept" in { implicit env =>
          withParticipantsInitialized { (alice, bob) =>
            import env.*
            val tamperedContract = generateTamperedContract(alice, bob, "RUB")

            // Accept mode bypasses strict cryptographic validation, accepts the contract as is
            participant1.repair.add(
              acmeId,
              testedProtocolVersion,
              Seq(tamperedContract),
              contractImportMode = Accept,
            )

            // Verify the faked contract was successfully forced into the ACS
            withSynchronizerConnected(acmeName) {
              eventually() {
                val res = participant1.testing.pcs_search(
                  acmeName,
                  exactId = tamperedContract.contract.contractId.coid,
                )
                res.headOption.map(_._1) shouldBe Some(true)
              }
            }
          }
        }
      }
    }
  }

  "RepairService.purge_contract" should {
    "purge contract" when {
      "contract is active" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contract = withSynchronizerConnected(daName) {
            createContractInstance(participant1, daId, alice, bob)
          }

          val offsetBeforePurge = participant1.ledger_api.state.end()
          participant1.repair.purge(daName, Seq(contract.contract.contractId))

          withSynchronizerConnected(daName) {
            eventually() {
              val res =
                participant1.testing.pcs_search(
                  daName,
                  exactId = contract.contract.contractId.coid,
                )
              res.headOption.map(_._1) shouldBe Some(false)

              // Assert the synthetically generated purge event
              assertContractPurgeEvent(contract, alice, bob, offsetBeforePurge)
            }
          }
        }
      }
    }

    "skip purging contract" when {
      "contract is reassigned away and ignore flag set" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contractId = withSynchronizerConnected(daName) {
            val cid = createContract(participant1, alice, bob)
            withSynchronizerConnected(acmeName) {
              participant1.ledger_api.commands
                .submit_unassign(bob, Seq(cid.toLf), daId, acmeId)
            }.discard
            cid
          }

          val offsetBeforePurge = participant1.ledger_api.state.end()
          participant1.repair.purge(daName, Seq(contractId.toLf), ignoreAlreadyPurged = true)

          withSynchronizerConnected(daName) {
            eventually() {
              val res = participant1.testing.pcs_search(daName, exactId = contractId.toLf.coid)
              res.headOption.map { case (isActive, _) => isActive } shouldBe Some(false)
            }
          }

          val unassignmentsAfterPurge = participant1.ledger_api.updates
            .reassignments(
              partyIds = Set(alice, bob),
              completeAfter = PositiveInt.tryCreate(Int.MaxValue),
              beginOffsetExclusive = offsetBeforePurge,
              endOffsetInclusive = Some(participant1.ledger_api.state.end()),
            )
            .collect { case unassigned: UpdateService.UnassignedWrapper => unassigned.events }
            .flatten
            .filter(_.contractId == contractId.toLf.coid)

          unassignmentsAfterPurge shouldBe empty
        }
      }
    }

    "error purging contract" when {
      "contract is reassigned away and ignore flag not set" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contractId = withSynchronizerConnected(daName) {
            val cid = createContract(participant1, alice, bob)
            withSynchronizerConnected(acmeName) {
              participant1.ledger_api.commands
                .submit_unassign(bob, Seq(cid.toLf), daId, acmeId)
            }.discard
            cid
          }

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair
              .purge(daName, Seq(contractId.toLf), ignoreAlreadyPurged = false),
            _.commandFailureMessage should include("cannot be purged: reassigned away contract"),
          )
        }
      }

      "no contract id to purge specified" in { implicit env =>
        withParticipantsInitialized { (_, _) =>
          import env.*
          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair.purge(daName, Seq.empty, ignoreAlreadyPurged = false),
            _.commandFailureMessage should include("Missing contract ids to purge"),
          )
        }
      }

      "contract doesn't exist or is archived und ignore flag not set" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          withContractFromParticipant2AndAcme(alice, bob) { contractInstance =>
            import env.*

            loggerFactory.assertThrowsAndLogs[CommandFailure](
              participant1.repair.purge(
                daName,
                Seq(contractInstance.contract.contractId),
                ignoreAlreadyPurged = false,
              ),
              _.commandFailureMessage should include("cannot be purged: unknown contract"),
            )

            val contractIdToBeArchived =
              withSynchronizerConnected(daName) {
                createArchivedContract(participant1, alice, bob)
              }

            loggerFactory.assertThrowsAndLogs[CommandFailure](
              participant1.repair
                .purge(daName, Seq(contractIdToBeArchived.toLf), ignoreAlreadyPurged = false),
              _.commandFailureMessage should include("cannot be purged: archived contract"),
            )
          }
        }
      }
    }
  }

  "repair.change_assignation" should {
    "update contracts" when {
      "contract active at source and not existing at target" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val cidActive = withSynchronizerConnected(daName) {
            createContract(participant1, alice, bob).toLf
          }
          participant1.repair.change_assignation(
            Seq(cidActive),
            daName,
            acmeName,
            skipInactive = false,
          )

          withSynchronizerConnected(daName) {
            participant1.testing
              .pcs_search(daName, exactId = cidActive.coid)
              .headOption
              .map(_._1) shouldBe Some(false)
          }

          withSynchronizerConnected(acmeName) {
            participant1.testing
              .pcs_search(acmeName, exactId = cidActive.coid)
              .headOption
              .map(_._1) shouldBe Some(true)
          }
        }
      }

      "use the creating package as the representative package if available" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val cidActive = withSynchronizerConnected(daName) {
            createFooV1Contract(participant1, alice, bob).toLf
          }

          participant1.ledger_api.state.acs
            .find_generic(alice, _.contractId == cidActive.coid)
            .event
            .representativePackageId shouldBe FooV1.PACKAGE_ID

          participant1.repair.change_assignation(
            Seq(cidActive),
            daName,
            acmeName,
            skipInactive = false,
          )

          participant1.ledger_api.state.acs
            .find_generic(alice, _.contractId == cidActive.coid)
            .event
            .representativePackageId shouldBe FooV1.PACKAGE_ID

        }
      }

      "move back and forth a contract" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contract = withSynchronizerConnected(daName) {
            createContractInstance(participant1, daId, alice, bob)
          }
          val cid = contract.contract.contractId

          val synchronizers = Seq(acmeName, daName)

          def checkContractActiveness(where: SynchronizerAlias): Assertion =
            forAll(synchronizers) { synchronizer =>
              withSynchronizerConnected(synchronizer) {
                participant1.testing
                  .pcs_search(synchronizer, exactId = cid.coid)
                  .headOption
                  .map(_._1) shouldBe Some(synchronizer == where)
              }
            }

          // Move contract there and back
          participant1.repair.change_assignation(Seq(cid), daName, acmeName, skipInactive = false)
          participant1.repair.change_assignation(Seq(cid), acmeName, daName, skipInactive = false)

          checkContractActiveness(daName)

          // Now another three rounds
          participant1.repair.change_assignation(Seq(cid), daName, acmeName, skipInactive = false)
          participant1.repair.change_assignation(Seq(cid), acmeName, daName, skipInactive = false)
          participant1.repair.change_assignation(Seq(cid), daName, acmeName, skipInactive = false)

          checkContractActiveness(acmeName)
        }
      }

      "allow changing the assignation of purged contracts" in { implicit env =>
        /*
        Ensures that in the following scenario
          da   ------- create --------- purge -----------
          acme ----------------------------------- add ---
        we can do a change_assignation from acme to da.
         */

        withParticipantsInitialized { (alice, _) =>
          import env.*

          val contract = withSynchronizerConnected(daName) {
            createContractInstance(participant1, daId, alice, alice)
          }
          val cid = contract.contract.contractId

          participant1.repair.purge(daName, Seq(cid))
          participant1.repair.add(
            acmeId,
            testedProtocolVersion,
            Seq(contract),
            contractImportMode = Validation,
          )
          participant1.repair.change_assignation(Seq(cid), acmeName, daName)
        }
      }
    }

    "error moving contracts" when {
      "contract does not exist at source" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          withContractFromParticipant2AndAcme(alice, bob) { contractInstance =>
            import env.*
            loggerFactory.assertThrowsAndLogs[CommandFailure](
              participant1.repair.change_assignation(
                Seq(contractInstance.contract.contractId),
                daName,
                acmeName,
                skipInactive = false,
              ),
              _.commandFailureMessage should (include(
                "Cannot change contract assignation"
              ) and include("does not exist in source synchronizer")),
            )
          }
        }
      }

      "contract is archived at source" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          withContractFromParticipant2AndAcme(alice, bob) { _ =>
            import env.*
            val cidArchived = withSynchronizerConnected(daName) {
              createArchivedContract(participant1, alice, bob).toLf
            }
            loggerFactory.assertThrowsAndLogs[CommandFailure](
              participant1.repair
                .change_assignation(Seq(cidArchived), daName, acmeName, skipInactive = false),
              _.commandFailureMessage should (include(
                "Cannot change contract assignation"
              ) and include("has been archived")),
            )
          }
        }
      }

      "modified contract with same contract id already exists" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val (activeContract, activeContractModified) = withSynchronizerConnected(daName) {
            (
              createContractInstance(participant1, daId, alice, bob, "EUR"),
              createContractInstance(participant1, daId, alice, bob, "CHF"),
            )
          }

          val cidActive = activeContract.contract.contractId
          val modifiedContractId = {
            val fci = activeContractModified.contract
            activeContractModified.copy(contract =
              LfFatContractInst.fromCreateNode(
                fci.toCreateNode.copy(coid = cidActive),
                fci.createdAt,
                fci.authenticationData,
              )
            )
          }

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair.add(
              acmeId,
              testedProtocolVersion,
              Seq(modifiedContractId),
              contractImportMode = Accept,
            ),
            _.commandFailureMessage should include(
              s"already exists in the contract store, but differs from contract to be created"
            ),
          )
        }
      }

      "contract already exists at target" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val (activeContract1, activeContract2) = withSynchronizerConnected(daName) {
            (
              createContractInstance(participant1, daId, alice, bob),
              createContractInstance(participant1, daId, alice, bob),
            )
          }

          val cidActive1 = activeContract1.contract.contractId
          val cidActive2 = activeContract2.contract.contractId

          participant1.repair.add(
            acmeId,
            testedProtocolVersion,
            Seq(activeContract1),
            contractImportMode = Validation,
          )
          participant1.repair.add(
            acmeId,
            testedProtocolVersion,
            Seq(activeContract2),
            contractImportMode = Validation,
          )

          participant1.repair.purge(
            acmeName,
            Seq(cidActive1),
          ) // purge contract1 in target synchronizer

          withSynchronizerConnected(acmeName) {
            participant1.testing
              .pcs_search(acmeName, exactId = cidActive1.coid)
              .headOption
              .map(_._1) shouldBe Some(false)
          }

          participant1.repair.add(
            acmeId,
            testedProtocolVersion,
            Seq(activeContract2),
            contractImportMode = Validation,
          )

          withSynchronizerConnected(acmeName) {
            participant1.testing
              .pcs_search(acmeName, exactId = cidActive1.coid)
              .headOption
              .map(_._1) shouldBe Some(false)
          }

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair
              .change_assignation(Seq(cidActive2), daName, acmeName, skipInactive = false),
            _.commandFailureMessage should include(
              "in source synchronizer exists in target synchronizer with status Active"
            ),
          )
        }
      }

      "contract has been unassigned of source" in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contractInstance = withSynchronizerConnected(daName) {
            val created = createContract(participant1, alice, bob)
            val contract = readContractInstance(participant1, daId, created)
            withSynchronizerConnected(acmeName) {
              participant1.ledger_api.commands
                .submit_unassign(bob, Seq(created.toLf), daId, acmeId)
            }.discard
            contract
          }
          val contractId = contractInstance.contract.contractId
          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair
              .change_assignation(Seq(contractId), daName, acmeName, skipInactive = false),
            _.commandFailureMessage should include("has been reassigned to "),
          )
        }
      }

      "contract stakeholders are not hosted on target synchronizer" in { implicit env =>
        withParticipantsInitialized { (_, _) =>
          import env.*

          val contractInstance = withSynchronizerConnected(daName) {
            // Create a fresh party that only exists on the source synchronizer
            // because the participant has not yet connected to the target synchronizer when we move the contract
            val charlie =
              participant1.parties.enable(
                "Charlie",
                synchronizeParticipants = Nil,
                synchronizer = daName,
              )

            val created = createContract(participant1, charlie, charlie)
            val contract = readContractInstance(participant1, daId, created)
            contract
          }
          val contractId = contractInstance.contract.contractId

          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair
              .change_assignation(Seq(contractId), daName, acmeName, skipInactive = false),
            _.commandFailureMessage should include("without at least one stakeholder of"),
          )
        }
      }
    }
  }

  @nowarn("msg=Marked as deprecated in proto file")
  private def assertContractPurgeEvent(
      contract: RepairContract,
      alice: Party,
      bob: Party,
      offsetBeforePurge: Long,
  )(implicit env: FixtureParam): Assertion = {
    import env.*

    // If enableAllLedgerApiReassignments is set, the purge is represented as an Unassigned event. Otherwise, it is
    // represented as an Unassigned event if the reassignment counter is non-zero, and as a synthetic Archive event
    // if the reassignment counter is zero.
    val multiSynchronizerSupport =
      participant1.config.parameters.enableAllLedgerApiReassignments ||
        contract.reassignmentCounter != ReassignmentCounter.Genesis

    val eventFormat = EventFormat(
      filtersByParty =
        Map(alice.toProtoPrimitive -> Filters(Nil), bob.toProtoPrimitive -> Filters(Nil)),
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = None,
    )
    val updateWithPurge = participant1.ledger_api.updates
      .updates(
        beginOffsetExclusive = offsetBeforePurge,
        updateFormat = UpdateFormat(
          includeReassignments = Some(eventFormat),
          includeTransactions = Some(
            TransactionFormat(
              eventFormat = Some(eventFormat),
              transactionShape = TRANSACTION_SHAPE_LEDGER_EFFECTS,
            )
          ),
          includeTopologyEvents = None,
          includeTransactionsAndReassignments = None,
        ),
        completeAfter = PositiveInt.tryCreate(1),
        resultFilter = {
          case unassignment: UpdateService.UnassignedWrapper =>
            multiSynchronizerSupport && unassignment.events.exists(
              _.contractId == contract.contract.contractId.coid
            )
          case transaction: UpdateService.TransactionWrapper =>
            !multiSynchronizerSupport && transaction.transaction.events.exists { event =>
              event.event.exercised.exists(_.contractId == contract.contract.contractId.coid)
            }
          case _ => false
        },
      )

    if (multiSynchronizerSupport) {
      // Fetch the synthetically created Unassigned event for the purged contract from the Ledger API
      val unassignedEventForPurgedContract = updateWithPurge.collectFirst {
        case reassignment: UpdateService.ReassignmentWrapper =>
          reassignment.reassignment.events.loneElement.event.unassigned.value
      }.value

      unassignedEventForPurgedContract.contractId shouldBe contract.contract.contractId.coid
      unassignedEventForPurgedContract.witnessParties should contain theSameElementsAs contract.contract.stakeholders
      unassignedEventForPurgedContract.packageName shouldBe contract.contract.packageName

      unassignedEventForPurgedContract.templateId.value.packageId shouldBe contract.contract.templateId.packageId
      unassignedEventForPurgedContract.templateId.value.moduleName shouldBe contract.contract.templateId.qualifiedName.module.toString
      unassignedEventForPurgedContract.templateId.value.entityName shouldBe contract.contract.templateId.qualifiedName.name.toString

      unassignedEventForPurgedContract.source shouldBe daId.logical.toProtoPrimitive
      unassignedEventForPurgedContract.target shouldBe daId.logical.toProtoPrimitive

      unassignedEventForPurgedContract.reassignmentCounter shouldBe contract.reassignmentCounter.unwrap + 1
    } else {
      // Fetch from the Ledger API the synthetically created Archive event for the purged contract
      val exercisedEventForPurgedContract = updateWithPurge
        .collect { case UpdateService.TransactionWrapper(transaction) =>
          transaction.events
        }
        .flatMap(_.map(_.event))
        .collectFirst {
          case Event.Exercised(value) if value.contractId == contract.contract.contractId.coid =>
            value
        }
        .value

      // Generate an organic Archive event to use as reference for comparison with the synthetic purge event
      val iou = createContract(participant1, participant1.id.adminParty, participant1.id.adminParty)
      val referenceArchiveEvent = participant1.ledger_api.javaapi.commands
        .submit(
          Seq(participant1.id.adminParty),
          iou.exerciseArchive().commands().asScala.toSeq,
          transactionShape = TRANSACTION_SHAPE_LEDGER_EFFECTS,
        )
        .getEvents
        .asScala
        .loneElement
        .asScalaProtoExercised
        .value

      // Compare the synthetic purge event with the reference archive event, ignoring fields that are expected to differ
      exercisedEventForPurgedContract.copy(
        nodeId = 0,
        offset = 0L,
        contractId = "",
        actingParties = Seq.empty,
        witnessParties = Seq.empty,
        lastDescendantNodeId = 0,
      ) shouldBe referenceArchiveEvent.copy(
        nodeId = 0,
        offset = 0L,
        contractId = "",
        actingParties = Seq.empty,
        witnessParties = Seq.empty,
        lastDescendantNodeId = 0,
      )

      // Compare left-out properties against original contract
      exercisedEventForPurgedContract.contractId shouldBe contract.contract.contractId.coid
      exercisedEventForPurgedContract.witnessParties should contain theSameElementsAs contract.contract.stakeholders
      exercisedEventForPurgedContract.actingParties should contain theSameElementsAs contract.contract.signatories
    }
  }
}

sealed trait RepairServiceIntegrationTestLF23 extends RepairServiceIntegrationTest {
  override def cantonTestsPath: String = CantonTestsLF23Path

  "RepairService.addContract" should {
    "not add contract" when {
      "contract has empty maintainers" in { implicit env =>
        withParticipantsInitialized { (alice, _) =>
          import env.*

          val pureCrypto = participant1.underlying.map(_.cryptoPureApi).value
          val authenticatedContractIdVersion = CantonContractIdVersion.maxV1
          val creationTime = CreationTime.CreatedAt(environment.clock.now.toLf)
          val contractIdSuffixer =
            new ContractIdSuffixer(pureCrypto, authenticatedContractIdVersion)
          val contractIdAbsolutizer =
            new ContractIdAbsolutizer(
              testedProtocolVersionValidation,
              pureCrypto,
              ContractIdAbsolutizationDataV1,
            )

          // We can't create the contract with Canton, so we have to hand-craft it.
          val module = "BasicKeys"
          val template = "NoMaintainer"
          val pkg =
            participant1.packages.find_by_module(module).headOption.map(_.packageId).value

          val lfNoMaintainerTemplateId =
            LfTemplateId(
              Ref.PackageId.assertFromString(pkg),
              Ref.QualifiedName.assertFromString(s"$module:$template"),
            )
          val lfPackageName = Ref.PackageName.assertFromString("CantonTestsLF23")
          val keyWithMaintainers = ExampleTransactionFactory.globalKeyWithMaintainers(
            LfGlobalKey(
              lfNoMaintainerTemplateId,
              lfPackageName,
              Value.ValueUnit,
              crypto.Hash.hashPrivateKey("dummy-key-hash"),
            ),
            Set.empty,
            LfSerializationVersion.V2,
          )

          val contractSalt = ContractSalt.createV1(pureCrypto)(
            transactionUuid = new UUID(1L, 1L),
            psid = daId,
            mediator = MediatorGroupRecipient(MediatorGroupIndex.one),
            viewParticipantDataSalt = TestSalt.generateSalt(1),
            createIndex = 0,
            viewPosition = ViewPosition(List.empty),
          )
          val unsuffixedContractId = LfContractId.V1(ExampleTransactionFactory.lfHash(1337))

          val unsuffixedCreateNode =
            LfNodeCreate(
              unsuffixedContractId,
              lfPackageName,
              lfNoMaintainerTemplateId,
              ValueRecord(None, ImmArray(None -> ValueParty(alice.toLf))),
              Set(alice.toLf),
              Set(alice.toLf),
              Some(keyWithMaintainers.unversioned),
              LfSerializationVersion.V2,
            )

          val contractHash = TestEngine
            .syncContractHasher(loggerFactory, cantonTestsPath)
            .hash(
              unsuffixedCreateNode,
              contractIdSuffixer.contractHashingMethod,
            )

          val ContractIdSuffixer.RelativeSuffixResult(
            suffixedCreateNode,
            _,
            _,
            authenticationData,
          ) = contractIdSuffixer
            .relativeSuffixForLocalContract(
              contractSalt,
              creationTime,
              unsuffixedCreateNode,
              contractHash,
            )
            .valueOr(err => fail(s"Failed to generate contract suffix: $err"))

          val suffixedContractInstance = LfFatContractInst.fromCreateNode(
            suffixedCreateNode,
            creationTime,
            authenticationData.toLfBytes,
          )
          val absolutizedContractInstance =
            contractIdAbsolutizer.absolutizeFci(suffixedContractInstance).value
          loggerFactory.assertThrowsAndLogs[CommandFailure](
            participant1.repair.add(
              daId,
              testedProtocolVersion,
              Seq(
                RepairContract(
                  daId,
                  absolutizedContractInstance,
                  ReassignmentCounter.Genesis,
                  absolutizedContractInstance.templateId.packageId,
                )
              ),
              contractImportMode = Validation,
            ),
            _.commandFailureMessage should (
              include("InvalidIndependentOfSystemState") and include(
                "key without maintainers"
              )
            ),
          )
        }
      }
    }
  }
}

/** Enables the alpha multi-synchronizer support flag for a given test runner.
  *
  * Multi-synchronizer support is necessary for tests requiring an accurate `ReassignmentCounter`
  * when adding contracts via `repair.add` (which delegates to `repair.import_acs` for this
  * capability).
  */
sealed trait WithMultiSynchronizerSupport extends RepairServiceIntegrationTest {
  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2_S1M1_S1M1
      .addConfigTransforms(
        ConfigTransforms.enableAdvancedCommands(FeatureFlag.Repair),
        ConfigTransforms.updateAllParticipantConfigs_(
          _.focus(_.parameters.enableAllLedgerApiReassignments).replace(true)
        ),
        ConfigTransforms.enableMultiSynchronizerTopologyFeatureFlag,
      )
}

/** Contains tests that ONLY work when enableAllLedgerApiReassignments = true */
sealed trait RepairServiceMultiSynchronizerTests extends RepairServiceIntegrationTest {

  "RepairServiceMultiSynchronizerTests" must {

    "run test only with enabled `enableAllLedgerApiReassignments`" in { implicit env =>
      import env.*

      participants.local.foreach { participant =>
        assert(
          participant.config.parameters.enableAllLedgerApiReassignments,
          s"enableAllLedgerApiReassignments must be true for ${participant.name} in this test suite",
        )
      }
    }
  }

  "RepairService.add_contract (multi-synchronizer support)" should {
    "add contract" when {
      "contract has been unassigned" taggedAs SecurityTest(
        SecurityTest.Property.Integrity,
        "virtual shared ledger",
        Attack(
          "a participant",
          "initiates an unassignment, but the assignment cannot be completed due to concurrent topology changes",
          "resurrect the contract via repair",
        ),
      ) in { implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          import env.*

          val contractInstance = withSynchronizerConnected(daName) {
            val created = createContract(participant1, alice, bob)
            val contract = readContractInstance(participant1, daId, created)
            withSynchronizerConnected(acmeName) {
              participant1.ledger_api.commands
                .submit_unassign(bob, Seq(created.toLf), daId, acmeId)
            }.discard

            eventually() {
              val res =
                participant1.testing.pcs_search(daName, exactId = contract.contract.contractId.coid)
              res.headOption.map(_._1) shouldBe Some(false)
            }

            createContractInstance(participant1, daId, alice, bob).discard
            contract.copy(reassignmentCounter = ReassignmentCounter(2))
          }

          participant1.repair.add(
            daId,
            testedProtocolVersion,
            Seq(contractInstance),
            contractImportMode = Validation,
          )

          withSynchronizerConnected(daName) {
            eventually() {
              val res = participant1.testing.pcs_search(
                daName,
                exactId = contractInstance.contract.contractId.coid,
              )
              res.headOption.map(_._1) shouldBe Some(true)
            }
          }
        }
      }
    }
  }
}

/** Contains tests that ONLY work when enableAllLedgerApiReassignments = false, i.e. when repairs
  * are represented as Created/Archive events for contracts with a zero reassignment counter and as
  * Assigned/Unassigned events otherwise.
  */
@nowarn("msg=Marked as deprecated in proto file")
sealed trait RepairServiceMixedRepresentationTests extends RepairServiceIntegrationTest {

  /** Returns the updates on `daId` referencing any of the `contracts`, starting after
    * `beginOffsetExclusive`
    */
  private def repairUpdatesOnDa(
      contracts: Seq[RepairContract],
      alice: PartyId,
      bob: PartyId,
      beginOffsetExclusive: Long,
      expectedUpdates: Int,
  )(implicit env: TestConsoleEnvironment): Seq[UpdateService.UpdateWrapper] = {
    import env.*

    val contractIds = contracts.map(_.contract.contractId.coid).toSet
    val eventFormat = EventFormat(
      filtersByParty =
        Map(alice.toProtoPrimitive -> Filters(Nil), bob.toProtoPrimitive -> Filters(Nil)),
      filtersForAnyParty = None,
      verbose = true,
      filtersByContractId = None,
    )

    participant1.ledger_api.updates.updates(
      beginOffsetExclusive = beginOffsetExclusive,
      updateFormat = UpdateFormat(
        includeReassignments = None,
        includeTransactions = None,
        includeTopologyEvents = None,
        includeTransactionsAndReassignments = Some(
          TransactionFormat(
            eventFormat = Some(eventFormat),
            transactionShape = TRANSACTION_SHAPE_LEDGER_EFFECTS,
          )
        ),
      ),
      completeAfter = PositiveInt.tryCreate(expectedUpdates),
      synchronizerFilter = Some(daId.logical),
      resultFilter = {
        case UpdateService.TransactionWrapper(transaction) =>
          transaction.events.exists { event =>
            event.event.created.exists(c => contractIds.contains(c.contractId)) ||
            event.event.exercised.exists(e => contractIds.contains(e.contractId))
          }
        case assigned: UpdateService.AssignedWrapper =>
          assigned.events.exists(_.createdEvent.exists(c => contractIds.contains(c.contractId)))
        case unassigned: UpdateService.UnassignedWrapper =>
          unassigned.events.exists(e => contractIds.contains(e.contractId))
        case _ => false
      },
    )
  }

  "RepairServiceMixedRepresentationTests" must {
    "run test only with disabled `enableAllLedgerApiReassignments`" in { implicit env =>
      import env.*

      participants.local.foreach { participant =>
        assert(
          !participant.config.parameters.enableAllLedgerApiReassignments,
          s"enableAllLedgerApiReassignments must be false for ${participant.name} in this test suite",
        )
      }
    }
  }

  "RepairService (mixed representation)" should {
    "represent added and purged contracts depending on their reassignment counter" in {
      implicit env =>
        withParticipantsInitialized { (alice, bob) =>
          withContractFromParticipant2AndAcme(alice, bob) { zeroCounterContract =>
            withContractFromParticipant2AndAcme(alice, bob) { contract =>
              import env.*

              val nonZeroCounterContract =
                contract.copy(reassignmentCounter = ReassignmentCounter(3))
              val contracts = Seq(zeroCounterContract, nonZeroCounterContract)
              val contractIds = contracts.map(_.contract.contractId.coid)

              val zeroCounterCid = zeroCounterContract.contract.contractId.coid
              val nonZeroCounterCid = nonZeroCounterContract.contract.contractId.coid

              clue("Add a contract with zero and a contract with non-zero reassignment counter") {
                val offsetBeforeAdd = participant1.ledger_api.state.end()

                participant1.repair.add(
                  daId,
                  testedProtocolVersion,
                  contracts,
                  contractImportMode = Validation,
                )

                val updates = repairUpdatesOnDa(
                  contracts,
                  alice,
                  bob,
                  offsetBeforeAdd,
                  expectedUpdates = 2,
                )

                // The contract with zero reassignment counter is represented as a Created event
                val createdEvents = updates.collect {
                  case UpdateService.TransactionWrapper(transaction) =>
                    transaction.events.flatMap(_.event.created)
                }.flatten
                createdEvents.map(_.contractId) should contain theSameElementsAs Seq(
                  zeroCounterCid
                )

                // The contract with non-zero reassignment counter is represented as an Assigned event
                val assignedEvent = updates
                  .collect { case assigned: UpdateService.AssignedWrapper =>
                    assigned.events
                  }
                  .flatten
                  .loneElement
                assignedEvent.createdEvent.value.contractId shouldBe nonZeroCounterCid
                assignedEvent.reassignmentCounter shouldBe 3L
                assignedEvent.source shouldBe daId.logical.toProtoPrimitive
                assignedEvent.target shouldBe daId.logical.toProtoPrimitive

                updates.collect { case unassigned: UpdateService.UnassignedWrapper =>
                  unassigned
                } shouldBe empty
              }

              clue("The active contracts expose the correct reassignment counters") {
                val activeContracts = participant1.ledger_api.state.acs
                  .active_contracts_of_party(alice)
                  .filter(c => contractIds.contains(c.getCreatedEvent.contractId))
                  .map(c => c.getCreatedEvent.contractId -> c.reassignmentCounter)
                  .toMap

                activeContracts shouldBe Map(zeroCounterCid -> 0L, nonZeroCounterCid -> 3L)
              }

              clue("Purge both contracts") {
                val offsetBeforePurge = participant1.ledger_api.state.end()

                participant1.repair.purge(daName, contracts.map(_.contract.contractId))

                val updates = repairUpdatesOnDa(
                  contracts,
                  alice,
                  bob,
                  offsetBeforePurge,
                  expectedUpdates = 2,
                )

                // The contract with zero reassignment counter is represented as an Archive event
                val archiveEvent = updates
                  .collect { case UpdateService.TransactionWrapper(transaction) =>
                    transaction.events.flatMap(_.event.exercised)
                  }
                  .flatten
                  .loneElement
                archiveEvent.contractId shouldBe zeroCounterCid
                archiveEvent.consuming shouldBe true
                archiveEvent.choice shouldBe "Archive"

                // The contract with non-zero reassignment counter is represented as an Unassigned event
                val unassignedEvent = updates
                  .collect { case unassigned: UpdateService.UnassignedWrapper =>
                    unassigned.events
                  }
                  .flatten
                  .loneElement
                unassignedEvent.contractId shouldBe nonZeroCounterCid
                unassignedEvent.reassignmentCounter shouldBe 4L
                unassignedEvent.source shouldBe daId.logical.toProtoPrimitive
                unassignedEvent.target shouldBe daId.logical.toProtoPrimitive

                updates.collect { case assigned: UpdateService.AssignedWrapper =>
                  assigned
                } shouldBe empty
              }

              withSynchronizerConnected(daName) {
                eventually() {
                  contracts.foreach { c =>
                    participant1.testing
                      .pcs_search(daName, exactId = c.contract.contractId.coid)
                      .headOption
                      .map(_._1) shouldBe Some(false)
                  }
                }
              }
            }
          }
        }
    }
  }
}

sealed trait RepairServiceBftSequencerPostgresTest {
  self: SharedEnvironment =>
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

trait CacheDisabled extends RepairServiceIntegrationTest {
  override def environmentDefinition: EnvironmentDefinition =
    super.environmentDefinition
      .addConfigTransform(ConfigTransforms.disableCache)
}

trait ImfoBufferEnabled extends RepairServiceIntegrationTest {
  override def environmentDefinition: EnvironmentDefinition =
    super.environmentDefinition
      .addConfigTransforms(ConfigTransforms.updateAllParticipantConfigs { case (_, config) =>
        config
          .focus(_.ledgerApi.indexService.maxTransactionsInMemoryFanOutBufferSize)
          .replace(1000)
      })
}

final class RepairServiceIntegrationTestPostgresStableLf
    extends RepairServiceIntegrationTestStableLf
    with CacheDisabled
    with RepairServiceBftSequencerPostgresTest
    with RepairServiceMixedRepresentationTests

final class RepairServiceIntegrationTestPostgresStableLf_MultiSync
    extends RepairServiceIntegrationTestStableLf
    with CacheDisabled
    with RepairServiceBftSequencerPostgresTest
    with WithMultiSynchronizerSupport
    with RepairServiceMultiSynchronizerTests

final class RepairServiceIntegrationTestPostgresLF23
    extends RepairServiceIntegrationTestLF23
    with CacheDisabled
    with RepairServiceBftSequencerPostgresTest

final class RepairServiceIntegrationTestImfoEnabledStableLf
    extends RepairServiceIntegrationTestStableLf
    with ImfoBufferEnabled
    with RepairServiceBftSequencerPostgresTest
    with RepairServiceMixedRepresentationTests

final class RepairServiceIntegrationTestImfoEnabledStableLf_MultiSync
    extends RepairServiceIntegrationTestStableLf
    with ImfoBufferEnabled
    with RepairServiceBftSequencerPostgresTest
    with WithMultiSynchronizerSupport
    with RepairServiceMultiSynchronizerTests

final class RepairServiceIntegrationTestImfoEnabledLF23
    extends RepairServiceIntegrationTestLF23
    with ImfoBufferEnabled
    with RepairServiceBftSequencerPostgresTest
