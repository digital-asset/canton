// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests

import com.digitalasset.canton.BigDecimalImplicits.*
import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.LocalParticipantReference
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.error.MediatorError.MalformedMessage
import com.digitalasset.canton.examples.java.iou.{Amount, Iou}
import com.digitalasset.canton.integration.plugins.UseBftSequencer.MultiSynchronizer
import com.digitalasset.canton.integration.plugins.{
  UseBftSequencer,
  UsePostgres,
  UseProgrammableSequencer,
}
import com.digitalasset.canton.integration.tests.examples.IouSyntax
import com.digitalasset.canton.integration.util.{
  AcsInspection,
  EntitySyntax,
  PartiesAllocator,
  TestUtils,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.logging.{LogEntry, SuppressionRule}
import com.digitalasset.canton.participant.protocol.TransactionProcessor.SubmissionErrors.{
  NoProcessableView,
  NoViewWithValidRecipients,
}
import com.digitalasset.canton.participant.protocol.validation.TransactionConfirmationResponsesFactory
import com.digitalasset.canton.participant.store.DamlPackageStore
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.LocalRejectError.MalformedRejects.{
  ModelConformance,
  Payloads,
}
import com.digitalasset.canton.sequencing.protocol.MemberRecipient
import com.digitalasset.canton.synchronizer.sequencer.*
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Submission
import com.digitalasset.canton.topology.transaction.{ParticipantPermission, VettedPackage}
import com.digitalasset.canton.topology.{ParticipantId, PartyId}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTest, config}
import com.digitalasset.daml.lf.archive.DarParser
import io.grpc.Status.Code
import monocle.macros.syntax.lens.*
import org.scalatest.Assertion
import org.slf4j.event.Level

import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.jdk.DurationConverters.*

/*
The goal of this test is to ensure that concurrent confirmation request submission and topology
changes yields a command rejection

More precisely, if we denote by
- s_submission the topology snapshot used when creating a confirmation request
- s_request the topology snapshot used to validate the request (i.e., the topology at the sequencing time of the request),
then we want to assert that a command rejection is emitted in the following cases:
- a required package is unvetted
  s_submission has package P vetted on P1
  s_request has package P unvetted on P1
- set of hosting participants is extended
  s_submission contains party to participant mapping (party -> [P1, P2])
  s_request contains party to participant mapping (party -> [P1, P2, P3])
- set of hosting participants is shrunk
  s_submission contains party to participant mapping (party -> [P1, P2, P3])
  s_request contains party to participant mapping (party -> [P1, P2])

Setup:
- alice hosted on P1
- P2 and P3 for the multi-hosted parties
 */
sealed trait CommandRejectionConcurrentRequestTopologyChangeIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with AcsInspection
    with HasProgrammableSequencer
    with EntitySyntax {

  private val alice = "alice"
  private var aliceId: PartyId = _

  private var programmableSequencer: ProgrammableSequencer = _

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P4_S1M1
      .addConfigTransforms(
        ConfigTransforms.useStaticTime,
        // Reduce max delay between submission and sequencing topology timestamp to be < maxSequencingTime
        _.focus(_.parameters.timeouts.processing.topologyChangeWarnDelay)
          .replace(config.NonNegativeDuration.tryFromDuration(10.seconds)),
      )
      .withSetup { implicit env =>
        import env.*

        participants.all.synchronizers.connect_local(sequencer1, alias = daName)
        participants.all.dars.upload(BaseTest.CantonExamplesPath)

        PartiesAllocator(participants.all.toSet)(
          Seq(alice -> participant1),
          Map(alice -> Map(daId -> (PositiveInt.one, Set(participant1.id -> Submission)))),
        )

        aliceId = alice.toPartyId(participant1)

        programmableSequencer = getProgrammableSequencer(sequencer1.name)
      }

  // Alice is the payer
  private def createIOU(owner: PartyId)(implicit env: TestConsoleEnvironment): Unit =
    env.participant1.ledger_api.javaapi.commands.submit_async(
      Seq(aliceId),
      new Iou(
        aliceId.toProtoPrimitive,
        owner.toProtoPrimitive,
        new Amount(100.0.toBigDecimal, "USD"),
        List.empty.asJava,
      ).create.commands.asScala.toSeq,
    )

  private def enablePartyOnP3(
      party: PartyId
  )(implicit env: TestConsoleEnvironment): Unit = {
    import env.*

    Seq(participant2, participant3).foreach(
      _.topology.party_to_participant_mappings.propose_delta(
        party = party,
        adds = List(participant3.id -> ParticipantPermission.Submission),
        store = daId,
      )
    )
  }

  private def disablePartyOnParticipant(participant: LocalParticipantReference, partyId: PartyId)(
      implicit env: TestConsoleEnvironment
  ): Unit = {
    import env.*

    participant.topology.party_to_participant_mappings.propose_delta(
      party = partyId,
      removes = List(participant.id),
      store = daId,
    )
  }

  private def delayConfirmationRequestPolicy(
      delayingFuture: Future[Unit],
      confirmationRequestQueued: Promise[Unit],
  ): SendPolicyWithoutTraceContext = SendPolicy.processTimeProofs_ { submissionRequest =>
    submissionRequest.sender match {
      case _: ParticipantId =>
        if (submissionRequest.isConfirmationRequest) {
          confirmationRequestQueued.trySuccess(())
          SendDecision.HoldBack(delayingFuture)
        } else SendDecision.Process

      case _ => SendDecision.Process
    }
  }

  private def participantsHostingPartyFor(partyId: PartyId, participant: LocalParticipantReference)(
      implicit env: TestConsoleEnvironment
  ): Seq[ParticipantId] =
    participant.topology.party_to_participant_mappings
      .list(synchronizerId = env.daId, filterParty = partyId.filterString)
      .loneElement
      .item
      .participants
      .map(_.participantId)

  "Concurrent request and topology change" should {

    // Submits an IOU creation, holds its confirmation request at the sequencer while unvetting the
    // IOU package, advances the clock by `submissionToSequencingDelay`, and checks the rejection logs.
    def unvetPackageConcurrentWithRequestTest(
        submissionToSequencingDelay: FiniteDuration = 0.seconds,
        mustContainWithClue: Seq[(LogEntry => Assertion, String)],
    )(implicit env: TestConsoleEnvironment): Assertion = {
      import env.*

      val iouPackageId = DamlPackageStore.readPackageId(
        DarParser
          .readArchiveFromFile(new java.io.File(BaseTest.CantonExamplesPath))
          .getOrElse(fail(s"cannot read DAR: ${BaseTest.CantonExamplesPath}"))
          .main
      )

      val topologyChangeP: Promise[Unit] = Promise[Unit]()

      // We don't want the package to be unvetted before the confirmation request reaches the sequencer
      val confirmationRequestQueued: Promise[Unit] = Promise[Unit]()

      val ledgerEnd = participant1.ledger_api.state.end()

      // Hold the confirmation request at the sequencer while letting topology transactions through
      programmableSequencer.setPolicy_("delayConfirmationResponse")(
        delayConfirmationRequestPolicy(topologyChangeP.future, confirmationRequestQueued)
      )

      try {
        // Allow background INFO logs, but fail on any WARN/ERROR not listed in mustContainWithClue
        val expectedLogs = LogEntry.assertLogSeq(
          mustContainWithClue,
          mayContain = Seq(_.level shouldBe Level.INFO),
        ) _
        val commandCompletion = loggerFactory.assertLogsSeq(
          SuppressionRule.LevelAndAbove(Level.INFO)
        )(
          {
            createIOU(aliceId)

            // Once the request is held at the sequencer, unvet the package and wait until effective
            confirmationRequestQueued.future.map { _ =>
              participant1.topology.vetted_packages.propose_delta(
                participant1.id,
                store = daId,
                removes = Seq(iouPackageId),
              )
              eventually() {
                participant1.topology.vetted_packages
                  .list(store = daId, filterParticipant = participant1.filterString)
                  .loneElement
                  .item
                  .packages
                  .map(_.packageId) should not contain iouPackageId
              }
            }.futureValue

            // Increase the time between submission and sequencing
            environment.simClock.value.advance(submissionToSequencingDelay.toJava)

            // Time moves lazily on BFT sequencers, so wait for the sequencer to observe the new clock time
            TestUtils.waitForTargetTimeOnSynchronizerNode(
              targetTime = environment.simClock.value.now,
              logger = logger,
            )(sequencer1)

            // Release the held confirmation request so it is sequenced after the unvetting
            topologyChangeP.trySuccess(())

            participant1.ledger_api.completions
              .list(aliceId, atLeastNumCompletions = 1, beginOffsetExclusive = ledgerEnd)
              .loneElement
          },
          expectedLogs,
        )

        // Malformed rejections redact status messages on the Ledger API, so check the status code
        commandCompletion.synchronizerTime.value.synchronizerId shouldBe daId.logical.toProtoPrimitive
        commandCompletion.status.value.code shouldBe Code.INVALID_ARGUMENT.value()
      } finally {
        // Restore sequencer policy and package vetting for subsequent tests in SharedEnvironment
        programmableSequencer.resetPolicy()
        participant1.topology.vetted_packages.propose_delta(
          participant1.id,
          store = daId,
          adds = Seq(VettedPackage(iouPackageId, None, None)),
        )
        eventually() {
          participant1.topology.vetted_packages
            .list(store = daId, filterParticipant = participant1.filterString)
            .loneElement
            .item
            .packages
            .map(_.packageId) should contain(iouPackageId)
        }
      }
    }

    "log model conformance rejection at INFO when package is unvetted between submission and sequencing within topologyChangeWarnDelay" in {
      implicit env =>
        val expectedInfoLog: Seq[(LogEntry => Assertion, String)] = Seq(
          (
            entry => {
              entry.level shouldBe Level.INFO
              entry.loggerName should include(
                classOf[TransactionConfirmationResponsesFactory].getSimpleName
              )
              entry.message should (include(ModelConformance.id) and include("UnvettedPackages"))
            },
            "model conformance info log for unvetted package",
          )
        )

        unvetPackageConcurrentWithRequestTest(mustContainWithClue = expectedInfoLog)
    }

    "log model conformance rejection at WARN when package is unvetted between submission and sequencing past topologyChangeWarnDelay" in {
      implicit env =>
        import env.*

        val expectedWarnings: Seq[(LogEntry => Assertion, String)] = Seq(
          (
            _.shouldBeCantonError(
              ModelConformance,
              _ should include("UnvettedPackages"),
            ),
            "model conformance warning for unvetted package",
          )
        )

        val maxDelay = environment.config.parameters.timeouts.processing.topologyChangeWarnDelay
        val submissionToSequencingDelay = maxDelay + 1.seconds

        unvetPackageConcurrentWithRequestTest(
          submissionToSequencingDelay.asFiniteApproximation,
          mustContainWithClue = expectedWarnings,
        )
    }

    // From PV`transparency`+, if P3 becomes an informee after the submission
    // topology, the randomness map has no entry for it: both P1 and P2 reject the view on
    // decryption. Before, the rejection is based on the missing recipients.
    val decryptionError: LogEntry => Assertion =
      _.warningMessage should include("MissingParticipantKeyInRandomnessMap")
    val malformedPayload: LogEntry => Assertion =
      _.shouldBeCantonError(Payloads, _ should include("MissingParticipantKeyInRandomnessMap"))
    def decryptionRejectionLogs: Seq[LogEntry => Assertion] =
      if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId)
        Seq(decryptionError, malformedPayload)
      else Seq.empty

    // The parent view was rejected on decryption, so its subview, which P1 can still process, has
    // no parent.
    val subviewWithoutParentAlarm: LogEntry => Assertion =
      _.shouldBeCantonError(
        SyncServiceAlarm,
        _ should include("has a recipients group for the missing view"),
      )

    // When the set of hosting participants shrinks, the submitter still encrypted the randomness
    // for the removed participant, which is no longer an informee when the request is sequenced.
    // TODO(#36418): remove once the randomness map is checked against the submission topology
    val surplusRandomnessEntriesAlarm: LogEntry => Assertion =
      _.shouldBeCantonError(
        SyncServiceAlarm,
        _ should include("Randomness map contains entries that no informee participant decrypts"),
      )
    def atTransparencyAndCiphertextId(logs: LogEntry => Assertion*): Seq[LogEntry => Assertion] =
      if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId) logs else Seq.empty

    // In this case we consider the scenario where there are not any good views left.
    def extendSetOfHostingParticipantsTest(
        submissionToSequencingDelay: FiniteDuration = 0.seconds,
        mustContainWithClue: Seq[(LogEntry => Assertion, String)] = Seq.empty,
        mayContain: Seq[LogEntry => Assertion],
    )(implicit
        env: TestConsoleEnvironment
    ): Assertion = {
      import env.*

      PartiesAllocator(Set(participant1, participant2))(
        Seq("bob" -> participant2),
        Map(
          "bob" -> Map(
            daId -> (PositiveInt.one, Set(participant2.id -> ParticipantPermission.Submission))
          )
        ),
      )
      val bob = "bob".toPartyId(participant2)

      val topologyChangeP: Promise[Unit] = Promise[Unit]()
      // We don't want the topology change to be submitted before the confirmation request reaches the sequencer
      val confirmationRequestQueued: Promise[Unit] = Promise[Unit]()

      val ledgerEnd = participant1.ledger_api.state.end()

      programmableSequencer.setPolicy_("delayConfirmationResponse")(
        delayConfirmationRequestPolicy(topologyChangeP.future, confirmationRequestQueued)
      )

      val expectedLogs = LogEntry.assertLogSeq(mustContainWithClue, mayContain) _
      val commandCompletion = loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.WARN))(
        {
          // The following two interleave
          createIOU(bob)

          confirmationRequestQueued.future.map(_ => enablePartyOnP3(bob)).futureValue

          // Use the provided delay to increase the time between submission and sequencing
          environment.simClock.value.advance(submissionToSequencingDelay.toJava)

          // The time moves lazily on the CantonBFT, hence the need to wait
          TestUtils.waitForTargetTimeOnSynchronizerNode(
            targetTime = environment.simClock.value.now,
            logger = logger,
          )(sequencer1)

          // Unblock the confirmation request
          topologyChangeP.trySuccess(())

          // At some point we should get a command completion
          participant1.ledger_api.completions
            .list(aliceId, atLeastNumCompletions = 1, beginOffsetExclusive = ledgerEnd)
            .loneElement
        },
        expectedLogs,
      )

      // From PV`transparency`+, P1 cannot process any view, as they are rejected on
      // decryption. Before, no view has the expected recipients.
      val expectedCause: String =
        if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId)
          NoProcessableView.Error(CantonTimestamp.now()).cause
        else NoViewWithValidRecipients.Error(CantonTimestamp.now()).cause
      commandCompletion.synchronizerTime.value.synchronizerId shouldBe daId.logical.toProtoPrimitive
      commandCompletion.status.value.code shouldBe Code.ABORTED.value()
      commandCompletion.status.value.message should include(expectedCause)

      participant1.topology.party_to_participant_mappings.is_known(
        daId,
        bob,
        Seq(participant2, participant3),
      ) shouldBe true

      // Cleanup
      participant2.topology.party_to_participant_mappings.propose_delta(
        party = bob,
        removes = List(participant2.id, participant3.id),
        store = daId,
      )
      succeed
    }

    "trigger command rejection when set of hosting participants is extended (no good views)" in {
      implicit env =>
        // Keeping the delay between submission and sequencing short, we don't get warnings about
        // the topology, but the decryption rejection from PV`transparency`+
        extendSetOfHostingParticipantsTest(mayContain = decryptionRejectionLogs)
    }

    "trigger command rejection when set of hosting participants is extended (no good views), using an old submission topology timestamp" in {
      implicit env =>
        import env.*

        val mediatorAlarm: (LogEntry => Assertion, String) = (
          _.shouldBeCantonError(
            MalformedMessage,
            _ should (include("Received a mediator confirmation request with id") and include(
              s"Reason: Missing root hash message for informee participants: ${participant3.id}"
            )),
          ),
          "mediator alarm",
        )

        val expectedWarnings: Seq[(LogEntry => Assertion, String)] =
          if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId)
            Seq(
              (decryptionError, "decryption error"),
              (malformedPayload, "participant malformed payload"),
              mediatorAlarm,
            )
          else
            Seq(
              (
                _.shouldBeCantonError(
                  SyncServiceAlarm,
                  _ should include(s"""where the view at List("") has missing recipients ${Set(
                      MemberRecipient(participant3.id)
                    )}"""),
                ),
                "participant alarm",
              ),
              mediatorAlarm,
            )

        // Providing a submission topology timestamp that exceeds the allowed delay results in warnings
        val maxDelay = environment.config.parameters.timeouts.processing.topologyChangeWarnDelay
        val submissionToSequencingDelay = maxDelay + 1.seconds

        extendSetOfHostingParticipantsTest(
          submissionToSequencingDelay.asFiniteApproximation,
          mustContainWithClue = expectedWarnings,
          // Both P1 and P2 reject the request, so each message may appear twice
          mayContain = decryptionRejectionLogs,
        )
    }

    /*
      In the above case, there are not any good views left. In this case, construct a scenario where
      there is a good view left.

      Contract: Iou(payer: alice, owner: charlie)
      Initial topology:
        - alice -> P1
        - charlie -> P2
        - donald -> P4

      Concurrent operations:
        - charlie reassigns the Iou to donald
        - charlie hosted on P3 as well

      The sub-view consisting of the creation of the reassigned Iou, visible to alice
      and donald is a good view because it does not involve charlie.
     */
    "trigger command rejection when set of hosting participants is extended (one good subview)" in {
      implicit env =>
        import env.*

        PartiesAllocator(
          Set(
            participant2,
            participant4,
            // Include P1 to wait until charlie is known on P1 to be hosted on P2 before creating the
            // IOU owned by charlie below to avoid a flaky UNKNOWN_INFORMEES submission error.
            participant1,
          )
        )(
          Seq(
            "charlie" -> participant2,
            "donald" -> participant4,
          ),
          Map(
            "charlie" -> Map(
              daId -> (PositiveInt.one, Set(participant2.id -> ParticipantPermission.Submission))
            ),
            "donald" -> Map(
              daId -> (PositiveInt.one, Set(participant4.id -> ParticipantPermission.Submission))
            ),
          ),
        )

        val charlie = "charlie".toPartyId(participant2)
        val donald = "donald".toPartyId(participant4)

        val topologyChangeP: Promise[Unit] = Promise[Unit]()
        // We don't want the topology change to be submitted before the confirmation request reaches the sequencer
        val confirmationRequestQueued: Promise[Unit] = Promise[Unit]()

        val iou = IouSyntax.createIou(participant1)(payer = aliceId, owner = charlie)

        val transferCommand =
          iou.id.exerciseTransfer(donald.toProtoPrimitive).commands().asScala.toSeq

        val ledgerEnd = participant2.ledger_api.state.end()

        programmableSequencer.setPolicy_("delayConfirmationResponse")(
          delayConfirmationRequestPolicy(topologyChangeP.future, confirmationRequestQueued)
        )

        val commandCompletion = loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.WARN))(
          {
            // The following two interleave
            participant2.ledger_api.javaapi.commands.submit_async(Seq(charlie), transferCommand)
            confirmationRequestQueued.future.map(_ => enablePartyOnP3(charlie)).futureValue

            // Unblock the confirmation request
            topologyChangeP.trySuccess(())

            // At some point we should get a command completion
            participant2.ledger_api.completions
              .list(charlie, atLeastNumCompletions = 1, beginOffsetExclusive = ledgerEnd)
              .loneElement
          },
          LogEntry.assertLogSeq(
            Seq.empty,
            atTransparencyAndCiphertextId(
              decryptionError,
              malformedPayload,
              subviewWithoutParentAlarm,
            ),
          ),
        )

        commandCompletion.synchronizerTime.value.synchronizerId shouldBe daId.logical.toProtoPrimitive
        // From PV `transparency`+, the root view lacks a randomness entry for P3, so
        // it is rejected as malformed on decryption and P2 cannot process the remaining good
        // subview (alice, donald). Before, P2 processes the root view and rejects it.
        commandCompletion.status.value.code shouldBe
          (if (testedProtocolVersion >= ProtocolVersion.transparencyAndCiphertextId)
             Code.ABORTED.value()
           else Code.INVALID_ARGUMENT.value())

        participant1.topology.party_to_participant_mappings.is_known(
          daId,
          charlie,
          Seq(participant2, participant3),
        ) shouldBe true
    }

    // In this case we consider the scenario where there are not good views left.
    "trigger command rejection when set of hosting participants is shrunk" in { implicit env =>
      import env.*

      val topologyChangeP: Promise[Unit] = Promise[Unit]()
      // We don't want the topology change to be submitted before the confirmation request reaches the sequencer
      val confirmationRequestQueued: Promise[Unit] = Promise[Unit]()

      PartiesAllocator(participants.all.toSet)(
        Seq("eve" -> participant2),
        Map(
          "eve" -> Map(
            daId -> (PositiveInt.one, Set(
              participant2.id -> Submission,
              participant3.id -> Submission,
            ))
          )
        ),
      )
      val eve = "eve".toPartyId(participant2)

      val ledgerEnd = participant1.ledger_api.state.end()

      programmableSequencer.setPolicy_("delayConfirmationResponse")(
        delayConfirmationRequestPolicy(topologyChangeP.future, confirmationRequestQueued)
      )

      val commandCompletion = loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.WARN))(
        {
          // The following two interleave
          createIOU(eve)
          confirmationRequestQueued.future.map { _ =>
            disablePartyOnParticipant(participant3, eve)
            // check that the removal of eve from participant three is effective for participant1
            eventually() {
              participant1.topology.party_to_participant_mappings
                .list(daId, filterParty = eve.filterString)
                .loneElement
                .item
                .participants
                .map(_.participantId) should not contain participant3.id
            }
          }.futureValue

          // Unblock the confirmation request
          topologyChangeP.trySuccess(())

          // At some point we should get a command completion
          participant1.ledger_api.completions
            .list(aliceId, atLeastNumCompletions = 1, beginOffsetExclusive = ledgerEnd)
            .loneElement
        },
        LogEntry.assertLogSeq(
          Seq.empty,
          atTransparencyAndCiphertextId(surplusRandomnessEntriesAlarm),
        ),
      )

      commandCompletion.synchronizerTime.value.synchronizerId shouldBe daId.logical.toProtoPrimitive
      commandCompletion.status.value.code shouldBe Code.INVALID_ARGUMENT.value()

      participantsHostingPartyFor(eve, participant2) shouldBe Seq(participant2.id)
    }
  }
}

class CommandRejectionConcurrentRequestTopologyChangeIntegrationTestPostgres
    extends CommandRejectionConcurrentRequestTopologyChangeIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencerGroups = MultiSynchronizer(
        Seq(Set("sequencer1"), Set("sequencer2"))
          .map(_.map(InstanceName.tryCreate))
      ),
    )
  )
  // we need to register the ProgrammableSequencer after the ReferenceBlockSequencer
  registerPlugin(new UseProgrammableSequencer(this.getClass.toString, loggerFactory))
}
