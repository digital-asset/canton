// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.Eval
import cats.data.EitherT
import cats.syntax.functor.*
import com.digitalasset.canton.*
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.config.{
  CachingConfigs,
  DefaultProcessingTimeouts,
  SessionEncryptionKeyCacheConfig,
}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.provider.symbolic.{SymbolicCrypto, SymbolicPureCrypto}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ViewType.AssignmentViewType
import com.digitalasset.canton.ledger.participant.state.{TestAcsChangeFactory, Update}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{DefaultPromiseUnlessShutdownFactory, FutureUnlessShutdown}
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.admin.party.{
  FreezingToOnboardingScheduler,
  OnboardingClearanceScheduler,
}
import com.digitalasset.canton.participant.commitment.AcsCommitmentSender
import com.digitalasset.canton.participant.event.RecordOrderPublisher
import com.digitalasset.canton.participant.ledger.api.{LedgerApiIndexer, LedgerApiStore}
import com.digitalasset.canton.participant.metrics.ParticipantTestMetrics
import com.digitalasset.canton.participant.protocol.EngineController.EngineAbortStatus
import com.digitalasset.canton.participant.protocol.ProtocolProcessor.IncompleteLightViewTree
import com.digitalasset.canton.participant.protocol.conflictdetection.ConflictDetectionHelpers.{
  mkActivenessResult,
  mkActivenessSet,
}
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentValidation.*
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentValidationError.{
  AssignmentCompleted,
  UnassignmentDataNotFound,
}
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentValidationResult.ReassigningParticipantValidationResult
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers.TestValidator
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentValidationError.{
  ContractValidationError,
  MultiSynchronizerIsNotEnabled,
  NotHostedOnParticipant,
  PackageIdUnknownOrUnvetted,
  StakeholdersMismatch,
  StoredContractMismatch,
  SubmitterMustBeStakeholder,
}
import com.digitalasset.canton.participant.protocol.submission.EncryptedViewMessageFactory.ViewHashAndRecipients
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.PackageUnknownTo
import com.digitalasset.canton.participant.protocol.submission.{
  EncryptedViewMessageFactory,
  InFlightSubmissionSynchronizerTracker,
  SeedGenerator,
}
import com.digitalasset.canton.participant.protocol.validation.{
  AuthenticationError,
  AuthenticationValidator,
  LegacyContractV11StoreCheck,
}
import com.digitalasset.canton.participant.protocol.{
  EngineController,
  ProcessingStartingPoints,
  TransactionProcessor,
}
import com.digitalasset.canton.participant.store.ReassignmentStoreTest.{coidAbs1, reassignment10}
import com.digitalasset.canton.participant.store.memory.*
import com.digitalasset.canton.participant.store.{
  AcsCounterParticipantConfigStore,
  ContractStore,
  ReassignmentStoreTest,
  SyncPersistentState,
}
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.participant.topology.FailingOfflineTopologyLookup
import com.digitalasset.canton.platform.apiserver.services.command.SubmissionAccounting
import com.digitalasset.canton.platform.config.StringInterningConfig
import com.digitalasset.canton.platform.store.interning.{
  RawStringInterningReader,
  StringInterningImpl,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.ExampleTransactionFactory.{pureCrypto, submitter}
import com.digitalasset.canton.protocol.LocalRejectError.MalformedRejects.ModelConformance
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.store.memory.InMemoryIndexedStringStore
import com.digitalasset.canton.store.{
  ConfirmationRequestSessionKeyStore,
  IndexedPhysicalSynchronizer,
  IndexedSynchronizer,
  SessionKeyStoreWithInMemoryCache,
}
import com.digitalasset.canton.time.SynchronizerTimeTracker.DummyTickRequest
import com.digitalasset.canton.time.{SynchronizerTimeTracker, WallClock}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.transaction.ParticipantPermission.Confirmation
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{ContractValidator, ResourceUtil}
import com.digitalasset.canton.version.{HasTestCloseContext, ProtocolVersion}
import com.digitalasset.daml.lf.transaction.CreationTime
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*
import org.apache.pekko.stream.Materializer
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID
import scala.concurrent.Future

final class AssignmentProcessingStepsTest
    extends AsyncWordSpec
    with BaseTest
    with HasTestCloseContext
    with HasExecutionContext
    with ProtocolVersionChecksAsyncWordSpec
    with FailOnShutdown {
  private lazy val sourcePsid = Source(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("synchronizer::source")).toPhysical
  )
  private lazy val sourceMediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(0))
  private lazy val targetPsid = Target(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("synchronizer::target")).toPhysical
  )
  private lazy val targetMediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(0))
  private lazy val anotherSynchronizer = SynchronizerId(
    UniqueIdentifier.tryFromProtoPrimitive("synchronizer::another")
  ).toPhysical
  private lazy val anotherMediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(1))
  private lazy val party1: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("party1::party")
  ).toLf
  private lazy val party2: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("party2::party")
  ).toLf
  private lazy val party3: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("party3::party")
  ).toLf

  private lazy val participant = ParticipantId(
    UniqueIdentifier.tryFromProtoPrimitive("bothsynchronizers::participant")
  )

  private lazy val contract = ExampleContractFactory.build(
    signatories = Set(party1),
    stakeholders = Set(party1),
  )

  private lazy val sourceValidationPackageId =
    Source(LfPackageId.assertFromString("source-validation-package-id"))

  private lazy val targetValidationPackageId =
    Target(LfPackageId.assertFromString("target-validation-package-id"))

  private lazy val unvettedPackageId =
    LfPackageId.assertFromString("unvetted-package-id")

  private lazy val invalidPackageId =
    LfPackageId.assertFromString("invalid-package-id")

  private lazy val vettedPackageId =
    LfPackageId.assertFromString("vetted-package-id")

  private lazy val initialReassignmentCounter: ReassignmentCounter = ReassignmentCounter.One

  private def submitterInfo(submitter: LfPartyId): ReassignmentSubmitterMetadata =
    submissionInfo(submitter).toSubmitterMetadata(CantonTimestamp.MaxValue, testedProtocolVersion)

  private def submissionInfo(submitter: LfPartyId): ReassignmentSubmissionInfo =
    ReassignmentSubmissionInfo(
      submitter,
      participant,
      LedgerCommandId.assertFromString("assignment-processing-steps-command-id"),
      submissionId = None,
      LedgerUserId.assertFromString("tests"),
      workflowId = None,
      origin = ReassignmentOrigin.Manual,
    )

  private lazy val clock = new WallClock(timeouts, loggerFactory)
  private lazy val crypto =
    SymbolicCrypto.create(testedReleaseProtocolVersion, timeouts, loggerFactory)

  private lazy val seedGenerator = new SeedGenerator(crypto.pureCrypto)

  private lazy val identityFactory = TestingTopology()
    .withSynchronizers(sourcePsid.unwrap, targetPsid.unwrap)
    .withReversedTopology(
      Map(
        participant -> Map(
          party1 -> ParticipantPermission.Submission,
          party2 -> Confirmation,
        )
      )
    )
    .withPackages(
      Map(participant -> Seq(contract.templateId.packageId, vettedPackageId, invalidPackageId))
    )
    .withSimpleParticipants(participant) // required such that `participant` gets a signing key
    .enableMultiSynchronizer(participant)
    .build(crypto, loggerFactory)

  private lazy val cryptoClient =
    identityFactory.forOwnerAndSynchronizer(participant, targetPsid.unwrap)

  private lazy val cryptoSnapshot = cryptoClient.currentSnapshotApproximation.futureValueUS

  private lazy val testContractAuthenticator = new TestValidator(
    Map((contract.contractId, invalidPackageId) -> "invalid package")
  )

  private lazy val assignmentProcessingSteps =
    testInstance(targetPsid, cryptoClient, None, testContractAuthenticator)

  private lazy val indexedStringStore = new InMemoryIndexedStringStore(minIndex = 1, maxIndex = 1)
  private lazy val ledgerApiStore = mock[LedgerApiStore]
  when(ledgerApiStore.stringInterning).thenReturn(
    new StringInterningImpl(
      stringInterningReader = mock[RawStringInterningReader],
      config = StringInterningConfig(),
      loggerFactory = loggerFactory,
    )(executionContext, mock[Materializer])
  )

  private def statefulDependencies: Future[(SyncPersistentState, SyncEphemeralState)] = {
    val ledgerApiIndexer = mock[LedgerApiIndexer]
    val contractStore = mock[ContractStore]
    val logical =
      new InMemoryLogicalSyncPersistentState(
        IndexedSynchronizer.tryCreate(targetPsid.unwrap, 1),
        ParticipantNodeParameters.forTestingOnly(testedProtocolVersion),
        indexedStringStore = indexedStringStore,
        contractStore = contractStore,
        acsCounterParticipantConfigStore = mock[AcsCounterParticipantConfigStore],
        ledgerApiStore = Eval.now(ledgerApiStore),
        participantId = participant,
        offlineTopologyLookup = new FailingOfflineTopologyLookup(),
        loggerFactory = loggerFactory,
        futureSupervisor = FutureSupervisor.Noop,
      )

    val physical = new InMemoryPhysicalSyncPersistentState(
      SynchronizerCrypto(crypto, defaultStaticSynchronizerParameters),
      IndexedPhysicalSynchronizer.tryCreate(targetPsid.unwrap, 1),
      defaultStaticSynchronizerParameters,
      predecessor = None,
      loggerFactory = loggerFactory,
      timeouts = timeouts,
      futureSupervisor = futureSupervisor,
    )
    val persistentState = new SyncPersistentState(logical, physical, loggerFactory)

    (for {
      _ <- persistentState.connectivityStatusStore.setParameters(
        defaultStaticSynchronizerParameters
      )
    } yield {
      val state = new SyncEphemeralState(
        participant,
        mock[RecordOrderPublisher],
        mock[SynchronizerTimeTracker],
        mock[InFlightSubmissionSynchronizerTracker],
        mock[AcsCommitmentSender],
        mock[OnboardingClearanceScheduler],
        mock[FreezingToOnboardingScheduler],
        persistentState,
        ledgerApiIndexer,
        contractStore,
        new DefaultPromiseUnlessShutdownFactory(timeouts, loggerFactory),
        ProcessingStartingPoints.default,
        ParticipantTestMetrics.synchronizer,
        exitOnFatalFailures = true,
        // Disable the session encryption key cache: it starts a scheduler that must be closed properly,
        // otherwise we see RejectedExecutionException warnings during shutdown.
        SessionEncryptionKeyCacheConfig(enabled = false),
        CachingConfigs.defaultTransparencyCheckCache,
        DefaultProcessingTimeouts.testing,
        loggerFactory = loggerFactory,
        FutureSupervisor.Noop,
        clock,
      )
      (persistentState, state)
    }).failOnShutdown
  }

  private lazy val reassignmentId = reassignment10

  private lazy val reassignmentDataHelpers = ReassignmentDataHelpers(
    contract,
    sourcePsid,
    targetPsid,
    identityFactory,
  )

  private lazy val unassignmentRequest = reassignmentDataHelpers.unassignmentRequest(
    party1,
    participant,
    sourceMediator,
  )()

  private lazy val unassignmentData: UnassignmentData =
    reassignmentDataHelpers.unassignmentData(unassignmentRequest)

  private def mkParsedRequest(
      view: FullAssignmentTree,
      recipients: Recipients = RecipientsTest.testInstance,
  ): ParsedReassignmentRequest[FullAssignmentTree] = {
    val signature = cryptoSnapshot
      .sign(
        view.rootHash.unwrap,
        SigningKeyUsage.ProtocolOnly,
        None, // not needed for unit tests; session signing keys disabled
      )
      .futureValueUS
      .value

    ParsedReassignmentRequest(
      RequestCounter(1),
      CantonTimestamp.Epoch.immediateSuccessor,
      SequencerCounter(1),
      view,
      recipients,
      Some(signature),
      None,
      isFreshOwnTimelyRequest = true,
      areContractsUnknown = false,
      Seq.empty,
      targetMediator,
      cryptoSnapshot,
      cryptoSnapshot.ipsSnapshot.findDynamicSynchronizerParameters().futureValueUS.value,
      view.reassignmentId,
      NonNegativeLong.tryCreate(1235),
    )
  }

  "prepare submission" should {
    def setUpOrFail(
        reassignmentData: UnassignmentData,
        persistentState: SyncPersistentState,
    ): FutureUnlessShutdown[Unit] =
      for {
        _ <- persistentState.reassignmentStore.addUnassignmentData(reassignmentData)
      } yield ()

    val submissionParam = SubmissionParam(
      submissionInfo(party1),
      unassignmentData.reassignmentId,
      SubmissionAccounting.NoAccount,
    )

    "succeed without errors" in {
      for {
        deps <- statefulDependencies
        (persistentState, state) = deps
        _ <- setUpOrFail(unassignmentData, persistentState).failOnShutdown
        _preparedSubmission <-
          assignmentProcessingSteps
            .createSubmission(
              submissionParam,
              targetMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
            )
            .valueOrFailShutdown("assignment submission")
      } yield succeed
    }

    "fail when a receiving party has no participant on the synchronizer" in {
      // metadataTransformer updates the contract metadata to inject receiving parties
      def test(metadataTransformer: ContractMetadata => ContractMetadata) = {

        val helpers = reassignmentDataHelpers
          .focus(_.contract)
          .modify(c =>
            ExampleContractFactory.modify(c, metadata = Some(metadataTransformer(c.metadata)))
          )

        val unassignmentRequest = helpers.unassignmentRequest(
          party1,
          DefaultTestIdentities.participant1,
          sourceMediator,
        )()

        val reassignmentData2 = reassignmentDataHelpers.unassignmentData(unassignmentRequest)

        for {
          deps <- statefulDependencies
          (persistentState, state) = deps
          _ <- setUpOrFail(reassignmentData2, persistentState).failOnShutdown
          preparedSubmission <- leftOrFailShutdown(
            assignmentProcessingSteps.createSubmission(
              submissionParam,
              targetMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
            )
          )("prepare submission did not return a left")
        } yield {
          inside(preparedSubmission) { case NoParticipantForReceivingParty(_, p) =>
            p shouldBe party3
          }
        }
      }

      for {
        _ <- test(metadata =>
          ContractMetadata.tryCreate(
            signatories = metadata.signatories,
            // party3 is a stakeholder and therefore a receiving party
            stakeholders = metadata.stakeholders + party3,
            maybeKeyWithMaintainersVersioned = None,
          )
        )

        _ <- test(metadata =>
          ContractMetadata.tryCreate(
            // party3 is a signatory and therefore a receiving party
            signatories = metadata.signatories + party3,
            stakeholders = metadata.stakeholders + party3,
            maybeKeyWithMaintainersVersioned = None,
          )
        )
      } yield succeed
    }

    "fail when submitting party is not a stakeholder" in {
      val submissionParam2 = SubmissionParam(
        submissionInfo(party2),
        unassignmentData.reassignmentId,
        SubmissionAccounting.NoAccount,
      )

      for {
        deps <- statefulDependencies
        (persistentState, state) = deps
        _ <- setUpOrFail(unassignmentData, persistentState).failOnShutdown
        preparedSubmission <- leftOrFailShutdown(
          assignmentProcessingSteps.createSubmission(
            submissionParam2,
            targetMediator,
            state,
            cryptoSnapshot,
            _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
          )
        )("prepare submission did not return a left")
      } yield {
        preparedSubmission shouldBe SubmissionValidationError(
          s"Submission failed because: ${SubmitterMustBeStakeholder(ReassignmentRef(unassignmentData.reassignmentId), party2, Set(party1)).message}"
        )
      }
    }

    "fail when submitting party not hosted on the participant" in {

      // We need to change the contract instance otherwise we get another error (AssignmentSubmitterMustBeStakeholder)
      val contract = ExampleTransactionFactory.asContractInstance(
        contractId = coidAbs1,
        arg = ExampleTransactionFactory.defaultVersionedValue,
        ledgerTime = CreationTime.CreatedAt(CantonTimestamp.Epoch.toLf),
        metadata = ContractMetadata.tryCreate(Set(party3), Set(party3), None),
      )

      val unassignmentData2 = ReassignmentStoreTest.mkUnassignmentDataForSynchronizer(
        sourceMediator,
        party3,
        sourcePsid,
        targetPsid,
        contract,
      )
      val submissionParam2 = SubmissionParam(
        submissionInfo(party3),
        unassignmentData2.reassignmentId,
        SubmissionAccounting.NoAccount,
      )

      for {
        deps <- statefulDependencies
        (persistentState, ephemeralState) = deps
        _ <- setUpOrFail(unassignmentData2, persistentState).failOnShutdown
        preparedSubmission <- leftOrFailShutdown(
          assignmentProcessingSteps.createSubmission(
            submissionParam2,
            targetMediator,
            ephemeralState,
            cryptoSnapshot,
            _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
          )
        )("prepare submission did not return a left")
      } yield {
        preparedSubmission shouldBe SubmissionValidationError(
          s"Submission failed because: ${NotHostedOnParticipant(ReassignmentRef(unassignmentData2.reassignmentId), party3, participant).message}"
        )
      }
    }

    "fail when target synchronizer has different lsid" in {

      val originalTargetPsid = unassignmentData.targetPsid

      lazy val otherTargetPsid = Target(
        SynchronizerId(
          UniqueIdentifier.tryFromProtoPrimitive("synchronizer::othertarget")
        ).toPhysical
      )

      val upgradedTargetPsid = targetPsid.map(_.incrementSerial.value)

      originalTargetPsid shouldBe targetPsid.map(_.opaque)
      otherTargetPsid.map(_.logical) should not be targetPsid.map(_.logical)
      upgradedTargetPsid.map(_.logical) shouldBe targetPsid.map(_.logical)

      for {
        deps <- statefulDependencies
        (persistentState, state) = deps
        _ <- setUpOrFail(unassignmentData, persistentState).failOnShutdown
        res <-
          testInstance(otherTargetPsid, cryptoClient, None)
            .createSubmission(
              submissionParam,
              targetMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
            )
            .valueOrFailShutdown("assignment submission")
            .failed

        _ = res.getMessage should include("found on wrong synchronizer")

        // same lsid, different psid
        _ <- testInstance(upgradedTargetPsid, cryptoClient, None)
          .createSubmission(
            submissionParam,
            targetMediator,
            state,
            cryptoSnapshot,
            _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
          )
          .valueOrFailShutdown("assignment submission")
      } yield succeed
    }
  }

  "receive request" should {
    val assignmentTree = makeFullAssignmentTree()

    "succeed without errors" in {
      ResourceUtil.withResourceM(
        new SessionKeyStoreWithInMemoryCache(
          SessionEncryptionKeyCacheConfig(),
          CachingConfigs.defaultTransparencyCheckCache,
          timeouts,
          loggerFactory,
        )
      ) { sessionKeyStore =>
        for {
          assignmentRequest <- encryptFullAssignmentTree(
            assignmentTree,
            RecipientsTest.testInstance,
            sessionKeyStore,
          )
          envelopes = NonEmpty(
            Seq,
            OpenEnvelope(assignmentRequest, RecipientsTest.testInstance)(testedProtocolVersion),
          )
          decrypted <-
            assignmentProcessingSteps
              .decryptViews(
                envelopes,
                cryptoSnapshot,
                testedSynchronizerLimits,
                sessionKeyStore,
              )
              .valueOrFailShutdown(
                "decrypt request failed"
              )
          decryptedView = decrypted.views.loneElement
          view = decryptedView.view
          activenessSet =
            assignmentProcessingSteps
              .computeActivenessSet(
                mkParsedRequest(
                  view.unwrap,
                  view.recipients,
                ).copy(signatureO = decryptedView.signatureO)
              )
              .value
        } yield {
          decrypted.decryptionErrors shouldBe Seq.empty
          activenessSet shouldBe mkActivenessSet(
            assign = Set(contract.contractId),
            reassignmentIds = Set(assignmentTree.reassignmentId),
          )
        }
      }
    }

    "fail when target synchronizer is not current synchronizer" in {
      val assignmentTree2 = makeFullAssignmentTree(
        targetSynchronizer = Target(anotherSynchronizer),
        targetMediator = anotherMediator,
      )
      val error =
        assignmentProcessingSteps.computeActivenessSet(mkParsedRequest(assignmentTree2)).left.value

      inside(error) { case UnexpectedSynchronizer(_, targetD, currentD) =>
        assert(targetD == anotherSynchronizer.opaque)
        assert(currentD == targetPsid.unwrap)
      }
    }

    "deduplicate requests with an alarm" in {
      // Send the same assignment request twice
      val parsedRequest = mkParsedRequest(assignmentTree)
      val viewWithMetadata = (
        WithRecipients(parsedRequest.fullViewTree, parsedRequest.recipients),
        parsedRequest.signatureO,
        (),
      )
      for {
        result <-
          loggerFactory.assertLogs(
            assignmentProcessingSteps.computeParsedRequest(
              parsedRequest.rc,
              parsedRequest.requestTimestamp,
              parsedRequest.sc,
              NonEmpty(
                Seq,
                viewWithMetadata,
                viewWithMetadata,
              ),
              parsedRequest.submitterMetadataO,
              parsedRequest.isFreshOwnTimelyRequest,
              parsedRequest.malformedPayloads,
              parsedRequest.mediator,
              parsedRequest.snapshot,
              parsedRequest.synchronizerParameters,
              parsedRequest.trafficCost,
            ),
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ shouldBe s"Received 2 instead of 1 views in Request ${parsedRequest.requestTimestamp}. Discarding all but the first view.",
            ),
          )
      } yield {
        result shouldBe parsedRequest
      }
    }
  }

  "construct pending data and response" should {
    // Model conformance errors emits alarms.
    def modelConformanceError(expectedWarning: String): Iterable[LogEntry] => Assertion =
      LogEntry.assertLogSeq(
        Seq(
          (
            le => {
              le.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.ModelConformance)
              le.warningMessage should include regex expectedWarning
            },
            "model conformance error",
          )
        )
      )
    "succeed without errors" in {
      for {
        deps <- statefulDependencies
        (persistentState, ephemeralState) = deps

        _ <- persistentState.reassignmentStore.addUnassignmentData(unassignmentData).failOnShutdown

        fullAssignmentTree = fullAssignmentTreeFromUnassignmentData(unassignmentData)

        result <- valueOrFail(
          assignmentProcessingSteps
            .constructPendingDataAndResponse(
              mkParsedRequest(fullAssignmentTree),
              ephemeralState.reassignmentCache,
              FutureUnlessShutdown.pure(mkActivenessResult()),
              engineController =
                EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
              DummyTickRequest,
              PublishUpdateViaRecordOrderPublisher.noop,
              submissionTopologySnapshotO = None,
            )
        )("construction of pending data and response failed").failOnShutdown
      } yield {
        result.confirmationResponsesF.futureValueUS.value
          .valueOrFail("no response")
          ._1
          .responses should matchPattern { case Seq(ConfirmationResponse(_, LocalApprove(), _)) =>
        }
        result.pendingData.assignmentValidationResult.isSuccessful.futureValueUS shouldBe true
        succeed
      }
    }

    "abstain when the unassignment data is not found" in {
      for {
        deps <- statefulDependencies
        (_, ephemeralState) = deps

        // The unassignment data is deliberately not added, so it cannot be found during validation.
        fullAssignmentTree = fullAssignmentTreeFromUnassignmentData(unassignmentData)

        result <- valueOrFail(
          assignmentProcessingSteps
            .constructPendingDataAndResponse(
              mkParsedRequest(fullAssignmentTree),
              ephemeralState.reassignmentCache,
              FutureUnlessShutdown.pure(mkActivenessResult()),
              engineController =
                EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
              DummyTickRequest,
              PublishUpdateViaRecordOrderPublisher.noop,
              submissionTopologySnapshotO = None,
            )
        )("construction of pending data and response failed").failOnShutdown
        confirmationResponse <- result.confirmationResponsesF.failOnShutdown
      } yield {
        confirmationResponse.valueOrFail("no response")._1.responses should matchPattern {
          case Seq(ConfirmationResponse(_, LocalAbstain(_), _)) =>
        }
        result.pendingData.assignmentValidationResult.reassigningParticipantValidationResult.errors should contain(
          UnassignmentDataNotFound(fullAssignmentTree.reassignmentId)
        )
      }
    }

    "abstain when the participant is not reassigning" in {
      for {
        deps <- statefulDependencies
        (_, ephemeralState) = deps

        result <- valueOrFail(
          assignmentProcessingSteps
            .constructPendingDataAndResponse(
              mkParsedRequest(makeFullAssignmentTree(reassigningParticipants = Set.empty)),
              ephemeralState.reassignmentCache,
              FutureUnlessShutdown.pure(mkActivenessResult()),
              engineController =
                EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
              DummyTickRequest,
              PublishUpdateViaRecordOrderPublisher.noop,
              submissionTopologySnapshotO = None,
            )
        )("construction of pending data and response failed").failOnShutdown
        confirmationResponse <- result.confirmationResponsesF.failOnShutdown
      } yield confirmationResponse.valueOrFail("no response")._1.responses should matchPattern {
        case Seq(ConfirmationResponse(_, LocalAbstain(_), _)) =>
      }
    }

    "reject a malformed payload" in {
      val parsedRequest = mkParsedRequest(makeFullAssignmentTree())
        .copy(malformedPayloads = Seq(IncompleteLightViewTree(ViewPosition.root)))

      for {
        deps <- statefulDependencies
        (_, ephemeralState) = deps

        result <- loggerFactory.assertLoggedWarningsAndErrorsSeq(
          valueOrFail(
            assignmentProcessingSteps
              .constructPendingDataAndResponse(
                parsedRequest,
                ephemeralState.reassignmentCache,
                FutureUnlessShutdown.pure(mkActivenessResult()),
                engineController =
                  EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
                DummyTickRequest,
                PublishUpdateViaRecordOrderPublisher.noop,
                submissionTopologySnapshotO = None,
              )
          )("construction of pending data and response failed").failOnShutdown,
          LogEntry.assertLogSeq(
            Seq(
              (
                _.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.Payloads),
                "malformed payload",
              )
            )
          ),
        )
        confirmationResponse <- result.confirmationResponsesF.failOnShutdown
      } yield confirmationResponse.valueOrFail("no response")._1.responses should matchPattern {
        case Seq(ConfirmationResponse(None, reject: LocalReject, parties))
            if reject.isMalformed && parties.isEmpty =>
      }
    }

    "fail when target package id is unvetted" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      val result = loggerFactory.assertLogs(
        shouldReject(
          targetValidationPackageId = Target(unvettedPackageId)
        ),
        _.shouldBeCantonErrorCode(ModelConformance),
      )
      result.commonValidationResult.packageVettingResult shouldBe Some(
        PackageIdUnknownOrUnvetted(
          Set(contract.contractId),
          List(PackageUnknownTo(unvettedPackageId, participant)),
          targetPsid.unwrap,
        )
      )
    }

    "fail when target package id is invalid" in {
      val result = loggerFactory.assertLogs(
        shouldReject(
          targetValidationPackageId = Target(invalidPackageId)
        ),
        _.shouldBeCantonErrorCode(ModelConformance),
      )
      inside(result.commonValidationResult.contractAuthenticationResultF.futureValueUS.swap.value) {
        case ContractValidationError(ref, contractId, rpId, reason) =>
          ref shouldBe ReassignmentRef(result.reassignmentId)
          contractId shouldBe contract.contractId
          rpId shouldBe invalidPackageId
          reason should include("invalid package")
      }
    }

    def shouldReject(
        targetValidationPackageId: Target[LfPackageId]
    ): AssignmentValidationResult = {
      val result = (for {
        ephemeralState <- statefulDependencies.map(_._2)

        fullAssignmentTree = makeFullAssignmentTree(
          targetValidationPackageId = targetValidationPackageId,
          reassigningParticipants = Set(participant),
        )

        result <- valueOrFail(
          assignmentProcessingSteps
            .constructPendingDataAndResponse(
              mkParsedRequest(fullAssignmentTree),
              ephemeralState.reassignmentCache,
              FutureUnlessShutdown.pure(mkActivenessResult()),
              engineController =
                EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
              DummyTickRequest,
              PublishUpdateViaRecordOrderPublisher.noop,
              submissionTopologySnapshotO = None,
            )
        )("construction of pending data and response failed").failOnShutdown
      } yield result).futureValue

      result.confirmationResponsesF.futureValueUS.value
        .valueOrFail("no response")
        ._1
        .responses should matchPattern { case Seq(ConfirmationResponse(_, LocalReject(_, _), _)) =>
      }
      result.pendingData.assignmentValidationResult
    }

    "fail when inconsistent stakeholders are given" in {

      val incorrectMetadata = ContractMetadata.tryCreate(Set(party1), Set(party1, party2), None)
      val incorrectStakeholders = Stakeholders(incorrectMetadata)

      val expectedMetadata = contract.metadata
      val expectedStakeholders = Stakeholders(expectedMetadata)

      val correctViewTree = makeFullAssignmentTree()
      val incorrectViewTree = makeFullAssignmentTree(
        contract = ExampleContractFactory.modify(contract, metadata = Some(incorrectMetadata)),
        reassigningParticipants = Set(participant),
      )
      val expectedError = StakeholdersMismatch(
        reassignmentRef = ReassignmentRef(incorrectViewTree.reassignmentId),
        declaredViewStakeholders = incorrectStakeholders,
        expectedStakeholders = expectedStakeholders,
      )

      val inconsistentTree = FullAssignmentTree(
        AssignmentViewTree(
          commonData = incorrectViewTree.tree.commonData,
          view = correctViewTree.tree.view,
          Target(testedProtocolVersion),
          pureCrypto,
        )
      )

      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        (for {
          deps <- statefulDependencies
          (persistentState, ephemeralState) = deps

          _ <- persistentState.reassignmentStore
            .addUnassignmentData(unassignmentData)
            .failOnShutdown

          result <-
            valueOrFail(
              assignmentProcessingSteps
                .constructPendingDataAndResponse(
                  mkParsedRequest(inconsistentTree),
                  ephemeralState.reassignmentCache,
                  FutureUnlessShutdown.pure(mkActivenessResult()),
                  engineController =
                    EngineController(participant, RequestId(CantonTimestamp.Epoch), loggerFactory),
                  DummyTickRequest,
                  PublishUpdateViaRecordOrderPublisher.noop,
                  submissionTopologySnapshotO = None,
                )
            )("construction of pending data and response failed").failOnShutdown

          metadataCheck =
            result.pendingData.assignmentValidationResult.commonValidationResult.contractAuthenticationResultF.futureValueUS
        } yield {
          metadataCheck.left.value shouldBe expectedError
          val (confirmationResponses, _) = result.confirmationResponsesF.futureValueUS.value
            .valueOrFail("no response")
          confirmationResponses.responses should matchPattern {
            case Seq(ConfirmationResponse(_, LocalReject(_, true), _)) =>
          }
        }).futureValue,
        modelConformanceError("stakeholders mismatch"),
      )
    }
  }

  "get commit set and contracts to be stored and event" should {
    val contract = ExampleContractFactory.build(
      signatories = Set(party1),
      stakeholders = Set(party1),
    )
    val rootHash = mock[RootHash]
    when(rootHash.asLedgerTransactionId).thenReturn(LedgerTransactionId.fromString("id1"))
    val pendingRequestData = AssignmentProcessingSteps.PendingAssignment(
      freshOwnTimelyTx = true,
      RequestId(CantonTimestamp.Epoch),
      RequestCounter(1),
      SequencerCounter(1),
      assignmentValidationResult = AssignmentValidationResult(
        rootHash,
        ContractsReassignmentBatch(
          contract,
          sourceValidationPackageId,
          targetValidationPackageId,
          initialReassignmentCounter,
        ),
        submitterInfo(submitter),
        reassignmentId,
        sourcePsid.map(_.opaque),
        unassignmentTs = CantonTimestamp.Epoch.minusSeconds(10),
        isReassigningParticipant = false,
        hostedConfirmingParties = contract.metadata.stakeholders,
        commonValidationResult = AssignmentValidationResult.CommonValidationResult(
          activenessResult = mkActivenessResult(),
          participantSignatureVerificationResult = None,
          contractAuthenticationResultF = EitherT.rightT(()),
          packageVettingResult = None,
          contractSerializationResult = None,
          submitterCheckResult = None,
          reassignmentIdResult = None,
          multiSynchronizerFeatureFlagCheckResult = None,
          replayCheckResult = None,
          storeCheckResult = None,
        ),
        reassigningParticipantValidationResult =
          ReassigningParticipantValidationResult(errors = Seq.empty),
        loggerFactory = loggerFactory,
      ),
      MediatorGroupRecipient(MediatorGroupIndex.zero),
      locallyRejectedF = FutureUnlessShutdown.pure(false),
      abortEngine = _ => (),
      engineAbortStatusF = FutureUnlessShutdown.pure(EngineAbortStatus.notAborted),
      DummyTickRequest,
      PublishUpdateViaRecordOrderPublisher.noop,
      trafficCost = NonNegativeLong.tryCreate(123L),
    )
    val resultTs = CantonTimestamp.Epoch

    "not reject in phase 7 because of a mismatch with the contract store" in {
      val commonValidationResult =
        pendingRequestData.assignmentValidationResult.commonValidationResult.copy(
          storeCheckResult =
            Some(StoredContractMismatch(ReassignmentRef(contract.contractId), contract.contractId))
        )
      assignmentProcessingSteps
        .checkPhase7Validations(commonValidationResult)
        .futureValueUS shouldBe None
    }

    "succeed without errors" in {

      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps

        result <- valueOrFail(
          assignmentProcessingSteps
            .getCommitSetAndContractsToBeStoredAndEventFactory(
              resultTs,
              Verdict.Approve.create(testedProtocolVersion),
              pendingRequestData,
              None,
              crypto.pureCrypto,
            )
            .failOnShutdown
        )("get commit set and contracts to be stored and event failed")
      } yield {
        result.commitSet.nonEmpty shouldBe true

        val update = result.maybeEvent.value(TestAcsChangeFactory())(Map(contract.contractId -> 1L))
        inside(update) { case reassignment: Update.SequencedReassignmentAccepted =>
          reassignment.recordTime shouldBe pendingRequestData.requestId.unwrap
          reassignment.reassignmentInfo.unassignmentRecordTime shouldBe
            pendingRequestData.assignmentValidationResult.unassignmentTs
        }
      }
    }

    "fail with mediator is not active anymore" in {
      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps
        result <-
          loggerFactory.assertLoggedWarningsAndErrorsSeq(
            valueOrFail(
              assignmentProcessingSteps
                .getCommitSetAndContractsToBeStoredAndEventFactory(
                  resultTs,
                  Verdict.Approve.create(testedProtocolVersion),
                  // request used MediatorGroupIndex.zero
                  pendingRequestData
                    .copy(mediator = MediatorGroupRecipient(MediatorGroupIndex.one)),
                  None,
                  crypto.pureCrypto,
                )
                .failOnShutdown
            )("get commit set and contracts to be stored and event failed"),
            LogEntry.assertLogSeq(
              Seq(
                (
                  _.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.MalformedRequest),
                  "mediator is not active anymore",
                )
              )
            ),
          )
      } yield result.commitSet.nonEmpty shouldBe false
    }

    "don't commit when multi-synchronizer is not enabled" in {
      val failingAssignmentValidation = pendingRequestData
        .focus(
          _.assignmentValidationResult.commonValidationResult.multiSynchronizerFeatureFlagCheckResult
        )
        .replace(Some(MultiSynchronizerIsNotEnabled(Set(participant), targetPsid.unwrap)))

      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps
        result <-
          valueOrFail(
            assignmentProcessingSteps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                Verdict.Approve.create(testedProtocolVersion),
                failingAssignmentValidation,
                None,
                crypto.pureCrypto,
              )
              .failOnShutdown
          )("get commit set and contracts to be stored and event failed")
      } yield {
        result.commitSet.nonEmpty shouldBe false
      }
    }

    def getCommitSetAndContractsToBeStoredAndEvent(
        steps: AssignmentProcessingSteps,
        pendingAssignment: PendingAssignment,
    ): Future[steps.CommitAndStoreContractsAndPublishEvent] =
      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps
        result <- steps
          .getCommitSetAndContractsToBeStoredAndEventFactory(
            resultTs,
            Verdict.Approve.create(testedProtocolVersion),
            pendingAssignment,
            None,
            crypto.pureCrypto,
          )
          .value
          .failOnShutdown
      } yield result.valueOrFail("get commit set and contracts to be stored and event failed")

    def failedActivenessAlarm(entries: Seq[LogEntry]): Assertion =
      LogEntry.assertLogSeq(
        Seq(
          (
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ shouldBe s"Assignment request ${pendingRequestData.requestId} with failed activeness check is approved.",
            ),
            "failed activeness check",
          )
        )
      )(entries)

    val failingActivenessValidation = pendingRequestData
      .focus(_.assignmentValidationResult.commonValidationResult.activenessResult)
      .replace(mkActivenessResult(locked = Set(contract.contractId)))

    "alarm and crash when the activeness check failed and crashAfterFailedValidation is set" in {
      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        getCommitSetAndContractsToBeStoredAndEvent(
          testInstance(
            targetPsid,
            cryptoClient,
            None,
            testContractAuthenticator,
            crashAfterFailedValidation = true,
          ),
          failingActivenessValidation,
        ).failed.map(_ shouldBe a[RuntimeException]),
        failedActivenessAlarm,
      )
    }

    "alarm but commit when the activeness check failed and crashAfterFailedValidation is not set" in {
      for {
        result <- loggerFactory.assertLoggedWarningsAndErrorsSeq(
          getCommitSetAndContractsToBeStoredAndEvent(
            testInstance(
              targetPsid,
              cryptoClient,
              None,
              testContractAuthenticator,
              crashAfterFailedValidation = false,
            ),
            failingActivenessValidation,
          ),
          failedActivenessAlarm,
        )
      } yield result.commitSet.nonEmpty shouldBe true
    }

    def assertNoAlarmWhenOnlyReassignmentIdIsInactive(
        isReassigningParticipant: Boolean
    ): Future[Assertion] = {
      val inactiveReassignmentId = pendingRequestData
        .focus(_.assignmentValidationResult.isReassigningParticipant)
        .replace(isReassigningParticipant)
        .focus(_.assignmentValidationResult.commonValidationResult.activenessResult)
        .replace(mkActivenessResult(inactiveReassignments = Set(reassignmentId)))

      for {
        result <- loggerFactory.assertLoggedWarningsAndErrorsSeq(
          getCommitSetAndContractsToBeStoredAndEvent(
            assignmentProcessingSteps,
            inactiveReassignmentId,
          ),
          _ shouldBe empty,
        )
      } yield result.commitSet.nonEmpty shouldBe true
    }

    "not alarm on a non-reassigning participant when only the reassignment id is inactive" in {
      assertNoAlarmWhenOnlyReassignmentIdIsInactive(isReassigningParticipant = false)
    }

    "not alarm on a reassigning participant when only the reassignment id is inactive and the assignment is not completed" in {
      assertNoAlarmWhenOnlyReassignmentIdIsInactive(isReassigningParticipant = true)
    }

    "alarm on a reassigning participant when the assignment is completed" in {
      val completedAssignment = pendingRequestData
        .focus(_.assignmentValidationResult.isReassigningParticipant)
        .replace(true)
        .focus(_.assignmentValidationResult.commonValidationResult.activenessResult)
        .replace(mkActivenessResult(inactiveReassignments = Set(reassignmentId)))
        .focus(_.assignmentValidationResult.reassigningParticipantValidationResult)
        .replace(ReassigningParticipantValidationResult(Seq(AssignmentCompleted(reassignmentId))))

      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        getCommitSetAndContractsToBeStoredAndEvent(
          assignmentProcessingSteps,
          completedAssignment,
        ).failed.map(_ shouldBe a[RuntimeException]),
        failedActivenessAlarm,
      )
    }

    "complete the reassignment in the store on a reassigning participant" in {
      val reassigningParticipantData = pendingRequestData
        .focus(_.assignmentValidationResult.isReassigningParticipant)
        .replace(true)

      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps
        result <-
          valueOrFail(
            assignmentProcessingSteps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                Verdict.Approve.create(testedProtocolVersion),
                reassigningParticipantData,
                None,
                crypto.pureCrypto,
              )
              .failOnShutdown
          )("get commit set and contracts to be stored and event failed")
        commitSet <- result.commitSet.value.failOnShutdown
      } yield commitSet.reassignments shouldBe Seq(reassignmentId)
    }

    "not complete the reassignment in the store on a non-reassigning participant" in {
      for {
        deps <- statefulDependencies
        (_persistentState, state) = deps
        result <-
          valueOrFail(
            assignmentProcessingSteps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                Verdict.Approve.create(testedProtocolVersion),
                pendingRequestData,
                None,
                crypto.pureCrypto,
              )
              .failOnShutdown
          )("get commit set and contracts to be stored and event failed")
        commitSet <- result.commitSet.value.failOnShutdown
      } yield commitSet.reassignments shouldBe empty
    }
  }

  "event and submission id for rejected command" should {
    "report the submission id in the completion" in {
      val submissionId = LedgerSubmissionId.assertFromString("rejected-submission-id")
      val ts = CantonTimestamp.Epoch

      val (updateO, _) = assignmentProcessingSteps.eventAndSubmissionIdForRejectedCommand(
        ts,
        SequencerCounter(0),
        submitterInfo(party1).copy(submissionId = Some(submissionId)),
        TestHash.dummyRootHash,
        freshOwnTimelyTx = true,
        TransactionProcessor.SubmissionErrors.NoViewWithValidRecipients.Error(ts),
        NonNegativeLong.zero,
      )

      inside(updateO) { case Some(rejected: Update.SequencedCommandRejected) =>
        rejected.completionInfo.submissionId shouldBe Some(submissionId)
      }
    }

    def rejectedCommandUpdate(freshOwnTimelyTx: Boolean) = {
      val ts = CantonTimestamp.Epoch
      assignmentProcessingSteps
        .eventAndSubmissionIdForRejectedCommand(
          ts,
          SequencerCounter(0),
          submitterInfo(party1),
          TestHash.dummyRootHash,
          freshOwnTimelyTx,
          TransactionProcessor.SubmissionErrors.NoViewWithValidRecipients.Error(ts),
          NonNegativeLong.zero,
        )
        ._1
    }

    "not report a completion if the request is not fresh own timely" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      rejectedCommandUpdate(freshOwnTimelyTx = false) shouldBe None
    }

    "report a completion before the replay protection for reassignments even if the request is not fresh own timely" onlyRunWhen (testedProtocolVersion < ProtocolVersion.v38) in {
      rejectedCommandUpdate(freshOwnTimelyTx = false) shouldBe defined
    }
  }

  "verify the submitting participant signature" should {
    val assignmentTree = makeFullAssignmentTree()

    "succeed when the signature is correct" in {
      for {
        signature <- cryptoSnapshot
          .sign(
            assignmentTree.rootHash.unwrap,
            SigningKeyUsage.ProtocolOnly,
            None, // not needed for unit tests; session signing keys disabled
          )
          .valueOrFailShutdown("signing failed")

        parsed = mkParsedRequest(
          assignmentTree
        ).copy(signatureO = Some(signature))
        authenticationError <-
          AuthenticationValidator.verifyViewSignature(parsed).failOnShutdown
      } yield authenticationError shouldBe None
    }

    "fail when the signature is missing" in {
      val parsed = mkParsedRequest(
        assignmentTree
      ).copy(signatureO = None)
      for {
        authenticationError <-
          AuthenticationValidator.verifyViewSignature(parsed).failOnShutdown
      } yield authenticationError shouldBe Some(
        AuthenticationError.MissingSignature(parsed.requestId, ViewPosition(List()))
      )
    }

    "fail when the signature is incorrect" in {
      for {
        signature <- cryptoSnapshot
          .sign(
            TestHash.digest("wrong signature"),
            SigningKeyUsage.ProtocolOnly,
            None, // not needed for unit tests; session signing keys disabled
          )
          .valueOrFailShutdown("signing failed")

        parsed = mkParsedRequest(
          assignmentTree
        ).copy(signatureO = Some(signature))
        authenticationError <-
          AuthenticationValidator.verifyViewSignature(parsed).failOnShutdown
      } yield {
        parsed.requestId
        authenticationError.value should matchPattern {
          case AuthenticationError.InvalidSignature(_, ViewPosition(List()), _) =>
        }
      }
    }
  }

  private def testInstance(
      targetSynchronizer: Target[PhysicalSynchronizerId],
      snapshotOverride: SynchronizerCryptoClient,
      awaitTimestampOverride: Option[Future[Unit]],
      contractValidator: ContractValidator = ContractValidator.AllowAll,
      crashAfterFailedValidation: Boolean = true,
  ) = {

    val pureCrypto = new SymbolicPureCrypto
    val seedGenerator = new SeedGenerator(pureCrypto)

    new AssignmentProcessingSteps(
      targetSynchronizer,
      participant,
      TestReassignmentCoordination.apply(
        Set(),
        CantonTimestamp.Epoch,
        Some(snapshotOverride.currentSnapshotApproximation.futureValueUS),
        Some(awaitTimestampOverride),
        loggerFactory,
      ),
      snapshotOverride,
      seedGenerator,
      contractValidator,
      LegacyContractV11StoreCheck.Disabled,
      Target(defaultStaticSynchronizerParameters),
      clock,
      Target(testedProtocolVersion),
      reassignmentMetrics = ParticipantTestMetrics.synchronizer.reassignments,
      participantNodeParameters = ParticipantNodeParameters
        .forTestingOnly(testedProtocolVersion)
        .copy(crashAfterFailedValidation = crashAfterFailedValidation),
      loggerFactory = loggerFactory,
    )
  }

  private def makeFullAssignmentTree(
      submitter: LfPartyId = party1,
      contract: ContractInstance = contract,
      sourceValidationPackageId: Source[LfPackageId] = Source(contract.templateId.packageId),
      targetValidationPackageId: Target[LfPackageId] = Target(contract.templateId.packageId),
      targetSynchronizer: Target[PhysicalSynchronizerId] = targetPsid,
      targetMediator: MediatorGroupRecipient = targetMediator,
      uuid: UUID = new UUID(4L, 5L),
      reassigningParticipants: Set[ParticipantId] = Set.empty,
      unassignmentTs: CantonTimestamp = CantonTimestamp.Epoch,
  ): FullAssignmentTree = {
    val seed = seedGenerator.generateSaltSeed()

    val reassignmentId = ReassignmentId.single(
      sourcePsid,
      targetSynchronizer,
      CantonTimestamp.Epoch,
      contract.contractId,
      ReassignmentCounter(1),
    )

    valueOrFail(
      AssignmentProcessingSteps.makeFullAssignmentTree(
        crypto.pureCrypto,
        seed,
        reassignmentId,
        submitterInfo(submitter),
        ContractsReassignmentBatch(
          contract,
          sourceValidationPackageId,
          targetValidationPackageId,
          initialReassignmentCounter,
        ),
        sourcePsid.map(_.opaque),
        targetSynchronizer,
        targetMediator,
        uuid,
        Target(testedProtocolVersion),
        reassigningParticipants = reassigningParticipants,
        unassignmentTs,
      )
    )("Failed to create FullAssignmentTree")
  }

  private def fullAssignmentTreeFromUnassignmentData(
      unassignmentData: UnassignmentData,
      submitter: LfPartyId = party1,
      targetMediator: MediatorGroupRecipient = targetMediator,
      uuid: UUID = new UUID(4L, 5L),
  ): FullAssignmentTree = {
    val seed = seedGenerator.generateSaltSeed()

    valueOrFail(
      AssignmentProcessingSteps.makeFullAssignmentTree(
        crypto.pureCrypto,
        seed,
        unassignmentData.reassignmentId,
        submitterInfo(submitter),
        unassignmentData.contractsBatch,
        unassignmentData.sourcePsid,
        unassignmentData.targetPsid.map(_.parseAsPhysical().value),
        targetMediator,
        uuid,
        Target(testedProtocolVersion),
        reassigningParticipants = unassignmentData.reassigningParticipants,
        unassignmentData.unassignmentTs,
      )
    )("Failed to create FullAssignmentTree")
  }

  private def encryptFullAssignmentTree(
      tree: FullAssignmentTree,
      recipients: Recipients,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
  ): Future[EncryptedViewMessage[AssignmentViewType]] =
    for {
      viewsToKeyMap <- EncryptedViewMessageFactory
        .generateKeysFromRecipients(
          Seq((ViewHashAndRecipients(tree.viewHash, recipients), None, tree.informees.toList)),
          parallel = true,
          crypto.pureCrypto,
          cryptoSnapshot,
          sessionKeyStore,
        )
        .valueOrFailShutdown("cannot generate encryption key for transfer-in request")

      submittingParticipantSignature <- cryptoSnapshot
        .sign(
          tree.rootHash.unwrap,
          SigningKeyUsage.ProtocolOnly,
          None, // not needed for unit tests; session signing keys disabled
        )
        .valueOrFailShutdown("cannot sign assignment request")

      encryptedTree <- EncryptedViewMessageFactory
        .encryptView(AssignmentViewType)(
          tree,
          viewsToKeyMap.keyAndEncryptedRandomnessByRecipients(recipients),
          submittingParticipantSignature,
          cryptoSnapshot,
          testedProtocolVersion,
        )
        .valueOrFailShutdown("cannot encrypt assignment request")

    } yield encryptedTree
}
