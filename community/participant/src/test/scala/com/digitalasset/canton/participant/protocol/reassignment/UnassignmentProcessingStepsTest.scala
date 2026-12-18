// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.Eval
import cats.data.EitherT
import cats.implicits.*
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.config.{
  CachingConfigs,
  DefaultProcessingTimeouts,
  SessionEncryptionKeyCacheConfig,
}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{
  Signature,
  SigningKeyUsage,
  SyncCryptoError,
  SynchronizerCrypto,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
  TestHash,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ViewType.UnassignmentViewType
import com.digitalasset.canton.ledger.error.groups.ConsistencyErrors
import com.digitalasset.canton.ledger.participant.state.{TestAcsChangeFactory, Update}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{DefaultPromiseUnlessShutdownFactory, FutureUnlessShutdown}
import com.digitalasset.canton.logging.{
  ErrorLoggingContext,
  LogEntry,
  NamedLoggingContext,
  SuppressionRule,
}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.admin.party.{
  FreezingToOnboardingScheduler,
  OnboardingClearanceScheduler,
}
import com.digitalasset.canton.participant.commitment.AcsCommitmentSender
import com.digitalasset.canton.participant.event.RecordOrderPublisher
import com.digitalasset.canton.participant.ledger.api.{LedgerApiIndexer, LedgerApiStore}
import com.digitalasset.canton.participant.metrics.{
  ParticipantTestMetrics,
  ReassignmentMetrics,
  TestReassignmentMetrics,
}
import com.digitalasset.canton.participant.protocol.EngineController.EngineAbortStatus
import com.digitalasset.canton.participant.protocol.ProtocolProcessor.{
  IncompleteLightViewTree,
  MalformedPayload,
  SequencerRequestError,
}
import com.digitalasset.canton.participant.protocol.conflictdetection.ConflictDetectionHelpers.{
  mkActivenessResult,
  mkActivenessSet,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers.TestValidator
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentValidationError.{
  ContractSerializationVersionNotSupported,
  ContractValidationError,
  MultiSynchronizerIsNotEnabled,
  PackageIdUnknownOrUnvetted,
  StoredContractMismatch,
}
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentProcessingSteps.PendingUnassignment
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentProcessorError.*
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentValidationResult.{
  CommonValidationResult,
  ReassigningParticipantValidationResult,
}
import com.digitalasset.canton.participant.protocol.submission.EncryptedViewMessageFactory.ViewHashAndRecipients
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.PackageUnknownTo
import com.digitalasset.canton.participant.protocol.submission.{
  ChangeIdHash,
  EncryptedViewMessageFactory,
  InFlightSubmission,
  InFlightSubmissionSynchronizerTracker,
  InFlightSubmissionTracker,
  SeedGenerator,
  UnsequencedSubmission,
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
import com.digitalasset.canton.participant.store.ActiveContractStore.Active
import com.digitalasset.canton.participant.store.memory.*
import com.digitalasset.canton.participant.store.{
  AcsCounterParticipantConfigStore,
  DamlPackageStore,
  SyncPersistentState,
}
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.participant.topology.FailingOfflineTopologyLookup
import com.digitalasset.canton.participant.util.TimeOfChange
import com.digitalasset.canton.platform.apiserver.services.admin.PackageUpgradeValidator
import com.digitalasset.canton.platform.apiserver.services.command.SubmissionAccounting
import com.digitalasset.canton.platform.config.StringInterningConfig
import com.digitalasset.canton.platform.store.interning.{
  RawStringInterningReader,
  StringInterningImpl,
}
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.sequencing.client.SendAsyncClientError
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.store.memory.InMemoryIndexedStringStore
import com.digitalasset.canton.store.packagemeta.PackageMetadata
import com.digitalasset.canton.store.packagemeta.PackageMetadata.{
  LocalPackagePreference,
  PackageResolution,
}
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
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.transaction.ParticipantPermission.{
  Confirmation,
  Observation,
  Submission,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.LfTransactionBuilder.{defaultPackageId, defaultPackageName}
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{ContractValidator, ReassignmentTag, ResourceUtil}
import com.digitalasset.canton.version.LfSerializationVersionToProtocolVersions.maxSerializationVersionForProtocolVersion
import com.digitalasset.canton.version.{HasTestCloseContext, ProtocolVersion}
import com.digitalasset.canton.{
  BaseTest,
  FailOnShutdown,
  HasExecutorService,
  LedgerCommandId,
  LedgerSubmissionId,
  LedgerUserId,
  LfPackageId,
  LfPackageVersion,
  LfPartyId,
  ProtocolVersionChecksAsyncWordSpec,
  ReassignmentCounter,
  RequestCounter,
  SequencerCounter,
}
import com.digitalasset.daml.lf.data.Ref
import com.digitalasset.nonempty.NonEmpty
import monocle.macros.syntax.lens.*
import org.apache.pekko.stream.Materializer
import org.scalatest
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec
import org.slf4j.event.Level

import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.nowarn
import scala.concurrent.{ExecutionContext, Future}

@nowarn("msg=match may not be exhaustive")
final class UnassignmentProcessingStepsTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutorService
    with HasTestCloseContext
    with ProtocolVersionChecksAsyncWordSpec
    with FailOnShutdown {

  private implicit val ec: ExecutionContext = executorService

  private val testTopologyTimestamp = CantonTimestamp.Epoch

  private lazy val sourceSynchronizer = Source(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("source::synchronizer")).toPhysical
  )
  private lazy val sourceMediator = MediatorGroupRecipient(MediatorGroupIndex.zero)
  private lazy val targetSynchronizer = Target(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("target::synchronizer")).toPhysical
  )

  private lazy val submitter: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("submitter::party")
  ).toLf
  private lazy val party1: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("party1::party")
  ).toLf
  private lazy val party2: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("party2::party")
  ).toLf

  private lazy val submittingParticipant = ParticipantId(
    UniqueIdentifier.tryFromProtoPrimitive("submitting::participant")
  )

  private lazy val initialReassignmentCounter: ReassignmentCounter = ReassignmentCounter.Genesis

  private def submitterMetadata(submitter: LfPartyId): ReassignmentSubmitterMetadata =
    ReassignmentSubmitterMetadata(
      submitter,
      submittingParticipant,
      LedgerCommandId.assertFromString("unassignment-processing-steps-command-id"),
      submissionId = None,
      LedgerUserId.assertFromString("tests"),
      workflowId = None,
      maxSequencingTime = ReassignmentDataHelpers.maxSequencingTimeFor(testedProtocolVersion),
    )

  private def submissionInfo(submitter: LfPartyId): ReassignmentSubmissionInfo =
    ReassignmentSubmissionInfo(
      submitter,
      submittingParticipant,
      LedgerCommandId.assertFromString("unassignment-processing-steps-command-id"),
      submissionId = None,
      LedgerUserId.assertFromString("tests"),
      workflowId = None,
      origin = ReassignmentOrigin.Manual,
    )

  private def changeIdHash(submitter: LfPartyId): ChangeIdHash = {
    val info = submissionInfo(submitter)
    ChangeIdHash.ledgerApiUnassignment(info.userId, info.commandId, info.submitter)
  }

  private lazy val adminSubmitter: LfPartyId = submittingParticipant.adminParty.toLf

  private lazy val crypto =
    SymbolicCrypto.create(testedReleaseProtocolVersion, timeouts, loggerFactory)

  private lazy val ledgerApiIndexer = mock[LedgerApiIndexer]
  private lazy val contractStore = new InMemoryContractStore(timeouts, loggerFactory)

  private lazy val clock = new WallClock(timeouts, loggerFactory)
  private lazy val indexedStringStore = new InMemoryIndexedStringStore(minIndex = 1, maxIndex = 1)
  private lazy val ledgerApiStore = mock[LedgerApiStore]
  when(ledgerApiStore.stringInterning).thenReturn(
    new StringInterningImpl(
      stringInterningReader = mock[RawStringInterningReader],
      config = StringInterningConfig(),
      loggerFactory = loggerFactory,
    )(ec, mock[Materializer])
  )
  private lazy val logicalPersistentState =
    new InMemoryLogicalSyncPersistentState(
      IndexedSynchronizer.tryCreate(sourceSynchronizer.unwrap, 1),
      ParticipantNodeParameters.forTestingOnly(testedProtocolVersion),
      indexedStringStore = indexedStringStore,
      contractStore = contractStore,
      acsCounterParticipantConfigStore = mock[AcsCounterParticipantConfigStore],
      Eval.now(ledgerApiStore),
      submittingParticipant,
      new FailingOfflineTopologyLookup(),
      loggerFactory,
      FutureSupervisor.Noop,
    )
  private lazy val physicalSyncPersistentState = new InMemoryPhysicalSyncPersistentState(
    SynchronizerCrypto(crypto, defaultStaticSynchronizerParameters),
    IndexedPhysicalSynchronizer.tryCreate(sourceSynchronizer.unwrap, 1),
    defaultStaticSynchronizerParameters,
    predecessor = None,
    loggerFactory,
    timeouts,
    futureSupervisor,
  )

  val persistentState =
    new SyncPersistentState(logicalPersistentState, physicalSyncPersistentState, loggerFactory)

  private def mkState: SyncEphemeralState =
    new SyncEphemeralState(
      submittingParticipant,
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
      loggerFactory,
      FutureSupervisor.Noop,
      clock,
    )

  private lazy val unassignmentRequest = UnassignmentRequest(
    submitterMetadata = submitterMetadata(party1),
    reassigningParticipants = Set(submittingParticipant),
    ContractsReassignmentBatch(
      contract,
      sourceValidationPackageId,
      targetValidationPackageId,
      initialReassignmentCounter,
    ),
    sourceSynchronizer,
    sourceMediator,
    targetSynchronizer,
    targetTs,
  )

  private def createTestingIdentityFactory(
      topology: Map[ParticipantId, Map[LfPartyId, ParticipantPermission]],
      packages: Map[ParticipantId, Seq[LfPackageId]],
      synchronizers: Set[PhysicalSynchronizerId] = Set(DefaultTestIdentities.physicalSynchronizerId),
  ) =
    TestingTopology(synchronizers)
      .withReversedTopology(topology)
      .withPackages(packages)
      .enableMultiSynchronizer(topology.keys.toSeq*)
      .build(loggerFactory)

  private val defaultTopologyPackageIds = Seq(
    sourceValidationPackageId.unwrap,
    targetValidationPackageId.unwrap,
    ExampleContractFactory.packageId,
  )

  private def createTestingTopologySnapshot(
      topology: Map[ParticipantId, Map[LfPartyId, ParticipantPermission]],
      packagesOverride: Option[Map[ParticipantId, Seq[LfPackageId]]] = None,
  ): TopologySnapshot = {

    val defaultPackages = topology.keys.map(_ -> defaultTopologyPackageIds).toMap

    val packages = packagesOverride.getOrElse(defaultPackages)
    createTestingIdentityFactory(topology, packages).topologySnapshot()
  }

  private def createCryptoFactory(
      packages: Seq[LfPackageId] = defaultTopologyPackageIds
  ) = {
    val topology = Map(
      submittingParticipant -> Map(
        party1 -> ParticipantPermission.Submission,
        submitter -> ParticipantPermission.Submission,
        submittingParticipant.adminParty.toLf -> ParticipantPermission.Submission,
      )
    )
    createTestingIdentityFactory(
      topology = topology,
      packages = topology.keys.map(_ -> packages).toMap,
      synchronizers = Set(sourceSynchronizer.unwrap, targetSynchronizer.unwrap),
    )
  }

  private lazy val cryptoFactory = createCryptoFactory()

  private def createCryptoClient(
      testingIdentityFactory: TestingIdentityFactory = cryptoFactory
  ) =
    testingIdentityFactory
      .forOwnerAndSynchronizer(submittingParticipant, sourceSynchronizer.unwrap)

  private lazy val cryptoClient = createCryptoClient()
  private lazy val cryptoSnapshot = cryptoClient.currentSnapshotApproximation.futureValueUS

  private lazy val seedGenerator = new SeedGenerator(crypto.pureCrypto)

  private def createReassignmentCoordination(
      cryptoSnapshot: SynchronizerSnapshotSyncCryptoApi = cryptoSnapshot,
      approximateTimestamp: CantonTimestamp = CantonTimestamp.Epoch,
      unknownPsids: Set[PhysicalSynchronizerId] = Set.empty,
      assignmentBySubmission: PhysicalSynchronizerId => Option[ReassignmentSubmissionHandle] = {
        (_: PhysicalSynchronizerId) => None
      },
  ) =
    TestReassignmentCoordination(
      synchronizers = Set(Target(sourceSynchronizer.unwrap), targetSynchronizer),
      timeProofTimestamp = approximateTimestamp,
      snapshotOverride = Some(cryptoSnapshot),
      awaitTimestampOverride = Some(None),
      loggerFactory = loggerFactory,
      packages = Seq(ExampleContractFactory.packageId),
      unknownPsids = unknownPsids,
      assignmentBySubmission = assignmentBySubmission,
    )(directExecutionContext)

  private lazy val coordination: ReassignmentCoordination =
    createReassignmentCoordination()

  private val packageVersion = LfPackageVersion.assertFromString("1.0")
  private val packageMetadataView = new PackageMetadataView {
    override def packageStore: DamlPackageStore = mock[DamlPackageStore]
    override def getSnapshot(implicit errorLoggingContext: ErrorLoggingContext): PackageMetadata =
      PackageMetadata(
        packageNameMap = Map(
          defaultPackageName -> PackageResolution(
            LocalPackagePreference(packageVersion, defaultPackageId),
            NonEmpty.mk(Set, defaultPackageId),
          )
        ),
        packageIdVersionMap = Map(defaultPackageId -> (defaultPackageName, packageVersion)),
      )
    override val packageUpgradeValidator: PackageUpgradeValidator = mock[PackageUpgradeValidator]
    override def close(): Unit = ()
  }

  private def createUnassignmentProcessingSteps(
      reassignmentCoordination: ReassignmentCoordination = coordination,
      cryptoClient: SynchronizerCryptoClient = cryptoClient,
      contractValidator: ContractValidator = ContractValidator.AllowAll,
      participantId: ParticipantId = submittingParticipant,
      reassignmentMetrics: ReassignmentMetrics = TestReassignmentMetrics(),
      crashAfterFailedValidation: Boolean = true,
      packageMetadataView: PackageMetadataView = packageMetadataView,
  ) =
    new UnassignmentProcessingSteps(
      sourceSynchronizer,
      participantId,
      reassignmentCoordination,
      cryptoClient,
      seedGenerator,
      Source(defaultStaticSynchronizerParameters),
      contractValidator,
      LegacyContractV11StoreCheck.Disabled,
      clock,
      Source(testedProtocolVersion),
      reassignmentMetrics,
      ParticipantNodeParameters
        .forTestingOnly(testedProtocolVersion)
        .copy(crashAfterFailedValidation = crashAfterFailedValidation),
      packageMetadataView,
      loggerFactory,
    )(executorService)

  private lazy val unassignmentProcessingSteps: UnassignmentProcessingSteps =
    createUnassignmentProcessingSteps()

  private lazy val Seq(
    (participant1, admin1),
    (participant2, _),
    (participant3, _),
    (participant4, _),
  ) =
    (1 to 4).map { i =>
      val participant =
        ParticipantId(UniqueIdentifier.tryFromProtoPrimitive(s"participant$i::participant"))
      val admin = participant.adminParty.toLf
      participant -> admin
    }

  private lazy val targetTs = Target(CantonTimestamp.Epoch)

  private lazy val contract = ExampleContractFactory.build(
    signatories = Set(submitter),
    stakeholders = Set(submitter, party1),
  )
  private lazy val contractId = contract.contractId

  private lazy val sourceValidationPackageId = Source(
    LfPackageId.assertFromString("source-rep-pkg-id")
  )
  private lazy val targetValidationPackageId = Target(
    LfPackageId.assertFromString("target-rep-pkg-id")
  )

  private val reassignmentId = ReassignmentId.tryCreate("00")

  private def mkParsedRequest(
      view: FullUnassignmentTree,
      recipients: Recipients,
      signatureO: Option[Signature],
      snapshot: SynchronizerSnapshotSyncCryptoApi = cryptoSnapshot,
  ): ParsedReassignmentRequest[FullUnassignmentTree] = ParsedReassignmentRequest(
    RequestCounter(1),
    CantonTimestamp.Epoch,
    SequencerCounter(1),
    view,
    recipients,
    signatureO,
    None,
    isFreshOwnTimelyRequest = true,
    areContractsUnknown = false,
    Seq.empty,
    sourceMediator,
    snapshot,
    snapshot.ipsSnapshot.findDynamicSynchronizerParameters().futureValueUS.value,
    reassignmentId,
    NonNegativeLong.tryCreate(789),
  )

  "UnassignmentRequest.validated" should {
    val testingTopology = createTestingTopologySnapshot(
      Map(
        submittingParticipant -> Map(submitter -> Submission),
        participant1 -> Map(party1 -> Submission),
        participant2 -> Map(party2 -> Submission),
      )
    )

    def mkUnassignmentResult(
        sourceTopologySnapshot: TopologySnapshot,
        targetTopologySnapshot: TopologySnapshot,
        contractValidator: ContractValidator = ContractValidator.AllowAll,
        stakeholdersOverride: Option[Stakeholders] = None,
    ): Either[ReassignmentValidationError, UnassignmentRequestValidated] = {
      val updatedContract = stakeholdersOverride.fold(contract)(stakeholders =>
        ExampleContractFactory.build(
          signatories = stakeholders.signatories,
          stakeholders = stakeholders.all,
          overrideContractId = Some(contract.contractId),
        )
      )
      mkUnassignmentResultForContract(
        sourceTopologySnapshot,
        targetTopologySnapshot,
        updatedContract,
        contractValidator: ContractValidator,
      )
    }

    def mkUnassignmentResultForContract(
        sourceTopologySnapshot: TopologySnapshot,
        targetTopologySnapshot: TopologySnapshot,
        updatedContract: ContractInstance,
        contractValidator: ContractValidator = ContractValidator.AllowAll,
    ): Either[ReassignmentValidationError, UnassignmentRequestValidated] =
      UnassignmentRequest
        .validated(
          submittingParticipant,
          ContractsReassignmentBatch(
            updatedContract,
            sourceValidationPackageId,
            targetValidationPackageId,
            initialReassignmentCounter,
          ),
          contractValidator,
          submitterMetadata(submitter),
          sourceSynchronizer,
          sourceMediator,
          targetSynchronizer,
          Source(sourceTopologySnapshot),
          Target(targetTopologySnapshot),
        )
        .value
        .failOnShutdown
        .futureValue

    "fail if submitter is not a stakeholder" in {
      val stakeholders = Stakeholders.tryCreate(Set(party1, party2), Set(party2))
      mkUnassignmentResult(
        testingTopology,
        testingTopology,
        stakeholdersOverride = Some(stakeholders),
      ).left.value shouldBe ReassignmentValidationError.SubmitterMustBeStakeholder(
        ReassignmentRef(contractId),
        submitter,
        stakeholders.all,
      )
    }

    def testInvalidRepresentativeContract(invalidPackageId: LfPackageId): scalatest.Assertion = {
      val expected = "invalid-contract"

      val contractValidator =
        new ReassignmentDataHelpers.TestValidator(
          Map(
            (contract.contractId, invalidPackageId) -> expected
          )
        )

      inside(
        mkUnassignmentResult(
          testingTopology,
          testingTopology,
          contractValidator = contractValidator,
        ).left.value
      ) { case actual: ContractValidationError =>
        actual.reassignmentRef shouldBe ReassignmentRef(contract.contractId)
        actual.contractId shouldBe contract.contractId
        actual.representativePackageId shouldBe invalidPackageId
        actual.reason should include(expected)
      }
    }

    "fail if contract does not authenticate against source validation package" in {
      testInvalidRepresentativeContract(sourceValidationPackageId.unwrap)
    }

    "fail if contract does not authenticate against target validation package" in {
      testInvalidRepresentativeContract(targetValidationPackageId.unwrap)
    }

    "fail if the contract serialization version is not supported by the target synchronizer" onlyRunWithOrLessThan ProtocolVersion.latest in {
      val devContract =
        ExampleContractFactory.modify(contract, version = Some(LfSerializationVersion.VDev))

      mkUnassignmentResultForContract(
        testingTopology,
        testingTopology,
        devContract,
      ).left.value shouldBe ContractSerializationVersionNotSupported(
        reassignmentRef = ReassignmentRef(devContract.contractId),
        targetSynchronizerId = targetSynchronizer.unwrap,
        maxSynchronizerVersion = maxSerializationVersionForProtocolVersion(testedProtocolVersion),
        contractVersion = LfSerializationVersion.VDev,
      )
    }

    "fail if submitting party is not hosted on participant" in {
      val ipsNotHostedOnParticipant =
        createTestingTopologySnapshot(Map.empty)

      mkUnassignmentResult(
        ipsNotHostedOnParticipant,
        testingTopology,
      ).left.value shouldBe ReassignmentValidationError.NotHostedOnParticipant(
        ReassignmentRef(contractId),
        submitter,
        submittingParticipant,
      )
    }

    "succeed if a stakeholder cannot submit on target synchronizer" in {
      val ipsNoSubmissionOnTarget = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(submitter -> Submission),
          participant1 -> Map(party1 -> Confirmation),
        )
      )

      val stakeholders = Stakeholders.tryCreate(Set(submitter, party1), Set(submitter))
      mkUnassignmentResult(
        testingTopology,
        ipsNoSubmissionOnTarget,
        stakeholdersOverride = Some(stakeholders),
      ).value shouldBe a[UnassignmentRequestValidated]
    }

    "fail if a signatory is not hosted on a confirming reassigning participant" in {
      val ipsConfirmationOnSource = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(submitter -> Submission),
          participant1 -> Map(party1 -> Confirmation),
        )
      )

      val ipsNoConfirmationOnTarget = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(submitter -> Submission),
          participant1 -> Map(party1 -> Observation),
        )
      )

      val stakeholders =
        Stakeholders.withSignatoriesAndObservers(Set(party1), Set(party1, submitter))
      val result = mkUnassignmentResult(
        ipsConfirmationOnSource,
        ipsNoConfirmationOnTarget,
        stakeholdersOverride = Some(stakeholders),
      )

      val expectedError = ReassignmentValidationError.StakeholderHostingErrors(
        s"Signatory $party1 requires at least 1 signatory reassigning participants on synchronizer target, but only 0 are available"
      )

      result.left.value shouldBe expectedError
    }

    def testPackageVettingFailure(
        participantId: ParticipantId,
        missingPackageId: ReassignmentTag[LfPackageId],
        expectedSychronizerId: PhysicalSynchronizerId,
    ): Assertion = {

      val packagesOverride =
        Seq(submittingParticipant, participant1)
          .map(_ -> Seq(sourceValidationPackageId, targetValidationPackageId).map(_.unwrap))
          .toMap

      val modifiedPackageOverride =
        packagesOverride.map {
          case (k, v) if k == participantId => (k, v.filterNot(_ == missingPackageId.unwrap))
          case other => other
        }

      val (sourcePackagesOverride, targetPackagesOverride) = missingPackageId match {
        case Source(_) => (modifiedPackageOverride, packagesOverride)
        case Target(_) => (packagesOverride, modifiedPackageOverride)
      }

      val sourceSynchronizerTopology =
        createTestingTopologySnapshot(
          Map(
            submittingParticipant -> Map(submitter -> Submission),
            participant1 -> Map(party1 -> Submission),
          ),
          packagesOverride = Some(sourcePackagesOverride),
        )

      val targetSynchronizerTopology =
        createTestingTopologySnapshot(
          topology = Map(
            submittingParticipant -> Map(submitter -> Submission),
            participant1 -> Map(party1 -> Submission),
          ),
          packagesOverride = Some(targetPackagesOverride),
        )

      val stakeholders =
        Stakeholders.tryCreate(Set(submitter, adminSubmitter, admin1), Set(submitter))
      val result = mkUnassignmentResult(
        sourceTopologySnapshot = sourceSynchronizerTopology,
        targetTopologySnapshot = targetSynchronizerTopology,
        stakeholdersOverride = Some(stakeholders),
      )

      val expected = PackageIdUnknownOrUnvetted(
        Set(contractId),
        unknownTo = List(PackageUnknownTo(missingPackageId.unwrap, participantId)),
        expectedSychronizerId,
      )

      result.left.value shouldBe expected
    }

    "fail vetting if source validation packages are not vetted on source synchronizer" in {
      forEvery(List(submittingParticipant, participant1)) { participantId =>
        testPackageVettingFailure(
          participantId,
          sourceValidationPackageId,
          sourceSynchronizer.unwrap,
        )
      }
    }

    "fail vetting if target validation packages are not vetted in target synchronizer" in {
      forEvery(List(submittingParticipant, participant1)) { participantId =>
        testPackageVettingFailure(
          participantId,
          targetValidationPackageId,
          targetSynchronizer.unwrap,
        )
      }
    }

    "pick the active confirming admin party" in {
      val ipsAdminNoConfirmation = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(adminSubmitter -> Submission, submitter -> Submission),
          participant1 -> Map(party1 -> Confirmation),
          participant2 -> Map(party1 -> Observation), // Not reassigning (cannot confirm)
        )
      )
      val result = mkUnassignmentResult(ipsAdminNoConfirmation, testingTopology)

      result.value shouldEqual
        UnassignmentRequestValidated(
          UnassignmentRequest(
            submitterMetadata = submitterMetadata(submitter),
            reassigningParticipants = Set(submittingParticipant, participant1),
            contracts = ContractsReassignmentBatch(
              contract,
              sourceValidationPackageId,
              targetValidationPackageId,
              initialReassignmentCounter,
            ),
            sourceSynchronizer = sourceSynchronizer,
            sourceMediator = sourceMediator,
            targetSynchronizer = targetSynchronizer,
            submitterTargetTimestamp = targetTs,
          ),
          Set(submittingParticipant, participant1, participant2),
        )
    }

    "work if topology constraints are satisfied" in {
      val ipsSource = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(adminSubmitter -> Submission, submitter -> Submission),
          participant1 -> Map(submitter -> Confirmation),
          participant2 -> Map(party1 -> Submission),
          participant3 -> Map(party1 -> Submission),
          participant4 -> Map(party1 -> Confirmation),
        )
      )
      val ipsTarget = createTestingTopologySnapshot(
        Map(
          submittingParticipant -> Map(submitter -> Submission),
          participant1 -> Map(submitter -> Observation),
          participant3 -> Map(party1 -> Submission),
          participant4 -> Map(party1 -> Observation),
        )
      )

      val result = mkUnassignmentResult(ipsSource, ipsTarget)

      result.value shouldEqual
        UnassignmentRequestValidated(
          UnassignmentRequest(
            submitterMetadata = submitterMetadata(submitter),
            reassigningParticipants =
              Set(submittingParticipant, participant1, participant3, participant4),
            contracts = ContractsReassignmentBatch(
              contract,
              sourceValidationPackageId,
              targetValidationPackageId,
              initialReassignmentCounter,
            ),
            sourceSynchronizer = sourceSynchronizer,
            sourceMediator = sourceMediator,
            targetSynchronizer = targetSynchronizer,
            submitterTargetTimestamp = targetTs,
          ),
          Set(submittingParticipant, participant1, participant2, participant3, participant4),
        )
    }

    "allow admin parties as stakeholders" in {

      val updatedContract =
        ExampleContractFactory.build(
          signatories = Set(submitter),
          stakeholders = Set(submitter, adminSubmitter, admin1),
        )

      val unassignmentResult =
        mkUnassignmentResultForContract(testingTopology, testingTopology, updatedContract).value

      val expectedUnassignmentResult = UnassignmentRequestValidated(
        UnassignmentRequest(
          submitterMetadata = submitterMetadata(submitter),
          // Because admin1 is a stakeholder, participant1 is reassigning
          reassigningParticipants = Set(submittingParticipant, participant1),
          contracts = ContractsReassignmentBatch(
            updatedContract,
            sourceValidationPackageId,
            targetValidationPackageId,
            initialReassignmentCounter,
          ),
          sourceSynchronizer = sourceSynchronizer,
          sourceMediator = sourceMediator,
          targetSynchronizer = targetSynchronizer,
          submitterTargetTimestamp = targetTs,
        ),
        Set(submittingParticipant, participant1),
      )

      unassignmentResult shouldBe expectedUnassignmentResult
    }
  }

  "prepare submission" should {
    "succeed without errors" in {
      val state = mkState
      val submissionParam =
        UnassignmentProcessingSteps.SubmissionParam(
          submissionInfo = submissionInfo(party1),
          Seq(contractId),
          targetSynchronizer,
          overrideSourceValidationPkgIds = Source(Map.empty),
          overrideTargetValidationPkgIds = Target(Map.empty),
          validatedContractPackageIds = Map.empty,
          accounting = SubmissionAccounting.NoAccount,
          changeIdHash = changeIdHash(party1),
        )

      for {
        _ <- state.contractStore.storeContract(contract)
        _ <- persistentState.activeContractStore
          .markContractsCreated(
            Seq(contractId -> initialReassignmentCounter),
            TimeOfChange(targetTs.unwrap),
          )
          .value
        _ <-
          unassignmentProcessingSteps
            .createSubmission(
              submissionParam,
              sourceMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
            )
            .valueOrFail("prepare submission failed")
      } yield succeed
    }

    def createSubmission(state: SyncEphemeralState): FutureUnlessShutdown[
      (unassignmentProcessingSteps.Submission, unassignmentProcessingSteps.PendingSubmissionData)
    ] = {
      val submissionParam =
        UnassignmentProcessingSteps.SubmissionParam(
          submissionInfo = submissionInfo(party1),
          Seq(contractId),
          targetSynchronizer,
          overrideSourceValidationPkgIds = Source(Map.empty),
          overrideTargetValidationPkgIds = Target(Map.empty),
          validatedContractPackageIds = Map.empty,
          accounting = SubmissionAccounting.NoAccount,
          changeIdHash = changeIdHash(party1),
        )
      for {
        _ <- state.contractStore.storeContract(contract)
        _ <- persistentState.activeContractStore
          .markContractsCreated(
            Seq(contractId -> initialReassignmentCounter),
            TimeOfChange(targetTs.unwrap),
          )
          .value
        created <- unassignmentProcessingSteps
          .createSubmission(
            submissionParam,
            sourceMediator,
            state,
            cryptoSnapshot,
            _ => CantonTimestamp.MaxValue,
          )
          .valueOrFail("prepare submission failed")
      } yield created
    }

    def createTrackedSubmission(
        state: SyncEphemeralState
    ): FutureUnlessShutdown[unassignmentProcessingSteps.ReassignmentsSubmission] =
      createSubmission(state).map(created =>
        inside(created) {
          case (submission: unassignmentProcessingSteps.ReassignmentsSubmission, _) => submission
        }
      )

    def prepareBatch(
        state: SyncEphemeralState,
        submission: unassignmentProcessingSteps.ReassignmentsSubmission,
    ): FutureUnlessShutdown[unassignmentProcessingSteps.PreparedBatch] =
      submission
        .prepareBatch(
          CantonTimestamp.Epoch,
          CantonTimestamp.MaxValue,
          state.sessionKeyStore,
        )
        .valueOrFail("prepare batch failed")

    "record the pending submission at creation if the submission is not tracked" onlyRunLessThan ProtocolVersion.v38 in {
      val state = mkState
      for {
        created <- createSubmission(state)
      } yield inside(created) {
        case (
              submission: unassignmentProcessingSteps.UntrackedReassignmentsSubmission,
              Some(pendingSubmission),
            ) =>
          state.pendingUnassignmentSubmissions.get(submission.pendingSubmissionId) shouldBe Some(
            pendingSubmission
          )
      }
    }

    "record the pending submission once its batch is prepared" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val state = mkState
      for {
        submission <- createTrackedSubmission(state)
        pendingBeforeBatch = state.pendingUnassignmentSubmissions.contains(submission.rootHash)
        _ <- prepareBatch(state, submission)
      } yield {
        pendingBeforeBatch shouldBe false
        state.pendingUnassignmentSubmissions.get(submission.rootHash) shouldBe Some(
          submission.pendingSubmission
        )
      }
    }

    "reject a submission whose send fails with an unsequenced completion" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val state = mkState
      for {
        submission <- createTrackedSubmission(state)
        batch <- prepareBatch(state, submission)
      } yield {
        val rejection = batch
          .submissionErrorTrackingData(
            SequencerRequestError(SendAsyncClientError.RequestFailed("test"))
          )
          .unsequencedRejectionEvent(CantonTimestamp.Epoch, UUID.randomUUID())(
            NamedLoggingContext(loggerFactory, traceContext),
            traceContext,
          )
        rejection.isTransaction shouldBe false
        rejection.completionInfo.commandId shouldBe submissionInfo(party1).commandId
        rejection.reasonTemplate.message should startWith(
          TransactionProcessor.SubmissionErrors.SequencerRequest.id
        )
      }
    }

    "report the cause of a definitive failure in the submission result" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val state = mkState
      for {
        submission <- createTrackedSubmission(state)
        batch <- prepareBatch(state, submission)
      } yield {
        val trackingData = batch.submissionErrorTrackingData(
          SequencerRequestError(SendAsyncClientError.RequestFailed("test"))
        )
        inside(submission.onDefinitiveFailure(Some(trackingData))) {
          case UnassignmentProcessingSteps.UnassignmentSubmissionFailure(Some(cause)) =>
            cause.message should startWith(
              TransactionProcessor.SubmissionErrors.SequencerRequest.id
            )
        }
        submission.onDefinitiveFailure(None) shouldBe UnassignmentProcessingSteps
          .UnassignmentSubmissionFailure(None)
      }
    }

    "reject a submission already in flight with SUBMISSION_ALREADY_IN_FLIGHT" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val state = mkState
      for {
        submission <- createTrackedSubmission(state)
      } yield {
        val inFlight = InFlightSubmission(
          submission.changeIdHash,
          submission.submissionId,
          sourceSynchronizer.unwrap.logical,
          UUID.randomUUID(),
          None,
          UnsequencedSubmission(CantonTimestamp.MaxValue, submission.submissionTimeoutTrackingData),
          traceContext,
        )
        val error = submission.embedInFlightSubmissionTrackerError(
          InFlightSubmissionTracker.SubmissionAlreadyInFlight(inFlight, inFlight)
        )
        inside(error) {
          case alreadyInFlight: ReassignmentSubmissionErrors.SubmissionAlreadyInFlight =>
            alreadyInFlight.code.id shouldBe ConsistencyErrors.SubmissionAlreadyInFlight.id
        }
      }
    }

    "check that the target synchronizer is not equal to the source synchronizer" in {
      val state = mkState
      val contract = ExampleContractFactory.build()
      val submissionParam = UnassignmentProcessingSteps.SubmissionParam(
        submissionInfo = submissionInfo(party1),
        Seq(contract.contractId),
        Target(sourceSynchronizer.unwrap),
        overrideSourceValidationPkgIds = Source(Map.empty),
        overrideTargetValidationPkgIds = Target(Map.empty),
        validatedContractPackageIds = Map.empty,
        accounting = SubmissionAccounting.NoAccount,
        changeIdHash = changeIdHash(party1),
      )

      for {
        _ <- state.contractStore.storeContract(contract).failOnShutdown
        submissionResult <- leftOrFailShutdown(
          unassignmentProcessingSteps.createSubmission(
            submissionParam,
            sourceMediator,
            state,
            cryptoSnapshot,
            _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
          )
        )("prepare submission succeeded unexpectedly")
      } yield {
        submissionResult shouldBe a[TargetSynchronizerIsSourceSynchronizer]
      }
    }

    def checkContractsValidateAgainstValidationPackage(
        invalidPackageId: ReassignmentTag[LfPackageId]
    ): Future[scalatest.Assertion] = {
      val state = mkState
      val submissionParam =
        UnassignmentProcessingSteps.SubmissionParam(
          submissionInfo = submissionInfo(party1),
          Seq(contractId),
          targetSynchronizer,
          overrideSourceValidationPkgIds = invalidPackageId match {
            case Source(rpId) => Source(Map(contractId -> rpId))
            case Target(_) => Source(Map.empty)
          },
          overrideTargetValidationPkgIds = invalidPackageId match {
            case Source(_) => Target(Map.empty)
            case Target(rpId) => Target(Map(contractId -> rpId))
          },
          validatedContractPackageIds = Map.empty,
          accounting = SubmissionAccounting.NoAccount,
          changeIdHash = changeIdHash(party1),
        )

      val contractValidator =
        new TestValidator(Map((contractId, invalidPackageId.unwrap) -> "Invalid, as expected"))

      val unassignmentProcessingSteps =
        createUnassignmentProcessingSteps(contractValidator = contractValidator)

      for {
        _ <- state.contractStore.storeContract(contract)
        _ <- persistentState.activeContractStore
          .markContractsCreated(
            Seq(contractId -> initialReassignmentCounter),
            TimeOfChange(targetTs.unwrap),
          )
          .value
        submissionResult <- leftOrFail(
          unassignmentProcessingSteps
            .createSubmission(
              submissionParam,
              sourceMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue, // max sequencing time is irrelevant for this test
            )
        )("prepare submission succeeded unexpectedly")
      } yield {
        inside(submissionResult) { case SubmissionValidationError(message) =>
          message should include regex s"contract authentication failure.*${contract.contractId.coid}.*${invalidPackageId.unwrap}"
        }
      }
    }

    "check that the contracts validate against the source validation package" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      checkContractsValidateAgainstValidationPackage(
        sourceValidationPackageId
      )
    }

    "check that the contracts validate against the target validation package" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      checkContractsValidateAgainstValidationPackage(
        targetValidationPackageId
      )
    }

    "check that a common validation package is required" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {

      val noPackageContract = ExampleContractFactory.build(
        signatories = Set(submitter),
        stakeholders = Set(submitter, party1),
        packageName = Ref.PackageName.assertFromString("no_common_package"),
      )

      val state = mkState
      val submissionParam =
        UnassignmentProcessingSteps.SubmissionParam(
          submissionInfo = submissionInfo(party1),
          Seq(noPackageContract.contractId),
          targetSynchronizer,
          overrideSourceValidationPkgIds = Source(Map.empty),
          overrideTargetValidationPkgIds = Target(Map.empty),
          validatedContractPackageIds = Map.empty,
          accounting = SubmissionAccounting.NoAccount,
          changeIdHash = changeIdHash(party1),
        )

      for {
        _ <- state.contractStore.storeContract(noPackageContract)
        _ <- persistentState.activeContractStore
          .markContractsCreated(
            Seq(noPackageContract.contractId -> initialReassignmentCounter),
            TimeOfChange(targetTs.unwrap),
          )
          .value
        submissionResult <- leftOrFail(
          unassignmentProcessingSteps
            .createSubmission(
              submissionParam,
              sourceMediator,
              state,
              cryptoSnapshot,
              _ => CantonTimestamp.MaxValue,
            )
        )("prepare submission succeeded unexpectedly")
      } yield {
        inside(submissionResult) { case NoCommonPackage(_, _, _) =>
          succeed
        }
      }
    }

  }

  "receive request" should {
    val unassignmentTree = makeFullUnassignmentTree(unassignmentRequest)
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
          encryptedOutRequest <- encryptUnassignmentTree(
            unassignmentTree,
            RecipientsTest.testInstance,
            sessionKeyStore,
          )
          envelopes =
            NonEmpty(
              Seq,
              OpenEnvelope(encryptedOutRequest, RecipientsTest.testInstance)(testedProtocolVersion),
            )
          decrypted <-
            unassignmentProcessingSteps
              .decryptViews(
                envelopes,
                cryptoSnapshot,
                testedSynchronizerLimits,
                sessionKeyStore,
              )
              .valueOrFailShutdown(
                "decrypt request failed"
              )
          activenessSet =
            unassignmentProcessingSteps
              .computeActivenessSet(
                mkParsedRequest(unassignmentTree, RecipientsTest.testInstance, None)
              )
              .value
        } yield {
          decrypted.decryptionErrors shouldBe Seq.empty
          activenessSet shouldBe mkActivenessSet(deact = Set(contractId), prior = Set(contractId))
        }
      }
    }
  }

  "construct pending data and response" should {

    def constructPendingDataAndResponseWith(
        unassignmentProcessingSteps: UnassignmentProcessingSteps,
        requestTargetTs: Target[CantonTimestamp] = targetTs,
        reassigningParticipants: Set[ParticipantId] = Set(submittingParticipant),
        sourceSnapshot: SynchronizerSnapshotSyncCryptoApi = cryptoSnapshot,
        malformedPayloads: Seq[MalformedPayload] = Seq.empty,
    ) = {
      val state = mkState
      val unassignmentRequest = UnassignmentRequest(
        submitterMetadata = submitterMetadata(party1),
        reassigningParticipants = reassigningParticipants,
        ContractsReassignmentBatch(
          contract,
          sourceValidationPackageId,
          targetValidationPackageId,
          ReassignmentCounter(1),
        ),
        sourceSynchronizer,
        sourceMediator,
        targetSynchronizer,
        requestTargetTs,
      )
      val fullUnassignmentTree = makeFullUnassignmentTree(unassignmentRequest)

      state.contractStore
        .storeContract(contract)
        .failOnShutdown
        .futureValue

      val signature = sourceSnapshot
        .sign(
          fullUnassignmentTree.rootHash.unwrap,
          SigningKeyUsage.ProtocolOnly,
          None, // not needed for unit tests; session signing keys disabled
        )
        .value
        .onShutdown(fail("unexpected shutdown during a test"))
        .futureValue
        .toOption

      unassignmentProcessingSteps
        .constructPendingDataAndResponse(
          mkParsedRequest(
            fullUnassignmentTree,
            Recipients.cc(submittingParticipant),
            signatureO = signature,
            snapshot = sourceSnapshot,
          ).copy(malformedPayloads = malformedPayloads),
          state.reassignmentCache,
          FutureUnlessShutdown.pure(
            mkActivenessResult(
              prior = Map(contract.contractId -> Some(Active(initialReassignmentCounter)))
            )
          ),
          engineController = EngineController(
            submittingParticipant,
            RequestId(CantonTimestamp.Epoch),
            loggerFactory,
          ),
          DummyTickRequest,
          PublishUpdateViaRecordOrderPublisher.noop,
          submissionTopologySnapshotO = None,
        )
        .value
        .onShutdown(fail("unexpected shutdown during a test"))
        .futureValue

    }

    "succeed without errors" in {
      constructPendingDataAndResponseWith(unassignmentProcessingSteps).valueOrFail(
        "construction of pending data and response failed"
      )
      succeed
    }

    "abstain when the contract package is not vetted on the target synchronizer" in {
      val unassignmentProcessingStepsWithoutPackages = {
        val f = createCryptoFactory(packages = Seq.empty)
        val s = createCryptoClient(f).currentSnapshotApproximation.futureValueUS
        val c = createReassignmentCoordination(s)
        createUnassignmentProcessingSteps(c)
      }

      val result = constructPendingDataAndResponseWith(
        unassignmentProcessingStepsWithoutPackages
      ).value

      result.pendingData.unassignmentValidationResult.reassigningParticipantValidationResult.errors.head shouldBe a[
        PackageIdUnknownOrUnvetted
      ]

      val responses =
        result.confirmationResponsesF.value.futureValueUS.value.value._1.responses
      responses should matchPattern { case Seq(ConfirmationResponse(_, _: LocalAbstain, _)) =>
      }
    }

    "reject when a common validation fails" in {
      // package not vetted on target  -> would yield an abstain
      // failing contract authentication -> common reject; the reject must win
      val steps = {
        val f = createCryptoFactory(packages = Seq.empty)
        val s = createCryptoClient(f).currentSnapshotApproximation.futureValueUS
        val c = createReassignmentCoordination(s)
        val failingValidator =
          new TestValidator(Map((contractId, sourceValidationPackageId.unwrap) -> "bad-contract"))
        createUnassignmentProcessingSteps(c, contractValidator = failingValidator)
      }

      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        {
          val responses =
            constructPendingDataAndResponseWith(
              steps
            ).value.confirmationResponsesF.value.futureValueUS.value.value._1.responses
          responses should matchPattern { case Seq(ConfirmationResponse(_, _: LocalReject, _)) =>
          }
        },
        LogEntry.assertLogSeq(
          Seq(
            (
              _.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.ModelConformance),
              "model conformance failure",
            )
          )
        ),
      )
    }

    "abstain when the participant is not reassigning" in {
      val responses =
        constructPendingDataAndResponseWith(
          unassignmentProcessingSteps,
          reassigningParticipants = Set(
            ParticipantId(UniqueIdentifier.tryFromProtoPrimitive("other::participant"))
          ),
        ).value.confirmationResponsesF.value.futureValueUS.value.value._1.responses
      responses should matchPattern { case Seq(ConfirmationResponse(_, _: LocalAbstain, _)) =>
      }
    }

    "reject a malformed payload" in {
      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        {
          val responses = constructPendingDataAndResponseWith(
            unassignmentProcessingSteps,
            malformedPayloads = Seq(IncompleteLightViewTree(ViewPosition.root)),
          ).value.confirmationResponsesF.value.futureValueUS.value.value._1.responses
          responses should matchPattern {
            case Seq(ConfirmationResponse(None, reject: LocalReject, parties))
                if reject.isMalformed && parties.isEmpty =>
          }
        },
        LogEntry.assertLogSeq(
          Seq(
            (
              _.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.Payloads),
              "malformed payload",
            )
          )
        ),
      )
    }

    "validate at the local target timestamp" in {
      // validation uses the local target timestamp and ignores the submitter target timestamp, so it approves.
      val responses =
        constructPendingDataAndResponseWith(
          unassignmentProcessingSteps,
          requestTargetTs = Target(CantonTimestamp.Epoch.plusSeconds(365 * 24 * 3600L)),
        ).value.confirmationResponsesF.value.futureValueUS.value.value._1.responses
      responses should matchPattern { case Seq(ConfirmationResponse(_, _: LocalApprove, _)) =>
      }
    }

  }

  "get commit set and contracts to be stored and event" should {
    val rootHash = TestHash.dummyRootHash
    val reassignmentResult =
      ConfirmationResultMessage.create(
        sourceSynchronizer.unwrap,
        UnassignmentViewType,
        RequestId(CantonTimestamp.Epoch),
        rootHash,
        Verdict.Approve.create(testedProtocolVersion),
        testedProtocolVersion,
      )

    val synchronizerParameters = DynamicSynchronizerParametersWithValidity(
      DynamicSynchronizerParameters.defaultValues(testedProtocolVersion),
      CantonTimestamp.MinValue,
      None,
    )

    val resultTs = CantonTimestamp.Epoch

    val assignmentExclusivity = synchronizerParameters
      .assignmentExclusivityLimitFor(targetTs.unwrap)
      .value

    val fullUnassignmentTree = makeFullUnassignmentTree(unassignmentRequest)

    val unassignmentValidationResult = UnassignmentValidationResult(
      unassignmentData = UnassignmentData(fullUnassignmentTree, CantonTimestamp.Epoch),
      rootHash = fullUnassignmentTree.rootHash,
      isReassigningParticipant = true,
      assignmentExclusivity = Some(Target(assignmentExclusivity)),
      hostedConfirmingParties = Set(party1),
      commonValidationResult = CommonValidationResult(
        activenessResult = mkActivenessResult(
          prior = Map(contract.contractId -> Some(Active(initialReassignmentCounter - 1)))
        ),
        participantSignatureVerificationResult = None,
        contractAuthenticationResultF = EitherT.rightT(()),
        packageVettingResult = None,
        submitterCheckResult = None,
        multiSynchronizerFeatureFlagCheckResult = None,
        replayCheckResult = None,
        storeCheckResult = None,
      ),
      reassigningParticipantValidationResult =
        ReassigningParticipantValidationResult(EitherT.pure(()), errors = Nil),
    )
    val pendingUnassignment = PendingUnassignment(
      freshOwnTimelyTx = true,
      RequestId(CantonTimestamp.Epoch),
      RequestCounter(1),
      SequencerCounter(1),
      unassignmentValidationResult,
      MediatorGroupRecipient(MediatorGroupIndex.zero),
      locallyRejectedF = FutureUnlessShutdown.pure(false),
      abortEngine = _ => (),
      engineAbortStatusF = FutureUnlessShutdown.pure(EngineAbortStatus.notAborted),
      DummyTickRequest,
      PublishUpdateViaRecordOrderPublisher.noop,
      trafficCost = NonNegativeLong.tryCreate(123L),
    )

    "not reject in phase 7 because of a mismatch with the contract store" in {
      val commonValidationResult = unassignmentValidationResult.commonValidationResult.copy(
        storeCheckResult = Some(StoredContractMismatch(ReassignmentRef(contractId), contractId))
      )
      unassignmentProcessingSteps
        .checkPhase7Validations(commonValidationResult)
        .futureValueUS shouldBe None
    }

    "succeed without errors" in {
      for {
        result <- valueOrFail(
          unassignmentProcessingSteps
            .getCommitSetAndContractsToBeStoredAndEventFactory(
              resultTs,
              reassignmentResult.verdict,
              pendingUnassignment,
              None,
              crypto.pureCrypto,
            )
            .failOnShutdown
        )("get commit set and contract to be stored and event")
      } yield {
        result.commitSet.nonEmpty shouldBe true

        val update = result.maybeEvent.value(TestAcsChangeFactory())(Map.empty)
        inside(update) { case reassignment: Update.SequencedReassignmentAccepted =>
          reassignment.reassignmentInfo.unassignmentRecordTime shouldBe reassignment.recordTime
        }
      }
    }

    def automaticAssignmentScheduled(
        pendingSubmissionDataO: Option[Some[PendingReassignmentSubmission]],
        targetConnected: Boolean,
    ): Future[Boolean] = {
      val scheduled = new AtomicBoolean(false)
      lazy val handle: ReassignmentSubmissionHandle = {
        val h = mock[ReassignmentSubmissionHandle]
        when(h.closeContext).thenAnswer {
          scheduled.set(true)
          testCloseContext
        }
        // Extra stubs to minimize flakiness
        val timeTracker = mock[SynchronizerTimeTracker]
        when(timeTracker.awaitTick(any[CantonTimestamp])(anyTraceContext)).thenReturn(None)
        when(h.timeTracker).thenReturn(timeTracker)
        when(
          h.submitAssignments(
            any[ReassignmentSubmissionInfo],
            any[ReassignmentId],
            any[Target[TopologySnapshot]],
            any[SubmissionAccounting],
          )(anyTraceContext)
        ).thenReturn(
          EitherT.leftT[FutureUnlessShutdown, FutureUnlessShutdown[
            AssignmentProcessingSteps.SubmissionResult
          ]](
            SynchronizerNotReady(
              targetSynchronizer.unwrap,
              "test stub",
            ): ReassignmentProcessorError
          )
        )
        h
      }

      val assignmentBySubmission: PhysicalSynchronizerId => Option[ReassignmentSubmissionHandle] =
        if (targetConnected) { _ =>
          Some(handle)
        } else { _ =>
          None
        }
      val steps = createUnassignmentProcessingSteps(
        reassignmentCoordination = createReassignmentCoordination(
          assignmentBySubmission = assignmentBySubmission
        )
      )
      valueOrFail(
        steps
          .getCommitSetAndContractsToBeStoredAndEventFactory(
            resultTs,
            reassignmentResult.verdict,
            pendingUnassignment,
            pendingSubmissionDataO,
            crypto.pureCrypto,
          )
          .failOnShutdown
      )("get commit set and contract to be stored and event").map(_ => scheduled.get())
    }

    "schedule the automatic assignment if the participant did not submit the unassignment and the target synchronizer is connected" in {
      automaticAssignmentScheduled(
        pendingSubmissionDataO = None,
        targetConnected = true,
      ).map(_ shouldBe true)
    }

    "not schedule the automatic assignment if the participant did not submit the unassignment but the target synchronizer is not connected" in {
      automaticAssignmentScheduled(
        pendingSubmissionDataO = None,
        targetConnected = false,
      ).map(_ shouldBe false)
    }

    "not schedule the automatic assignment if the participant submitted the unassignment" in {
      automaticAssignmentScheduled(
        pendingSubmissionDataO = Some(Some(PendingReassignmentSubmission(_ => reassignmentId))),
        targetConnected = true,
      ).map(_ shouldBe false)
    }

    "not schedule the automatic assignment and report it if the target psid is unknown" in {
      val steps = createUnassignmentProcessingSteps(
        reassignmentCoordination = createReassignmentCoordination(
          unknownPsids = Set(targetSynchronizer.unwrap)
        )
      )
      val reassignmentId = pendingUnassignment.unassignmentValidationResult.reassignmentId

      loggerFactory
        .assertLogsSeq(
          SuppressionRule.forLogger[UnassignmentProcessingSteps] &&
            SuppressionRule.Level(Level.INFO)
        )(
          valueOrFail(
            steps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                reassignmentResult.verdict,
                pendingUnassignment,
                None,
                crypto.pureCrypto,
              )
              .failOnShutdown
          )("get commit set and contract to be stored and event"),
          entries =>
            forAtLeast(1, entries) { entry =>
              entry.message should include(
                s"Automatic assignment of $reassignmentId is not triggered"
              )
              entry.message should include(
                s"Unknown synchronizer ${targetSynchronizer.unwrap} when getting static synchronizer parameters"
              )
            },
        )
        .map(_ => succeed)
    }

    "fail with mediator is not active anymore" in {
      for {
        _ <- loggerFactory.assertLoggedWarningsAndErrorsSeq(
          valueOrFail(
            unassignmentProcessingSteps
              .getCommitSetAndContractsToBeStoredAndEventFactory(
                resultTs,
                reassignmentResult.verdict,
                // request used MediatorGroupIndex.zero
                pendingUnassignment.copy(mediator = MediatorGroupRecipient(MediatorGroupIndex.one)),
                None,
                crypto.pureCrypto,
              )
              .failOnShutdown
          )("get commit set and contract to be stored and event"),
          LogEntry.assertLogSeq(
            Seq(
              (
                _.shouldBeCantonErrorCode(LocalRejectError.MalformedRejects.MalformedRequest),
                "mediator is not active anymore",
              )
            )
          ),
        )
      } yield succeed
    }

    val failingActivenessValidation = pendingUnassignment
      .focus(_.unassignmentValidationResult.commonValidationResult.activenessResult)
      .replace(mkActivenessResult(locked = Set(contract.contractId)))

    def getCommitSetAndContractsToBeStoredAndEvent(steps: UnassignmentProcessingSteps): EitherT[
      Future,
      ReassignmentProcessingSteps.ReassignmentProcessorError,
      steps.CommitAndStoreContractsAndPublishEvent,
    ] =
      steps
        .getCommitSetAndContractsToBeStoredAndEventFactory(
          resultTs,
          reassignmentResult.verdict,
          failingActivenessValidation,
          None,
          crypto.pureCrypto,
        )
        .failOnShutdown

    def failedActivenessAlarm(entries: Seq[LogEntry]): Assertion =
      LogEntry.assertLogSeq(
        Seq(
          (
            _.shouldBeCantonError(
              SyncServiceAlarm,
              _ shouldBe s"Unassignment request ${pendingUnassignment.requestId} with failed activeness check is approved.",
            ),
            "failed activeness check",
          )
        )
      )(entries)

    "alarm and crash when the activeness check failed and crashAfterFailedValidation is set" in {
      loggerFactory.assertLoggedWarningsAndErrorsSeq(
        getCommitSetAndContractsToBeStoredAndEvent(
          createUnassignmentProcessingSteps(crashAfterFailedValidation = true)
        ).value.failed.map(_ shouldBe a[RuntimeException]),
        failedActivenessAlarm,
      )
    }

    "alarm but commit when the activeness check failed and crashAfterFailedValidation is not set" in {
      for {
        result <- loggerFactory.assertLoggedWarningsAndErrorsSeq(
          valueOrFail(
            getCommitSetAndContractsToBeStoredAndEvent(
              createUnassignmentProcessingSteps(crashAfterFailedValidation = false)
            )
          )("get commit set and contract to be stored and event"),
          failedActivenessAlarm,
        )
      } yield result.commitSet.nonEmpty shouldBe true
    }

    "don't commit when multi-synchronizer is not enabled" in {
      val failingUnassignmentValidation = pendingUnassignment
        .focus(
          _.unassignmentValidationResult.commonValidationResult.multiSynchronizerFeatureFlagCheckResult
        )
        .replace(
          Some(MultiSynchronizerIsNotEnabled(Set(submittingParticipant), sourceSynchronizer.unwrap))
        )

      for {
        result <- unassignmentProcessingSteps
          .getCommitSetAndContractsToBeStoredAndEventFactory(
            resultTs,
            reassignmentResult.verdict,
            failingUnassignmentValidation,
            None,
            crypto.pureCrypto,
          )
          .failOnShutdown
      } yield result.commitSet.nonEmpty shouldBe false
    }
  }

  "event and submission id for rejected command" should {
    "report the submission id in the completion" in {
      val submissionId = LedgerSubmissionId.assertFromString("rejected-submission-id")
      val ts = CantonTimestamp.Epoch

      val (updateO, _) = unassignmentProcessingSteps.eventAndSubmissionIdForRejectedCommand(
        ts,
        SequencerCounter(0),
        submitterMetadata(party1).copy(submissionId = Some(submissionId)),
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
      unassignmentProcessingSteps
        .eventAndSubmissionIdForRejectedCommand(
          ts,
          SequencerCounter(0),
          submitterMetadata(party1),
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
    val fullUnassignmentTree = makeFullUnassignmentTree(unassignmentRequest)

    "succeed when the signature is correct" in {
      for {
        signature <- cryptoSnapshot
          .sign(
            fullUnassignmentTree.rootHash.unwrap,
            SigningKeyUsage.ProtocolOnly,
            None, // not needed for unit tests; session signing keys disabled
          )
          .failOnShutdown

        parsed = mkParsedRequest(
          fullUnassignmentTree,
          Recipients.cc(submittingParticipant),
          signatureO = Some(signature),
        )

        authenticationError <- EitherT
          .liftF[FutureUnlessShutdown, SyncCryptoError, Option[AuthenticationError]](
            AuthenticationValidator.verifyViewSignature(parsed)
          )
          .failOnShutdown
      } yield authenticationError shouldBe None
    }

    "fail when the signature is missing" in {
      val parsed = mkParsedRequest(
        fullUnassignmentTree,
        Recipients.cc(submittingParticipant),
        signatureO = None,
      )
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
          fullUnassignmentTree,
          Recipients.cc(submittingParticipant),
          signatureO = Some(signature),
        )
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

  def makeFullUnassignmentTree(
      request: UnassignmentRequest,
      uuid: UUID = new UUID(6L, 7L),
  ): FullUnassignmentTree = {
    val seed = seedGenerator.generateSaltSeed()
    request.toFullUnassignmentTree(crypto.pureCrypto, crypto.pureCrypto, seed, uuid)
  }

  def encryptUnassignmentTree(
      tree: FullUnassignmentTree,
      recipients: Recipients,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
  ): Future[EncryptedViewMessage[UnassignmentViewType]] =
    for {
      viewsToKeyMap <- EncryptedViewMessageFactory
        .generateKeysFromRecipients(
          Seq((ViewHashAndRecipients(tree.viewHash, recipients), None, tree.informees.toList)),
          parallel = true,
          crypto.pureCrypto,
          cryptoSnapshot,
          sessionKeyStore,
        )
        .valueOrFailShutdown("cannot generate encryption key for unassignment request")

      submittingParticipantSignature <- cryptoSnapshot
        .sign(
          tree.rootHash.unwrap,
          SigningKeyUsage.ProtocolOnly,
          None, // not needed for unit tests; session signing keys disabled
        )
        .valueOrFailShutdown("cannot sign unassignment request")

      encryptedTree <- EncryptedViewMessageFactory
        .encryptView(UnassignmentViewType)(
          tree,
          viewsToKeyMap.keyAndEncryptedRandomnessByRecipients(recipients),
          submittingParticipantSignature,
          cryptoSnapshot,
          testedProtocolVersion,
        )(
          implicitly[TraceContext],
          executorService,
        )
        .valueOrFailShutdown("failed to encrypt unassignment request")
    } yield encryptedTree

  def makeRootHashMessage(
      request: FullUnassignmentTree
  ): RootHashMessage[SerializedRootHashMessagePayload] =
    RootHashMessage(
      request.rootHash,
      sourceSynchronizer.unwrap,
      UnassignmentViewType,
      testTopologyTimestamp,
      SerializedRootHashMessagePayload.empty,
      testedProtocolVersion,
    )
}
