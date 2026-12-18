// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.syntax.functor.*
import com.digitalasset.canton.*
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.*
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.data.ReassignmentRef.ReassignmentIdRef
import com.digitalasset.canton.data.{
  CantonTimestamp,
  ContractsReassignmentBatch,
  FullAssignmentTree,
  ReassignmentRef,
  ReassignmentSubmitterMetadata,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.participant.protocol.EngineController
import com.digitalasset.canton.participant.protocol.conflictdetection.ConflictDetectionHelpers.mkActivenessResult
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentValidationError.{
  ContractDataMismatch,
  InconsistentReassignmentCounters,
  NonInitiatorSubmitsBeforeExclusivityTimeout,
  TargetTimestampAfterAssignmentRequest,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentDataHelpers.TestValidator
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.ParsedReassignmentRequest
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentValidationError.{
  ContractSerializationVersionNotSupported,
  ContractValidationError,
  MultiSynchronizerIsNotEnabled,
  PackageIdUnknownOrUnvetted,
  ReassigningParticipantsMismatch,
  StoredContractMismatch,
  SubmitterMustBeStakeholder,
}
import com.digitalasset.canton.participant.protocol.submission.SeedGenerator
import com.digitalasset.canton.participant.protocol.submission.TransactionTreeFactory.PackageUnknownTo
import com.digitalasset.canton.participant.protocol.validation.{
  LegacyContractV11StoreCheck,
  LegacyContractV11StoreCheckTest,
}
import com.digitalasset.canton.participant.store.ReassignmentStore.UnknownReassignmentId
import com.digitalasset.canton.participant.store.memory.InMemoryContractStore
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.sequencing.protocol.{
  MediatorGroupRecipient,
  Recipients,
  RecipientsTest,
}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.util.ContractValidator
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.LfSerializationVersionToProtocolVersions.maxSerializationVersionForProtocolVersion
import com.digitalasset.canton.version.ProtocolVersion
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID
import scala.concurrent.Future

final class AssignmentValidationTest
    extends AsyncWordSpec
    with BaseTest
    with ProtocolVersionChecksAsyncWordSpec
    with HasActorSystem
    with HasExecutionContext
    with FailOnShutdown {
  private val sourceSynchronizer = Source(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("synchronizer::source")).toPhysical
  )
  private val sourceMediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(0))
  private val targetSynchronizer = Target(
    SynchronizerId(UniqueIdentifier.tryFromProtoPrimitive("synchronizer::target")).toPhysical
  )
  private val targetMediator = MediatorGroupRecipient(MediatorGroupIndex.tryCreate(0))

  private val signatory: LfPartyId = LfPartyId.assertFromString("signatory::party")
  private val observer: LfPartyId = LfPartyId.assertFromString("observer::party")
  private val alice: LfPartyId = LfPartyId.assertFromString("alice::party")
  private val bob: LfPartyId = LfPartyId.assertFromString("bob::party")

  private val otherParty: LfPartyId = PartyId(
    UniqueIdentifier.tryFromProtoPrimitive("otherParty::party")
  ).toLf

  private val submittingParticipant =
    ParticipantId.tryFromProtoPrimitive("PAR::bothsynchronizers::participant")
  private val observingParticipant =
    ParticipantId.tryFromProtoPrimitive("PAR::bothsynchronizers::observingParticipant")
  private val aliceParticipant =
    ParticipantId.tryFromProtoPrimitive("PAR::bothsynchronizers::aliceParticipant")
  private val bobParticipant =
    ParticipantId.tryFromProtoPrimitive("PAR::bothsynchronizers::bobParticipant")

  private val otherParticipant = ParticipantId(
    UniqueIdentifier.tryFromProtoPrimitive("synchronizer::participant")
  )

  private def submitterInfo(submitter: LfPartyId): ReassignmentSubmitterMetadata =
    ReassignmentSubmitterMetadata(
      submitter,
      submittingParticipant,
      LedgerCommandId.assertFromString("assignment-validation-command-id"),
      submissionId = None,
      LedgerUserId.assertFromString("tests"),
      workflowId = None,
      maxSequencingTime = ReassignmentDataHelpers.maxSequencingTimeFor(testedProtocolVersion),
    )

  private val invalidPackageId = LfPackageId.assertFromString("invalid-package-id")

  private def mkTestingTopology(multiSyncFor: ParticipantId*) = TestingTopology()
    .withSynchronizers(sourceSynchronizer.unwrap)
    .withReversedTopology(
      Map(
        submittingParticipant -> Map(signatory -> ParticipantPermission.Submission),
        observingParticipant -> Map(observer -> ParticipantPermission.Observation),
        aliceParticipant -> Map(alice -> ParticipantPermission.Submission),
        bobParticipant -> Map(bob -> ParticipantPermission.Submission),
      )
    )
    .withPackages(
      Map(
        submittingParticipant -> Seq(
          ExampleTransactionFactory.packageId,
          invalidPackageId,
        ),
        observingParticipant -> Seq(
          ExampleTransactionFactory.packageId,
          invalidPackageId,
        ),
        aliceParticipant -> Seq(ExampleTransactionFactory.packageId),
        bobParticipant -> Seq(ExampleTransactionFactory.packageId),
      )
    )
    // required such that `participant` gets a signing key
    .withSimpleParticipants(submittingParticipant)
    .enableMultiSynchronizer(multiSyncFor*)
    .build(loggerFactory)

  private val identityFactory = mkTestingTopology(submittingParticipant, observingParticipant)

  private lazy val reassigningParticipants = Set(submittingParticipant, observingParticipant)

  private val cryptoSnapshot =
    identityFactory
      .forOwnerAndSynchronizer(submittingParticipant, sourceSynchronizer.unwrap)
      .currentSnapshotApproximation
      .futureValueUS

  private val pureCrypto = new SymbolicPureCrypto

  private val seedGenerator = new SeedGenerator(pureCrypto)

  private def assignmentValidation(
      participantId: ParticipantId = submittingParticipant,
      contractValidator: ContractValidator = ContractValidator.AllowAll,
      legacyContractV11StoreCheck: LegacyContractV11StoreCheck =
        LegacyContractV11StoreCheck.Disabled,
  ) =
    testInstance(
      targetSynchronizer,
      cryptoSnapshot,
      None,
      participantId,
      contractValidator,
      legacyContractV11StoreCheck,
    )

  private val activenessF = FutureUnlessShutdown.pure(mkActivenessResult())

  private val reassignmentId = ReassignmentId.tryCreate("00")

  /** Validates the assignment of a V11 contract that differs from the copy in the contract store.
    *
    * @return
    *   the id of the contract and the validation result
    */
  private def validateV11ContractDifferingFromStore()
      : (LfContractId, AssignmentValidationResult) = {
    val (stored, tampered) = LegacyContractV11StoreCheckTest.contractWithSwappedMaps(
      signatories = Set(signatory),
      stakeholders = Set(signatory, observer),
    )
    val store = new InMemoryContractStore(timeouts, loggerFactory)
    store.storeContract(stored).futureValueUS

    val result = assignmentValidation(
      legacyContractV11StoreCheck = LegacyContractV11StoreCheck.Enabled(store, PositiveInt.one)
    ).perform(
      unassignmentDataE = Left(UnknownReassignmentId(reassignmentId)),
      activenessF = activenessF,
    )(mkParsedRequest(makeFullAssignmentTree(reassignmentId, tampered)))
      .futureValueUS
      .value
    stored.contractId -> result
  }

  val engineController =
    EngineController(submittingParticipant, RequestId(CantonTimestamp.Epoch), loggerFactory)

  private def mkParsedRequest(
      view: FullAssignmentTree,
      recipients: Recipients = RecipientsTest.testInstance,
      cryptoSnapshot: SynchronizerSnapshotSyncCryptoApi = cryptoSnapshot,
      isFreshOwnTimelyRequest: Boolean = true,
  ): ParsedReassignmentRequest[FullAssignmentTree] = {
    val signature = cryptoSnapshot
      .sign(
        view.rootHash.unwrap,
        SigningKeyUsage.ProtocolOnly,
        None, // not needed for unit tests; session signing keys disabled
      )
      .futureValueUS
      .toOption

    ParsedReassignmentRequest(
      RequestCounter(1),
      CantonTimestamp.Epoch.immediateSuccessor,
      SequencerCounter(1),
      view,
      recipients,
      signature,
      None,
      isFreshOwnTimelyRequest = isFreshOwnTimelyRequest,
      areContractsUnknown = false,
      Seq.empty,
      targetMediator,
      cryptoSnapshot,
      cryptoSnapshot.ipsSnapshot.findDynamicSynchronizerParameters().futureValueUS.value,
      view.reassignmentId,
      NonNegativeLong.tryCreate(456),
    )
  }

  "validateAssignmentRequest" should {
    val contract = ExampleContractFactory.build(
      signatories = Set(signatory),
      stakeholders = Set(signatory, observer),
    )

    val reassignmentDataHelpers = ReassignmentDataHelpers(
      contract,
      sourceSynchronizer,
      targetSynchronizer,
      identityFactory,
    )

    val unassignmentRequest =
      reassignmentDataHelpers.unassignmentRequest(
        signatory,
        submittingParticipant,
        sourceMediator,
      )(reassigningParticipants = reassigningParticipants)

    val unassignmentData = reassignmentDataHelpers.unassignmentData(unassignmentRequest)

    val assignmentRequest = makeFullAssignmentTree(
      unassignmentData.reassignmentId,
      contract,
    )

    "succeed without errors in the basic case (no reassignment data) on a non reassigning Participant" in {
      val res = assignmentValidation(otherParticipant)
        .perform(
          unassignmentDataE = Left(UnknownReassignmentId(reassignmentId)),
          activenessF = activenessF,
        )(mkParsedRequest(assignmentRequest))
        .futureValueUS
        .value

      res.isSuccessful.futureValueUS shouldBe true

    }

    "succeed without errors when reassignment data is valid" in {
      def validate(
          participantId: ParticipantId
      ): AssignmentValidationResult =
        assignmentValidation(participantId)
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentRequest))
          .futureValueUS
          .value

      validate(submittingParticipant).isSuccessful.futureValueUS shouldBe true

      validate(otherParticipant).isSuccessful.futureValueUS shouldBe true
    }

    "return the unassignment time declared in the request" in {
      val unassignmentTs = CantonTimestamp.Epoch.minusSeconds(10)
      val unassignmentData =
        reassignmentDataHelpers.unassignmentData(unassignmentRequest, unassignmentTs)
      val assignmentRequest = makeFullAssignmentTree(
        unassignmentData.reassignmentId,
        contract,
        unassignmentTs = unassignmentTs,
      )

      forAll(Seq(submittingParticipant, otherParticipant)) { participantId =>
        val result = assignmentValidation(participantId)
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentRequest))
          .futureValueUS
          .value

        result.isSuccessful.futureValueUS shouldBe true
        result.unassignmentTs shouldBe unassignmentTs
      }
    }

    def validateReplayed(participantId: ParticipantId): AssignmentValidationResult =
      assignmentValidation(participantId)
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(assignmentRequest, isFreshOwnTimelyRequest = false))
        .futureValueUS
        .value

    "report a replay if the request of the submitting participant is not fresh own timely" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val res = validateReplayed(submittingParticipant)

      res.commonValidationResult.replayCheckResult shouldBe defined
      res.isSuccessful.futureValueUS shouldBe false
    }

    "not report a replay if the request of the submitting participant is fresh own timely" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      val res = assignmentValidation(submittingParticipant)
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(assignmentRequest, isFreshOwnTimelyRequest = true))
        .futureValueUS
        .value

      res.commonValidationResult.replayCheckResult shouldBe None
      res.isSuccessful.futureValueUS shouldBe true
    }

    "not report a replay on a participant other than the submitting participant" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
      validateReplayed(otherParticipant).commonValidationResult.replayCheckResult shouldBe None
    }

    "not report a replay before the replay protection for reassignments" onlyRunWhen (testedProtocolVersion < ProtocolVersion.v38) in {
      validateReplayed(
        submittingParticipant
      ).commonValidationResult.replayCheckResult shouldBe None
    }

    "detect a submitter target timestamp that is after the assignment request timestamp" in {
      val futureTargetTimestamp = Target(CantonTimestamp.Epoch.plusSeconds(1))
      val helpers = reassignmentDataHelpers.copy(submitterTargetTimestamp = futureTargetTimestamp)
      val unassignmentDataFuture = helpers.unassignmentData(
        helpers.unassignmentRequest(signatory, submittingParticipant, sourceMediator)(
          reassigningParticipants = reassigningParticipants
        )
      )

      val assignmentTree =
        makeFullAssignmentTree(unassignmentDataFuture.reassignmentId, contract)

      val result = assignmentValidation()
        .perform(
          unassignmentDataE = Right(unassignmentDataFuture),
          activenessF = activenessF,
        )(mkParsedRequest(assignmentTree))
        .value
        .futureValueUS
        .value

      if (testedProtocolVersion == ProtocolVersion.v36) {
        result.isSuccessful.futureValueUS shouldBe false
        result.reassigningParticipantValidationResult.errors should contain(
          TargetTimestampAfterAssignmentRequest(
            unassignmentDataFuture.reassignmentId,
            futureTargetTimestamp.unwrap,
            CantonTimestamp.Epoch.immediateSuccessor,
          )
        )
      } else result.isSuccessful.futureValueUS shouldBe true
    }

    "complain about inconsistent reassignment counters" in {
      val rightCounters = unassignmentData.contractsBatch.contractIdCounters.toMap
      val wrongCounters = rightCounters.view.mapValues(_ + 1).toMap
      val assignmentTreeWrongCounter = makeFullAssignmentTree(
        unassignmentData.reassignmentId,
        contract,
        reassignmentCounter = wrongCounters(contract.contractId),
      )

      val result = assignmentValidation()
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(assignmentTreeWrongCounter))
        .value
        .futureValueUS
        .value

      result.isSuccessful.futureValueUS shouldBe false
      result.reassigningParticipantValidationResult.errors should contain(
        InconsistentReassignmentCounters(
          assignmentTreeWrongCounter.reassignmentId,
          wrongCounters,
          rightCounters,
        )
      )
    }

    "detect inconsistent contract data" in {
      def validate(cid: LfContractId): Either[
        ReassignmentProcessingSteps.ReassignmentProcessorError,
        AssignmentValidationResult,
      ] = {
        val updatedContract = ExampleContractFactory.modify(contract, contractId = Some(cid))

        val assignmentRequest = makeFullAssignmentTree(
          unassignmentData.reassignmentId,
          updatedContract,
        )

        assignmentValidation()
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentRequest))
          .value
          .futureValueUS
      }

      val unauthenticatedContractId = ExampleTransactionFactory
        .authenticatedContractInstance(
          metadata = ContractMetadata
            .tryCreate(
              signatories = Set(signatory),
              stakeholders = Set(signatory, otherParty),
              None,
            )
        )
        .contractId

      validate(contract.contractId).value shouldBe a[AssignmentValidationResult]

      // The data differs from the one stored locally in ReassignmentData
      validate(
        unauthenticatedContractId
      ).value.reassigningParticipantValidationResult.errors.head shouldBe a[
        ContractDataMismatch
      ]
    }

    "detect reassigning participant mismatch" in {
      def validate(reassigningParticipants: Set[ParticipantId]) = {
        val assignmentTree = makeFullAssignmentTree(
          unassignmentData.reassignmentId,
          contract,
          reassigningParticipants = reassigningParticipants,
        )

        assignmentValidation()
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentTree))
          .value
          .futureValueUS
      }

      // Happy path / control
      validate(reassigningParticipants).value.isSuccessful.futureValueUS shouldBe true

      // Additional observing participant
      val additionalObservingParticipant = reassigningParticipants + otherParticipant

      validate(
        additionalObservingParticipant
      ).value.reassigningParticipantValidationResult.errors shouldBe Seq(
        ReassigningParticipantsMismatch(
          ReassignmentRef(unassignmentData.reassignmentId),
          expected = reassigningParticipants,
          declared = additionalObservingParticipant,
        )
      )

      // Additional confirming participant
      val additionalConfirmingParticipant = reassigningParticipants + otherParticipant

      validate(
        additionalConfirmingParticipant
      ).value.reassigningParticipantValidationResult.errors shouldBe Seq(
        ReassigningParticipantsMismatch(
          ReassignmentRef(unassignmentData.reassignmentId),
          expected = reassigningParticipants,
          declared = additionalConfirmingParticipant,
        )
      )

      // Empty reassigning participants means it's not a reassigning participant.
      validate(Set.empty).value.reassigningParticipantValidationResult.errors shouldBe Nil
    }

    "detect non-stakeholder submitter" in {
      def validate(submitter: LfPartyId) = {
        val assignmentRequest = makeFullAssignmentTree(
          unassignmentData.reassignmentId,
          contract,
          submitter = submitter,
        )

        assignmentValidation()
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentRequest))
          .value
          .futureValueUS
      }

      // Happy path / control
      validate(signatory).value.isSuccessful.futureValueUS shouldBe true

      validate(otherParty).value.commonValidationResult.submitterCheckResult shouldBe Some(
        SubmitterMustBeStakeholder(
          ReassignmentIdRef(unassignmentData.reassignmentId),
          submittingParty = otherParty,
          stakeholders = assignmentRequest.stakeholders.all,
        )
      )

      val reassigningParticipantErrors =
        validate(otherParty).value.reassigningParticipantValidationResult.errors
      if (testedProtocolVersion == ProtocolVersion.v36)
        reassigningParticipantErrors.loneElement shouldBe a[
          NonInitiatorSubmitsBeforeExclusivityTimeout
        ]
      else reassigningParticipantErrors shouldBe empty

    }

    "only enforce the assignment exclusivity timeout up to protocol version 36" in {
      def checkExclusivityTimeout(
          protocolVersion: ProtocolVersion,
          submitter: LfPartyId,
          requestTimestamp: CantonTimestamp = CantonTimestamp.Epoch.immediateSuccessor,
      ): Option[ReassignmentValidationError] =
        AssignmentValidation
          .checkExclusivityTimeout(
            TestReassignmentCoordination(
              Set(),
              CantonTimestamp.Epoch,
              Some(cryptoSnapshot),
              Some(None),
              loggerFactory,
            ),
            Target(
              PhysicalSynchronizerId(
                targetSynchronizer.unwrap.logical,
                NonNegativeInt.zero,
                protocolVersion,
              )
            ),
            Target(defaultStaticSynchronizerParameters),
            unassignmentData,
            requestTimestamp = requestTimestamp,
            submitter = submitter,
            unassignmentData.reassignmentId,
          )
          .value
          .futureValueUS
          .value

      checkExclusivityTimeout(ProtocolVersion.v36, observer).value shouldBe a[
        NonInitiatorSubmitsBeforeExclusivityTimeout
      ]
      checkExclusivityTimeout(ProtocolVersion.v36, signatory) shouldBe None
      checkExclusivityTimeout(ProtocolVersion.v37, observer) shouldBe None

      // the target timestamp of the unassignment is not before the assignment request
      checkExclusivityTimeout(
        ProtocolVersion.v36,
        signatory,
        CantonTimestamp.Epoch,
      ).value shouldBe a[
        TargetTimestampAfterAssignmentRequest
      ]
      checkExclusivityTimeout(ProtocolVersion.v37, signatory, CantonTimestamp.Epoch) shouldBe None
    }

    "create a common validation failure if the contract fails to validate against the target package" in {

      val invalidContractReason = "invalid-contract"
      val failingContractValidator =
        new TestValidator(Map((contract.contractId, invalidPackageId) -> invalidContractReason))

      val invalidAssignmentRequest = makeFullAssignmentTree(
        unassignmentData.reassignmentId,
        contract,
        targetValidationPackageId = Some(invalidPackageId),
      )

      val result = assignmentValidation(contractValidator = failingContractValidator)
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(invalidAssignmentRequest))
        .futureValueUS
        .value

      inside(
        result.commonValidationResult.contractAuthenticationResultF.futureValueUS.left.value
      ) { case ContractValidationError(ref, contractId, representativePackageId, reason) =>
        ref shouldBe ReassignmentIdRef(unassignmentData.reassignmentId)
        contractId shouldBe contract.contractId
        representativePackageId shouldBe invalidPackageId
        reason should include(invalidContractReason)
      }
      result.reassigningParticipantValidationResult.contractAuthenticationResultF.futureValueUS.value shouldBe ()
    }

    "create a common validation failure if a V11 contract differs from the stored copy" onlyRunWithOrGreaterThan
      ProtocolVersion.legacyContractV11ReassignmentStoreCheck in {
        val (contractId, result) = loggerFactory.assertLogs(
          validateV11ContractDifferingFromStore(),
          _.shouldBeCantonError(SyncServiceAlarm, _ should startWith("Contract data mismatch")),
        )
        result.commonValidationResult.storeCheckResult.value shouldBe
          StoredContractMismatch(ReassignmentIdRef(reassignmentId), contractId)
        result.isSuccessful.futureValueUS shouldBe false
      }

    "not compare V11 contracts with the stored copy before the protocol version of the check" onlyRunLessThan
      ProtocolVersion.legacyContractV11ReassignmentStoreCheck in {
        // No alarm is expected.
        val (_, result) = loggerFactory.assertLogs(validateV11ContractDifferingFromStore())
        result.commonValidationResult.contractAuthenticationResultF.futureValueUS.value shouldBe ()
      }

    "create a common validation failure if the contract serialization version is not supported by the target synchronizer" onlyRunWhen (
      testedProtocolVersion > ProtocolVersion.v36 && testedProtocolVersion < ProtocolVersion.dev
    ) in {
      val devContract =
        ExampleContractFactory.modify(contract, version = Some(LfSerializationVersion.VDev))

      val devAssignmentRequest = makeFullAssignmentTree(
        unassignmentData.reassignmentId,
        devContract,
      )

      val result = assignmentValidation()
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(devAssignmentRequest))
        .futureValueUS
        .value

      result.commonValidationResult.contractSerializationResult.value shouldBe
        ContractSerializationVersionNotSupported(
          reassignmentRef = ReassignmentRef(unassignmentData.reassignmentId),
          targetSynchronizerId = targetSynchronizer.unwrap,
          maxSynchronizerVersion = maxSerializationVersionForProtocolVersion(testedProtocolVersion),
          contractVersion = LfSerializationVersion.VDev,
        )
      result.isSuccessful.futureValueUS shouldBe false
    }

    "create a common validation failure if the target package is unvetted in the target topology" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {

      val unvettedPackageId = LfPackageId.assertFromString("unvetted-package-id")

      val invalidAssignmentRequest = makeFullAssignmentTree(
        unassignmentData.reassignmentId,
        contract,
        targetValidationPackageId = Some(unvettedPackageId),
      )

      val result = assignmentValidation(submittingParticipant)
        .perform(
          unassignmentDataE = Right(unassignmentData),
          activenessF = activenessF,
        )(mkParsedRequest(invalidAssignmentRequest))
        .futureValueUS
        .value

      val expected = PackageIdUnknownOrUnvetted(
        Set(contract.contractId),
        List(observingParticipant, submittingParticipant).map(
          PackageUnknownTo(unvettedPackageId, _)
        ),
        targetSynchronizer.unwrap,
      )

      result.commonValidationResult.packageVettingResult.value shouldBe expected
    }

    "multi-synchronizer feature flg" should {
      def validateMultiSynchronizerFeatureFlag(
          contract: ContractInstance,
          participants: ParticipantId*
      ) = {
        val identityFactory = mkTestingTopology(participants*)

        val helpers = ReassignmentDataHelpers(
          contract,
          sourceSynchronizer,
          targetSynchronizer,
          identityFactory,
        )

        val unassignmentRequest =
          helpers.unassignmentRequest(
            signatory,
            submittingParticipant,
            sourceMediator,
          )(reassigningParticipants = reassigningParticipants)

        val unassignmentData = helpers.unassignmentData(unassignmentRequest)

        val assignmentRequest = makeFullAssignmentTree(
          unassignmentData.reassignmentId,
          contract,
        )

        val cryptoSnapshot =
          identityFactory
            .forOwnerAndSynchronizer(submittingParticipant, sourceSynchronizer.unwrap)
            .currentSnapshotApproximation
            .futureValueUS

        testInstance(targetSynchronizer, cryptoSnapshot, None, submittingParticipant)
          .perform(
            unassignmentDataE = Right(unassignmentData),
            activenessF = activenessF,
          )(mkParsedRequest(assignmentRequest, cryptoSnapshot = cryptoSnapshot))
          .value
          .futureValueUS
          .value
          .commonValidationResult
          .multiSynchronizerFeatureFlagCheckResult
      }
      "be enabled on all participants hosting a stakeholder" onlyRunWithOrLessThan ProtocolVersion.v36 in {
        val contract = ExampleContractFactory.build(
          signatories = Set(alice),
          stakeholders = Set(alice, bob),
        )

        validateMultiSynchronizerFeatureFlag(contract) shouldBe Some(
          MultiSynchronizerIsNotEnabled(
            Set(aliceParticipant, bobParticipant),
            targetSynchronizer.unwrap,
          )
        )

        validateMultiSynchronizerFeatureFlag(contract, aliceParticipant) shouldBe Some(
          MultiSynchronizerIsNotEnabled(
            Set(bobParticipant),
            targetSynchronizer.unwrap,
          )
        )
        validateMultiSynchronizerFeatureFlag(contract, bobParticipant) shouldBe Some(
          MultiSynchronizerIsNotEnabled(
            Set(aliceParticipant),
            targetSynchronizer.unwrap,
          )
        )
        validateMultiSynchronizerFeatureFlag(
          contract,
          aliceParticipant,
          bobParticipant,
        ) shouldBe None
      }
    }
  }

  private def testInstance(
      synchronizerId: Target[PhysicalSynchronizerId],
      snapshotOverride: SynchronizerSnapshotSyncCryptoApi,
      awaitTimestampOverride: Option[Future[Unit]],
      participantId: ParticipantId,
      contractValidator: ContractValidator = ContractValidator.AllowAll,
      legacyContractV11StoreCheck: LegacyContractV11StoreCheck =
        LegacyContractV11StoreCheck.Disabled,
  ): AssignmentValidation =
    new AssignmentValidation(
      targetPsid = synchronizerId,
      staticSynchronizerParameters = Target(defaultStaticSynchronizerParameters),
      participantId = participantId,
      reassignmentCoordination = TestReassignmentCoordination.apply(
        Set(),
        CantonTimestamp.Epoch,
        Some(snapshotOverride),
        Some(awaitTimestampOverride),
        loggerFactory,
      ),
      loggerFactory = loggerFactory,
      contractValidator = contractValidator,
      legacyContractV11StoreCheck = legacyContractV11StoreCheck,
    )

  private def makeFullAssignmentTree(
      reassignmentId: ReassignmentId,
      contract: ContractInstance,
      submitter: LfPartyId = signatory,
      uuid: UUID = new UUID(4L, 5L),
      targetSynchronizer: Target[PhysicalSynchronizerId] = targetSynchronizer,
      targetMediator: MediatorGroupRecipient = targetMediator,
      reassignmentCounter: ReassignmentCounter = ReassignmentCounter(1),
      reassigningParticipants: Set[ParticipantId] = reassigningParticipants,
      unassignmentTs: CantonTimestamp = CantonTimestamp.Epoch,
      targetValidationPackageId: Option[LfPackageId] = None,
  ): FullAssignmentTree = {
    val seed = seedGenerator.generateSaltSeed()
    valueOrFail(
      AssignmentProcessingSteps.makeFullAssignmentTree(
        pureCrypto,
        seed,
        reassignmentId,
        submitterInfo(submitter),
        ContractsReassignmentBatch(
          contract,
          Source(contract.templateId.packageId),
          Target(targetValidationPackageId.getOrElse(contract.templateId.packageId)),
          reassignmentCounter,
        ),
        sourceSynchronizer.map(_.opaque),
        targetSynchronizer,
        targetMediator,
        uuid,
        Target(testedProtocolVersion),
        reassigningParticipants = reassigningParticipants,
        unassignmentTs = unassignmentTs,
      )
    )("Failed to create FullAssignmentTree")
  }

}
