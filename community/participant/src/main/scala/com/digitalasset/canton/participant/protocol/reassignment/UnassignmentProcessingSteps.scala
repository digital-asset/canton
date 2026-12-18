// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.*
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functor.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{
  HashOps,
  Signature,
  SigningKeyUsage,
  SynchronizerCryptoClient,
  SynchronizerSnapshotSyncCryptoApi,
}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ViewType.UnassignmentViewType
import com.digitalasset.canton.ledger.participant.state.SequencedEventUpdate
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.metrics.ReassignmentMetrics
import com.digitalasset.canton.participant.protocol.EngineController.EngineAbortStatus
import com.digitalasset.canton.participant.protocol.conflictdetection.{
  ActivenessCheck,
  ActivenessResult,
  ActivenessSet,
}
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.UnassignmentProcessorError.{
  TargetSynchronizerIsSourceSynchronizer,
  UnexpectedSynchronizer,
}
import com.digitalasset.canton.participant.protocol.submission.EncryptedViewMessageFactory.ViewHashAndRecipients
import com.digitalasset.canton.participant.protocol.submission.{
  ChangeIdHash,
  EncryptedViewMessageFactory,
  SeedGenerator,
}
import com.digitalasset.canton.participant.protocol.validation.LegacyContractV11StoreCheck
import com.digitalasset.canton.participant.protocol.{EngineController, ProcessingSteps}
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.store.ActiveContractStore.{
  Active,
  Archived,
  Purged,
  ReassignedAway,
}
import com.digitalasset.canton.participant.store.memory.PackageMetadataView
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.platform.apiserver.services.command.SubmissionAccounting
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.protocol.messages.EncryptedViewMessageError.TooManyViews
import com.digitalasset.canton.protocol.messages.Verdict.MediatorReject
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.serialization.{DefaultDeserializationError, DeserializationError}
import com.digitalasset.canton.store.ConfirmationRequestSessionKeyStore
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EitherTUtil.condUnitET
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.util.{ContractValidator, EitherTUtil, MonadUtil, ReassignmentTag}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{LfPackageId, LfPartyId, RequestCounter, SequencerCounter, checked}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.protobuf.ByteString

import scala.concurrent.{ExecutionContext, Future}

final case class UnassignmentSubmissionData(
    messages: Seq[(ProtocolMessage, Recipients)],
    rootHash: RootHash,
    approximateTimestampForSigning: CantonTimestamp,
    maxSequencingTime: CantonTimestamp,
    mkReassignmentId: CantonTimestamp => ReassignmentId,
)

private[reassignment] class UnassignmentProcessingSteps(
    val psid: Source[PhysicalSynchronizerId],
    val participantId: ParticipantId,
    reassignmentCoordination: ReassignmentCoordination,
    sourceCrypto: SynchronizerCryptoClient,
    seedGenerator: SeedGenerator,
    staticSynchronizerParameters: Source[StaticSynchronizerParameters],
    override protected val contractValidator: ContractValidator,
    legacyContractV11StoreCheck: LegacyContractV11StoreCheck,
    clock: Clock,
    val protocolVersion: Source[ProtocolVersion],
    reassignmentMetrics: ReassignmentMetrics,
    participantNodeParameters: ParticipantNodeParameters,
    packageMetadataView: PackageMetadataView,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit val ec: ExecutionContext)
    extends ReassignmentProcessingSteps[
      SubmissionParam,
      SubmissionResult,
      UnassignmentViewType,
      PendingUnassignment,
    ]
    with NamedLogging {

  override type RequestType = ProcessingSteps.RequestType.Unassignment
  override val requestType: RequestType = ProcessingSteps.RequestType.Unassignment

  override def reassignmentId(
      fullViewTree: FullUnassignmentTree,
      requestTimestamp: CantonTimestamp,
  ): ReassignmentId = ReassignmentId(
    fullViewTree.sourceSynchronizer.map(_.logical),
    fullViewTree.targetSynchronizer.map(_.logical),
    requestTimestamp,
    fullViewTree.contracts.contractIdCounters,
  )

  override def pendingSubmissions(state: SyncEphemeralState): PendingSubmissions =
    state.pendingUnassignmentSubmissions

  override def requestKind: String = "Unassignment"

  override def submissionDescription(param: SubmissionParam): String =
    s"Submitter ${param.submittingParty}, contracts ${param.contractIds}, target ${param.targetSynchronizer}"

  override def explicitMediatorGroup(param: SubmissionParam): Option[MediatorGroupIndex] = None

  override def submissionIdOfPendingRequest(pendingData: PendingUnassignment): RootHash =
    pendingData.unassignmentValidationResult.rootHash

  /** Builds the submission data for an unassignment. Does not have any side effects.
    */
  def buildSubmissionData(
      submissionParam: SubmissionParam,
      mediator: MediatorGroupRecipient,
      ephemeralState: SyncEphemeralState,
      sourceRecentSnapshot: SynchronizerSnapshotSyncCryptoApi,
      generateMaxSequencingTime: CantonTimestamp => CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, UnassignmentSubmissionData] = {
    val SubmissionParam(
      submissionInfo,
      contractIds,
      targetSynchronizer,
      overrideSourceValidationPackageIds,
      overrideTargetValidationPackageIds,
      validatedContractPackageIds,
      _,
      _,
    ) = submissionParam
    val pureCrypto = sourceRecentSnapshot.pureCrypto
    def withDetails(message: String) = s"unassign $contractIds to $targetSynchronizer: $message"

    val unassignmentUuid = seedGenerator.generateUuid()
    val seed = seedGenerator.generateSaltSeed()

    val packageMetadata = packageMetadataView.getSnapshot
    val validateUsingCreatingPackage = Seq(
      protocolVersion.unwrap,
      submissionParam.targetSynchronizer.unwrap.protocolVersion,
    ).exists(_ <= ProtocolVersion.v36)

    def chooseValidationPackage[T[X] <: ReassignmentTag[X]](
        contract: ContractInstance,
        overrideValidationPackageIds: T[Map[LfContractId, LfPackageId]],
        snapshot: T[TopologySnapshot],
    ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, LfPackageId] =
      if (validateUsingCreatingPackage) {
        EitherT.pure(contract.templateId.packageId)
      } else {
        ValidationPackage.choose(
          contract,
          overrideValidationPackageIds,
          snapshot,
          packageMetadata,
          validatedContractPackageIds = validatedContractPackageIds,
        )
      }

    // For a `ReassignmentsSubmission`, we use `clock.now` + `defaultMaxSequencingTimeOffset`
    // to generate the max sequencing time and determine a valid session signing key to use.
    val now = clock.now
    val maxSequencingTime = generateMaxSequencingTime(now)

    for {
      _ <- condUnitET[FutureUnlessShutdown](
        targetSynchronizer.unwrap =!= psid.unwrap,
        TargetSynchronizerIsSourceSynchronizer(psid.unwrap, contractIds),
      )

      sourceTopology = Source(sourceRecentSnapshot.ipsSnapshot)
      targetTopology <- reassignmentCoordination
        .getTargetApproximateSnapshot(targetSynchronizer)
      targetTimestamp = targetTopology.map(_.timestamp)
      _ = logger.debug(withDetails(s"Picked target timestamp $targetTimestamp"))

      contractStates <- EitherT(
        ephemeralState.tracker
          .getApproximateStates(contractIds)
          .map(Right(_).withLeft[ReassignmentProcessorError])
      )

      contractCounters <- MonadUtil.sequentialTraverse(contractIds) { contractId =>
        for {
          contract <- ephemeralState.contractLookup
            .lookup(contractId)
            .toRight[ReassignmentProcessorError](
              UnassignmentProcessorError.UnknownContract(contractId)
            )

          reassignmentCounter <- EitherT.fromEither[FutureUnlessShutdown](
            contractStates.get(contractId) match {
              case Some(state) =>
                state.status match {
                  case Active(tc) => Right(tc)
                  case Archived | Purged | _: ReassignedAway =>
                    Left(
                      UnassignmentProcessorError
                        .DeactivatedContract(contractId, status = state.status)
                    )
                }
              case None => Left(UnassignmentProcessorError.UnknownContract(contractId))
            }
          )
          newReassignmentCounter <- EitherT.fromEither[FutureUnlessShutdown](
            reassignmentCounter.increment
              .leftMap(_ =>
                UnassignmentProcessorError.ReassignmentCounterOverflow: ReassignmentProcessorError
              )
          )

          sourceValidationPackageId <- chooseValidationPackage(
            contract,
            overrideSourceValidationPackageIds,
            sourceTopology,
          )

          targetValidationPackageId <- chooseValidationPackage(
            contract,
            overrideTargetValidationPackageIds,
            targetTopology,
          )

        } yield ContractReassignment(
          contract,
          Source(sourceValidationPackageId),
          Target(targetValidationPackageId),
          newReassignmentCounter,
        )
      }
      contracts <- EitherT.fromEither[FutureUnlessShutdown] {
        ContractsReassignmentBatch
          .create(contractCounters)
          .leftMap(e => ContractError(e.toString))
      }

      validated <- UnassignmentRequest
        .validated(
          participantId,
          contracts,
          contractValidator,
          submissionInfo.toSubmitterMetadata(maxSequencingTime, protocolVersion.unwrap),
          psid,
          mediator,
          targetSynchronizer,
          sourceTopology,
          targetTopology,
        )
        .leftMap(_.toSubmissionValidationError)

      fullTree = validated.request.toFullUnassignmentTree(
        pureCrypto,
        pureCrypto,
        seed,
        unassignmentUuid,
      )

      rootHash = fullTree.rootHash

      signingTimestampOverrides = SigningTimestampOverrides(
        approximateTimestamp = now,
        validityPeriodEnd = Some(maxSequencingTime),
      )

      submittingParticipantSignature <- sourceRecentSnapshot
        .sign(
          rootHash.unwrap,
          SigningKeyUsage.ProtocolOnly,
          Some(signingTimestampOverrides),
        )
        .leftMap(ReassignmentSigningError.apply)
      mediatorMessage = fullTree.mediatorMessage(
        submittingParticipantSignature,
        staticSynchronizerParameters.map(_.protocolVersion),
      )
      maybeRecipients = Recipients.ofSet(validated.recipients)
      recipientsT <- EitherT
        .fromOption[FutureUnlessShutdown](
          maybeRecipients,
          NoStakeholders.logAndCreate(
            contracts.contractIds.toSeq,
            logger,
          ): ReassignmentProcessorError,
        )

      viewsToKeyMap <- EncryptedViewMessageFactory
        .generateKeysFromRecipients(
          Seq(
            (
              ViewHashAndRecipients(fullTree.viewHash, recipientsT),
              None,
              fullTree.informees.toList,
            )
          ),
          parallel = true,
          pureCrypto,
          sourceRecentSnapshot,
          ephemeralState.sessionKeyStoreLookup.convertStore,
        )
        .leftMap[ReassignmentProcessorError](EncryptionError(contracts.contractIds.toSeq, _))

      viewMessage <- EncryptedViewMessageFactory
        .encryptView(UnassignmentViewType)(
          fullTree,
          viewsToKeyMap.keyAndEncryptedRandomnessByRecipients(recipientsT),
          submittingParticipantSignature,
          sourceRecentSnapshot,
          protocolVersion.unwrap,
        )
        .leftMap[ReassignmentProcessorError](EncryptionError(contracts.contractIds.toSeq, _))

      rootHashMessage =
        RootHashMessage(
          rootHash,
          psid.unwrap,
          ViewType.UnassignmentViewType,
          sourceRecentSnapshot.ipsSnapshot.timestamp,
          EmptyRootHashMessagePayload,
          protocolVersion.unwrap,
        )
      rootHashRecipients =
        Recipients.recipientGroups(
          checked(
            NonEmptyUtil.fromUnsafe(
              validated.recipients.toSeq.map(participant =>
                NonEmpty(Set, mediator, MemberRecipient(participant))
              )
            )
          )
        )

      // Each member gets a message sent to itself and to the mediator
      messages = Seq[(ProtocolMessage, Recipients)](
        mediatorMessage -> Recipients.cc(mediator),
        viewMessage -> recipientsT,
        rootHashMessage -> rootHashRecipients,
      )
    } yield UnassignmentSubmissionData(
      messages = messages,
      rootHash = rootHash,
      approximateTimestampForSigning = now,
      maxSequencingTime = maxSequencingTime,
      mkReassignmentId = validated.request.mkReassignmentId,
    )
  }

  override def createSubmission(
      submissionParam: SubmissionParam,
      mediator: MediatorGroupRecipient,
      ephemeralState: SyncEphemeralState,
      sourceRecentSnapshot: SynchronizerSnapshotSyncCryptoApi,
      generateMaxSequencingTime: CantonTimestamp => CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    (Submission, PendingSubmissionData),
  ] =
    for {
      submissionData <- buildSubmissionData(
        submissionParam,
        mediator,
        ephemeralState,
        sourceRecentSnapshot,
        generateMaxSequencingTime,
      )

      submission <- EitherT.fromEither[FutureUnlessShutdown](
        trackedFromReplayProtection(
          ReassignmentsSubmission(
            batch = Batch.of(protocolVersion.unwrap, submissionData.messages*),
            rootHash = submissionData.rootHash,
            reassignmentRef = ReassignmentRef(submissionParam.contractIds.toSet),
            submissionInfo = submissionParam.submissionInfo,
            pendingSubmissionMap = pendingSubmissions(ephemeralState),
            pendingSubmission = PendingReassignmentSubmission(submissionData.mkReassignmentId),
            changeIdHash = submissionParam.changeIdHash,
            approximateTimestampForSigning = submissionData.approximateTimestampForSigning,
            maxSequencingTime = submissionData.maxSequencingTime,
          )
        )
      )

      _ = reassignmentMetrics.submitted.inc()(
        ReassignmentMetrics
          .unassignment(
            psid.map(_.logical),
            submissionParam.targetSynchronizer.map(_.logical),
          )
          .withExtraLabels("origin" -> submissionParam.submissionInfo.origin.label)
      )
    } yield submission

  override def validateSubmittersNotOnboarding(
      submissionParam: SubmissionParam,
      topologySnapshot: TopologySnapshot,
      participantId: ParticipantId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit] = {
    val submitter = submissionParam.submittingParty

    EitherT(
      topologySnapshot.hostedOn(Set(submitter), participantId).map { hosted =>
        val isOnboarding = hosted.get(submitter).exists(_.onboarding)

        if (isOnboarding) {
          Left(
            ReassignmentProcessingSteps.ReassignmentSubmissionErrors.PartyCurrentlyOnboarding
              .Reject(submitter)
          )
        } else {
          Right(())
        }
      }
    )
  }

  override def createSubmissionResult(
      deliver: Deliver[Batch[Envelope[?]]],
      pendingSubmission: PendingSubmissionData,
  ): SubmissionResult =
    UnassignmentSubmitted(
      pendingSubmission.value.mkReassignmentId(deliver.timestamp),
      pendingSubmission.value.reassignmentCompletion.future,
    )

  override protected def submissionFailure(
      cause: Option[com.google.rpc.status.Status]
  ): SubmissionResult = UnassignmentSubmissionFailure(cause)

  override protected def submissionUnknown(maxSequencingTime: CantonTimestamp): SubmissionResult =
    UnassignmentSubmissionUnknown(maxSequencingTime)

  override protected def decryptTree(
      sourceSnapshot: SynchronizerSnapshotSyncCryptoApi,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
  )(
      envelope: OpenEnvelope[EncryptedViewMessage[UnassignmentViewType]]
  )(implicit
      tc: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    EncryptedViewMessageError,
    (WithRecipients[FullUnassignmentTree], Option[Signature]),
  ] = {
    val message = envelope.protocolMessage

    def deserializeTree(bytes: ByteString): Either[DeserializationError, FullUnassignmentTree] = {
      val sourcePVV = protocolVersion.map(ProtocolVersionValidation.PV(_))
      FullUnassignmentTree
        .fromByteString(sourceSnapshot.pureCrypto, sourcePVV)(bytes)
        .leftMap(e => DefaultDeserializationError(e.toString))
    }

    EncryptedViewMessage
      .decryptFor(
        sourceSnapshot,
        sessionKeyStore,
        message,
        participantId,
      )(deserializeTree)
      .flatMap { multiView =>
        EitherT.cond[FutureUnlessShutdown](
          multiView.viewTrees.length === 1,
          (
            WithRecipients(multiView.viewTrees.head1, envelope.recipients),
            message.submittingParticipantSignature,
          ),
          TooManyViews(
            s"Exactly 1 view is expected for Unassignment, ${multiView.viewTrees.length} given."
          ),
        )
      }
  }

  override def computeActivenessSet(
      parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree]
  )(implicit
      traceContext: TraceContext
  ): Either[ReassignmentProcessorError, ActivenessSet] =
    if (parsedRequest.fullViewTree.psid === psid.unwrap.opaque) {
      val contractIdS = parsedRequest.fullViewTree.contracts.contractIds.toSet
      // Either check contracts for activeness and lock them normally or lock them knowing the
      // contracts may not be known to the participant (e.g. due to party onboarding).
      val (checkActiveAndLock, lockMaybeUnknown) =
        if (parsedRequest.areContractsUnknown) {
          (Set.empty[LfContractId], contractIdS.forgetNE)
        } else (contractIdS.forgetNE, Set.empty[LfContractId])
      val contractsCheck = ActivenessCheck.tryCreate(
        checkFresh = Set.empty,
        checkFree = Set.empty,
        checkActive = checkActiveAndLock,
        lock = checkActiveAndLock,
        lockMaybeUnknown = lockMaybeUnknown,
        needPriorState = contractIdS,
      )
      val activenessSet = ActivenessSet(
        contracts = contractsCheck,
        reassignmentIds = Set.empty,
      )
      Right(activenessSet)
    } else
      Left(
        UnexpectedSynchronizer(parsedRequest.reassignmentId, psid.unwrap)
      )

  protected override def contractsMaybeUnknown(
      fullView: FullView,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  )(implicit
      traceContext: TraceContext
  ): FutureUnlessShutdown[Boolean] =
    snapshot.ipsSnapshot
      .hostedOn(fullView.contracts.stakeholders.all, participantId)
      // unassigned contracts may not be known if all the hosted stakeholders are onboarding
      .map(hostedStakeholders =>
        hostedStakeholders.nonEmpty && hostedStakeholders.values.forall(_.onboarding)
      )

  override def constructPendingDataAndResponse(
      parsedRequest: ParsedReassignmentRequest[FullUnassignmentTree],
      reassignmentLookup: ReassignmentLookup,
      activenessF: FutureUnlessShutdown[ActivenessResult],
      engineController: EngineController,
      decisionTimeTickRequest: SynchronizerTimeTracker.TickRequest,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      submissionTopologySnapshotO: Option[TopologySnapshot],
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    StorePendingDataAndSendResponseAndCreateTimeout,
  ] = {
    val fullTree: FullUnassignmentTree = parsedRequest.fullViewTree
    val requestCounter = parsedRequest.rc

    reassignmentMetrics.requests.inc()(ReassignmentMetrics.unassignmentRequest)
    reassignmentMetrics.batchSize.update(fullTree.contracts.contractIds.size)(
      ReassignmentMetrics.unassignmentRequest
    )

    reassignmentCoordination.addPendingUnassignment(
      parsedRequest.reassignmentId,
      fullTree.sourceSynchronizer.map(_.logical),
    )

    val unassignmentValidation = new UnassignmentValidation(
      participantId,
      contractValidator,
      legacyContractV11StoreCheck,
      reassignmentCoordination,
      reassignmentMetrics,
    )

    for {
      unassignmentValidationResult <- unassignmentValidation.perform(
        parsedRequest,
        activenessF,
      )
    } yield {
      val confirmationResponseF =
        createConfirmationResponses(
          parsedRequest.requestId,
          parsedRequest.malformedPayloads,
          protocolVersion.unwrap,
          unassignmentValidationResult,
        )
      val responseF =
        confirmationResponseF.map(_.map((_, Recipients.cc(parsedRequest.mediator))))

      // We consider that we rejected if at least one of the responses is a "reject"
      val locallyRejectedF = responseF.map(
        _.exists { case (confirmation, _) =>
          confirmation.responses.exists(_.localVerdict.isReject)
        }
      )

      val engineAbortStatusF =
        unassignmentValidationResult.commonValidationResult.contractAuthenticationResultF.value
          .map {
            case Left(ReassignmentValidationError.ReinterpretationAborted(_, reason)) =>
              EngineAbortStatus.aborted(reason)
            case _ => EngineAbortStatus.notAborted
          }

      val entry = PendingUnassignment(
        parsedRequest.isFreshOwnTimelyRequest,
        parsedRequest.requestId,
        requestCounter,
        parsedRequest.sc,
        unassignmentValidationResult = unassignmentValidationResult,
        parsedRequest.mediator,
        locallyRejectedF,
        engineController.abort,
        engineAbortStatusF = engineAbortStatusF,
        decisionTimeTickRequest,
        publishUpdate,
        parsedRequest.trafficCost,
      )

      StorePendingDataAndSendResponseAndCreateTimeout(
        entry,
        EitherT.right(responseF),
        RejectionArgs(
          entry,
          ErrorDetails.fromLocalError(
            LocalRejectError.TimeRejects.LocalTimeout
              .Reject()
          ),
        ),
      )
    }
  }

  override def getCommitSetAndContractsToBeStoredAndEventFactory(
      resultTs: CantonTimestamp,
      verdict: Verdict,
      pendingRequestData: PendingUnassignment,
      pendingSubmissionDataO: Option[PendingSubmissionData],
      hashOps: HashOps,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    CommitAndStoreContractsAndPublishEvent,
  ] = {
    val PendingUnassignment(
      freshOwnTimelyTx,
      requestId,
      _requestCounter,
      requestSequencerCounter,
      unassignmentValidationResult,
      _mediatorId,
      _locallyRejected,
      _engineController,
      _abortedF,
      _decisionTimeTickRequest,
      _publishUpdate,
      trafficCost,
    ) = pendingRequestData

    val isReassigningParticipant = unassignmentValidationResult.isReassigningParticipant
    def rejected(
        errorDetails: ErrorDetails
    ): EitherT[
      FutureUnlessShutdown,
      ReassignmentProcessorError,
      CommitAndStoreContractsAndPublishEvent,
    ] =
      for {
        eventO <- EitherT.fromEither[FutureUnlessShutdown](
          createRejectionEvent(RejectionArgs(pendingRequestData, errorDetails))
        )
        _ = reassignmentCoordination.completeUnassignment(
          unassignmentValidationResult.reassignmentId,
          unassignmentValidationResult.sourceSynchronizer.map(_.logical),
        )
      } yield CommitAndStoreContractsAndPublishEvent(
        None,
        Seq.empty,
        eventO.map(event => _ => _ => event),
      )

    def mergeRejectionReasons(
        validationError: Option[LocalRejectError],
        errorDetails: ErrorDetails,
    ): ErrorDetails =
      // we reject with the phase 7 rejection, as it is the best information we have
      validationError
        .map(e => ErrorDetails(e.reason(), e.isMalformed))
        .getOrElse(errorDetails)

    for {
      rejectionFromPhase3 <- EitherT.right(
        checkPhase7Validations(unassignmentValidationResult.commonValidationResult)
      )

      // Additional validation requested during security audit as DIA-003-013.
      // Activeness of the mediator already gets checked in Phase 3,
      // this additional validation covers the case that the mediator gets deactivated between Phase 3 and Phase 7.
      topologySnapshotAtTs <- EitherT(
        sourceCrypto.ips.awaitSnapshot(resultTs).map(snapshot => Either.right(Source(snapshot)))
      )

      mediatorCheckResultO <- EitherT.right(
        ReassignmentValidation
          .ensureMediatorActive(
            topologySnapshotAtTs,
            mediator = pendingRequestData.mediator,
            reassignmentId = unassignmentValidationResult.reassignmentId,
          )
          .value
          .map(
            _.swap.toOption.map(error =>
              LocalRejectError.MalformedRejects.MalformedRequest
                .Reject(s"${error.message}. Rolling back.")
            )
          )
      )

      rejectionO = mediatorCheckResultO.orElse(rejectionFromPhase3)

      commit <- (verdict, rejectionO) match {
        case (_: Verdict.Approve, Some(rejection)) =>
          rejected(ErrorDetails.fromLocalError(rejection))

        case (_: Verdict.Approve, _) =>
          unassignmentValidationResult.alarmIfActivenessCheckFailed(
            requestId,
            participantNodeParameters.crashAfterFailedValidation,
          )
          val commitSet = unassignmentValidationResult.commitSet
          val commitSetFO = Some(FutureUnlessShutdown.pure(commitSet))
          val unassignmentData = unassignmentValidationResult.unassignmentData
          for {
            storedInReassignmentStore <-
              if (isReassigningParticipant)
                alarmOnUnknownTarget("storing unassignment data")(
                  reassignmentCoordination.addUnassignmentRequest(unassignmentData)
                )
              else EitherT.pure[FutureUnlessShutdown, ReassignmentProcessorError](false)
            _ = reassignmentCoordination.completeUnassignment(
              unassignmentValidationResult.reassignmentId,
              unassignmentValidationResult.sourceSynchronizer.map(_.logical),
            )
            _ = if (storedInReassignmentStore)
              reassignmentMetrics.finalized.inc()(
                ReassignmentMetrics.unassignment(
                  unassignmentValidationResult.sourceSynchronizer.map(_.logical),
                  unassignmentValidationResult.targetSynchronizer.map(_.logical),
                )
              )

            notInitiator = pendingSubmissionDataO.isEmpty
            _ <-
              if (notInitiator && storedInReassignmentStore)
                EitherT.right[ReassignmentProcessorError](
                  triggerAutomaticAssignment(pendingRequestData).valueOr(error =>
                    logger.info(
                      s"Automatic assignment of ${unassignmentValidationResult.reassignmentId} is not triggered: ${error.message}"
                    )
                  )
                )
              else EitherT.pure[FutureUnlessShutdown, ReassignmentProcessorError](())

            reassignmentAccepted =
              unassignmentValidationResult.createReassignmentAccepted(
                shouldEmitCompletion(
                  unassignmentValidationResult.submitterMetadata,
                  freshOwnTimelyTx,
                ),
                requestId.unwrap,
                trafficCost,
                storedInReassignmentStore = storedInReassignmentStore,
              )
          } yield CommitAndStoreContractsAndPublishEvent(
            commitSetFO,
            Seq.empty,
            Some(reassignmentAccepted),
          )
        case (reasons: Verdict.ParticipantReject, rejectionO) =>
          val errorDetails = mergeRejectionReasons(rejectionO, reasons.keyErrorDetails)
          rejected(errorDetails)

        case (rejection: MediatorReject, rejectionO) =>
          val errorDetails =
            mergeRejectionReasons(rejectionO, rejection.errorDetails)
          rejected(errorDetails)
      }
    } yield commit

  }

  override def handleTimeout(parsedRequest: ParsedReassignmentRequest[FullView])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit] =
    EitherT.rightT(
      reassignmentCoordination.completeUnassignment(
        parsedRequest.reassignmentId,
        parsedRequest.fullViewTree.sourceSynchronizer.map(_.logical),
      )
    )

  private[this] def triggerAutomaticAssignment(
      pendingRequestData: RequestType#PendingRequestData
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit] = {
    val validationResult = pendingRequestData.unassignmentValidationResult
    val reassignmentId = validationResult.reassignmentId
    val declaredTarget = validationResult.targetSynchronizer
    val t0 = validationResult.targetTimestamp

    for {
      targetSynchronizer <- EitherT.fromEither[FutureUnlessShutdown](
        declaredTarget.unwrap
          .parseAsPhysical()
          .map(Target(_))
          .leftMap[ReassignmentProcessorError](
            UnsupportedProtocolVersion(declaredTarget.unwrap, _)
          )
      )
      // Order matters!
      // Look up the static parameters before the close context. An unknown target psid (e.g. one
      // forged by a malicious submitter) has no submission handle either, so checking the close
      // context first would defer it silently to a reconnect that never happens. The lookup
      // instead fails it, and the caller logs that the automatic assignment is not triggered.
      targetStaticSynchronizerParameters <- EitherT.fromEither[FutureUnlessShutdown](
        reassignmentCoordination.getStaticSynchronizerParameter(targetSynchronizer)
      )
      _ <- reassignmentCoordination.targetCloseContext(targetSynchronizer) match {
        case None =>
          logger.debug(
            s"Not triggering automatic assignment of $reassignmentId: " +
              s"not connected to target $targetSynchronizer. " +
              "It will be triggered when the participant connects to the target."
          )
          EitherTUtil.unitUS[ReassignmentProcessorError]
        case Some(targetCloseContext) =>
          AutomaticAssignment
            .perform(
              reassignmentId,
              targetSynchronizer,
              targetStaticSynchronizerParameters,
              reassignmentCoordination,
              validationResult.stakeholders,
              participantId,
              t0,
              pendingRequestData.requestId.unwrap,
              participantNodeParameters.reassignmentsConfig,
              clock,
              targetCloseContext,
            )
      }
    } yield ()
  }

  /** An unknown target synchronizer looks like malicious behaviour: alarm and skip the write rather
    * than fail the request. Returns whether the write happened.
    */
  private[this] def alarmOnUnknownTarget(skipped: String)(
      result: EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit]
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Boolean] = {
    def alarm(error: ReassignmentProcessorError): Either[ReassignmentProcessorError, Boolean] = {
      SyncServiceAlarm.Warn(s"${error.message}. Skipping $skipped.").report()
      Right(false)
    }

    EitherT(result.value.map {
      case Left(error: UnknownSynchronizer) => alarm(error)
      case Left(error: UnknownPhysicalSynchronizer) => alarm(error)
      case outcome => outcome.map(_ => true)
    })
  }

  override def localRejectFromActivenessCheck(
      requestId: RequestId,
      validationResult: ReassignmentValidationResult,
  ): Option[LocalRejectError] = {
    import com.digitalasset.canton.ReassignmentCounter
    val activenessResult = validationResult.commonValidationResult.activenessResult

    def verifyCounter(
        contractId: LfContractId,
        declaredReassignmentCounter: ReassignmentCounter,
    ): Option[String] = {
      val actualStatus = Some(Some(ActiveContractStore.Active(declaredReassignmentCounter - 1)))
      val expectedStatus = activenessResult.contracts.priorStates.get(contractId)
      Option.when(expectedStatus =!= actualStatus)(
        s"Expected: $expectedStatus, actual: $actualStatus"
      )
    }

    val incorrectCounter = validationResult.contracts.contractIdCounters.view
      .map { case (contractId, reassignmentCounter) =>
        (contractId, verifyCounter(contractId, reassignmentCounter))
      }
      .collectFirst { case (contractId, Some(err)) =>
        (contractId, err)
      }

    if (incorrectCounter.isDefined)
      incorrectCounter.map { case (contractId, err) =>
        LocalRejectError.UnassignmentRejects.ActivenessCheckFailed.Reject(
          s"reassignment counter for contract id $contractId is not correct. $err"
        )
      }
    else if (activenessResult.contracts.notActive.nonEmpty) {
      Some(
        LocalRejectError.ConsistencyRejections.InactiveContracts
          .Reject(activenessResult.contracts.notActive.keys.toSeq.map(_.coid))
      )
    } else if (activenessResult.contracts.alreadyLocked.nonEmpty) {
      Some(
        LocalRejectError.ConsistencyRejections.LockedContracts
          .Reject(activenessResult.contracts.alreadyLocked.toSeq.map(_.coid))
      )
    } else if (activenessResult.isSuccessful) None
    else
      throw new RuntimeException(
        s"Unassignment $requestId: Unexpected activeness result $activenessResult"
      )

  }
}

object UnassignmentProcessingSteps {

  final case class SubmissionParam(
      submissionInfo: ReassignmentSubmissionInfo,
      contractIds: Seq[LfContractId],
      targetSynchronizer: Target[PhysicalSynchronizerId],
      overrideSourceValidationPkgIds: Source[Map[LfContractId, LfPackageId]],
      overrideTargetValidationPkgIds: Target[Map[LfContractId, LfPackageId]],
      validatedContractPackageIds: Map[LfContractId, Set[LfPackageId]],
      accounting: SubmissionAccounting,
      changeIdHash: ChangeIdHash,
  ) {
    val submittingParty: LfPartyId = submissionInfo.submitter
  }

  sealed trait SubmissionResult extends Product with Serializable
  final case class UnassignmentSubmitted(
      reassignmentId: ReassignmentId,
      unassignmentCompletionF: Future[com.google.rpc.status.Status],
  ) extends SubmissionResult
  final case class UnassignmentSubmissionFailure(cause: Option[com.google.rpc.status.Status])
      extends SubmissionResult
  final case class UnassignmentSubmissionUnknown(maxSequencingTime: CantonTimestamp)
      extends SubmissionResult

  final case class PendingUnassignment(
      override val freshOwnTimelyTx: Boolean,
      override val requestId: RequestId,
      override val requestCounter: RequestCounter,
      override val requestSequencerCounter: SequencerCounter,
      unassignmentValidationResult: UnassignmentValidationResult,
      override val mediator: MediatorGroupRecipient,
      override val locallyRejectedF: FutureUnlessShutdown[Boolean],
      override val abortEngine: String => Unit,
      override val engineAbortStatusF: FutureUnlessShutdown[EngineAbortStatus],
      decisionTimeTickRequest: SynchronizerTimeTracker.TickRequest,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      trafficCost: NonNegativeLong,
  ) extends PendingReassignment {

    def isReassigningParticipant: Boolean =
      unassignmentValidationResult.isReassigningParticipant

    override def rootHashO: Option[RootHash] = Some(unassignmentValidationResult.rootHash)

    override def submitterMetadata: ReassignmentSubmitterMetadata =
      unassignmentValidationResult.submitterMetadata

    override def cancelDecisionTimeTickRequest(): Unit = decisionTimeTickRequest.cancel()

    override def publishUpdateO
        : Option[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]] =
      Some(publishUpdate)
  }
}
