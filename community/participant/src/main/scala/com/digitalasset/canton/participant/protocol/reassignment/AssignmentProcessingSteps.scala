// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.protocol.reassignment

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.functor.*
import cats.syntax.traverse.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.crypto.signer.SyncCryptoSigner.SigningTimestampOverrides
import com.digitalasset.canton.crypto.{DecryptionError as _, EncryptionError as _, *}
import com.digitalasset.canton.data.*
import com.digitalasset.canton.data.ViewType.AssignmentViewType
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
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.reassignment.AssignmentValidation.*
import com.digitalasset.canton.participant.protocol.reassignment.ReassignmentProcessingSteps.*
import com.digitalasset.canton.participant.protocol.submission.EncryptedViewMessageFactory.ViewHashAndRecipients
import com.digitalasset.canton.participant.protocol.submission.{
  ChangeIdHash,
  EncryptedViewMessageFactory,
  SeedGenerator,
}
import com.digitalasset.canton.participant.protocol.validation.LegacyContractV11StoreCheck
import com.digitalasset.canton.participant.protocol.{EngineController, ProcessingSteps}
import com.digitalasset.canton.participant.store.*
import com.digitalasset.canton.participant.sync.SyncEphemeralState
import com.digitalasset.canton.participant.sync.SyncServiceError.SyncServiceAlarm
import com.digitalasset.canton.platform.apiserver.services.command.SubmissionAccounting
import com.digitalasset.canton.protocol.*
import com.digitalasset.canton.protocol.Phase37Processor.PublishUpdateViaRecordOrderPublisher
import com.digitalasset.canton.protocol.messages.*
import com.digitalasset.canton.protocol.messages.EncryptedViewMessageError.TooManyViews
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.serialization.{DefaultDeserializationError, DeserializationError}
import com.digitalasset.canton.store.{ConfirmationRequestSessionKeyStore, SessionKeyStore}
import com.digitalasset.canton.time.{Clock, SynchronizerTimeTracker}
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.MediatorGroup.MediatorGroupIndex
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.ContractValidator
import com.digitalasset.canton.util.ReassignmentTag.{Source, Target}
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.digitalasset.canton.{LfPartyId, RequestCounter, SequencerCounter, checked}
import com.digitalasset.nonempty.{NonEmpty, NonEmptyUtil}
import com.google.protobuf.ByteString

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

private[reassignment] class AssignmentProcessingSteps(
    val psid: Target[PhysicalSynchronizerId],
    val participantId: ParticipantId,
    reassignmentCoordination: ReassignmentCoordination,
    targetCrypto: SynchronizerCryptoClient,
    seedGenerator: SeedGenerator,
    override protected val contractValidator: ContractValidator,
    legacyContractV11StoreCheck: LegacyContractV11StoreCheck,
    staticSynchronizerParameters: Target[StaticSynchronizerParameters],
    clock: Clock,
    val protocolVersion: Target[ProtocolVersion],
    reassignmentMetrics: ReassignmentMetrics,
    participantNodeParameters: ParticipantNodeParameters,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit val ec: ExecutionContext)
    extends ReassignmentProcessingSteps[
      SubmissionParam,
      SubmissionResult,
      AssignmentViewType,
      PendingAssignment,
    ]
    with NamedLogging {

  import AssignmentProcessingSteps.*

  override def requestKind: String = "Assignment"

  override def submissionDescription(param: SubmissionParam): String =
    s"Submitter ${param.submissionInfo.submitter}, reassignmentId ${param.reassignmentId}"

  override def explicitMediatorGroup(param: SubmissionParam): Option[MediatorGroupIndex] = None

  override type RequestType = ProcessingSteps.RequestType.Assignment
  override val requestType = ProcessingSteps.RequestType.Assignment

  override def reassignmentId(
      fullViewTree: FullAssignmentTree,
      requestTimestamp: CantonTimestamp,
  ): ReassignmentId = fullViewTree.reassignmentId

  override def pendingSubmissions(state: SyncEphemeralState): PendingSubmissions =
    state.pendingAssignmentSubmissions

  private val assignmentValidation = new AssignmentValidation(
    psid,
    staticSynchronizerParameters,
    participantId,
    reassignmentCoordination,
    contractValidator,
    legacyContractV11StoreCheck,
    loggerFactory,
  )

  override def submissionIdOfPendingRequest(pendingData: PendingAssignment): RootHash =
    pendingData.assignmentValidationResult.rootHash

  def buildSubmissionData(
      reassignmentId: ReassignmentId,
      submissionInfo: ReassignmentSubmissionInfo,
      contractsBatch: ContractsReassignmentBatch,
      sourceSynchronizer: Source[OpaquePhysicalSynchronizerId],
      mediator: MediatorGroupRecipient,
      reassigningParticipants: Set[ParticipantId],
      unassignmentTs: CantonTimestamp,
      stakeholders: Stakeholders,
      recentSnapshot: SynchronizerSnapshotSyncCryptoApi,
      sessionKeyStore: SessionKeyStore,
      generateMaxSequencingTime: CantonTimestamp => CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, AssignmentSubmissionData] = {
    val topologySnapshot = Target(recentSnapshot.ipsSnapshot)
    val pureCrypto = recentSnapshot.pureCrypto

    def activeParticipantsOfParty(
        parties: Seq[LfPartyId]
    ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Set[ParticipantId]] = EitherT(
      topologySnapshot.unwrap.activeParticipantsOfParties(parties).map {
        partyToParticipantAttributes =>
          partyToParticipantAttributes.toSeq
            .traverse { case (party, participants) =>
              Either.cond(
                participants.nonEmpty,
                participants,
                NoParticipantForReceivingParty(reassignmentId, party): ReassignmentProcessorError,
              )
            }
            .map(_.toSet.flatten)
      }
    )

    val assignmentUuid = seedGenerator.generateUuid()
    val seed = seedGenerator.generateSaltSeed()

    // For a `ReassignmentsSubmission`, we use `clock.now` + `defaultMaxSequencingTimeOffset`
    // to generate the max sequencing time and determine a valid session signing key to use.
    val now = clock.now
    val maxSequencingTime = generateMaxSequencingTime(now)

    for {
      fullTree <- EitherT.fromEither[FutureUnlessShutdown](
        makeFullAssignmentTree(
          pureCrypto,
          seed,
          reassignmentId,
          submissionInfo.toSubmitterMetadata(maxSequencingTime, protocolVersion.unwrap),
          contractsBatch,
          sourceSynchronizer,
          psid,
          mediator,
          assignmentUuid,
          protocolVersion,
          reassigningParticipants,
          unassignmentTs,
        )
      )

      rootHash = fullTree.rootHash

      signingTimestampOverrides = SigningTimestampOverrides(
        approximateTimestamp = now,
        validityPeriodEnd = Some(maxSequencingTime),
      )

      submittingParticipantSignature <- recentSnapshot
        .sign(
          rootHash.unwrap,
          SigningKeyUsage.ProtocolOnly,
          Some(signingTimestampOverrides),
        )
        .leftMap(ReassignmentSigningError.apply)
      mediatorMessage <- EitherT.fromEither[FutureUnlessShutdown](
        fullTree
          .mediatorMessage(submittingParticipantSignature)
          .leftMap[ReassignmentProcessorError](
            UnsupportedProtocolVersion(fullTree.targetSynchronizer.unwrap, _)
          )
      )
      recipientsSet <- activeParticipantsOfParty(stakeholders.all.toSeq)
      _ <- ReassignmentValidation
        .checkMultiSynchronizerEnabled(
          topologySnapshot.unwrap,
          recipientsSet,
          psid.unwrap,
        )
        .leftMap(_.toSubmissionValidationError)

      contractIds = contractsBatch.contractIds.toSeq
      recipients <- EitherT.fromEither[FutureUnlessShutdown](
        Recipients
          .ofSet(recipientsSet)
          .toRight(NoStakeholders.logAndCreate(contractIds, logger))
      )
      viewsToKeyMap <- EncryptedViewMessageFactory
        .generateKeysFromRecipients(
          Seq(
            (ViewHashAndRecipients(fullTree.viewHash, recipients), None, fullTree.informees.toList)
          ),
          parallel = true,
          pureCrypto,
          recentSnapshot,
          sessionKeyStore.convertStore,
        )
        .leftMap[ReassignmentProcessorError](
          EncryptionError(contractIds, _)
        )

      viewMessage <- EncryptedViewMessageFactory
        .encryptView(AssignmentViewType)(
          fullTree,
          viewsToKeyMap.keyAndEncryptedRandomnessByRecipients(recipients),
          submittingParticipantSignature,
          recentSnapshot,
          protocolVersion.unwrap,
        )
        .leftMap[ReassignmentProcessorError](
          EncryptionError(contractIds, _)
        )

      rootHashMessage =
        RootHashMessage(
          rootHash,
          psid.unwrap,
          ViewType.AssignmentViewType,
          recentSnapshot.ipsSnapshot.timestamp,
          EmptyRootHashMessagePayload,
          protocolVersion.unwrap,
        )
      // Each member gets a message sent to itself and to the mediator
      rootHashRecipients =
        Recipients.recipientGroups(
          checked(
            NonEmptyUtil.fromUnsafe(
              recipientsSet.toSeq.map(participant =>
                NonEmpty(Set, mediator, MemberRecipient(participant))
              )
            )
          )
        )
      messages = Seq[(ProtocolMessage, Recipients)](
        mediatorMessage -> Recipients.cc(mediator),
        viewMessage -> recipients,
        rootHashMessage -> rootHashRecipients,
      )
    } yield AssignmentSubmissionData(
      messages = messages,
      rootHash = rootHash,
      approximateTimestampForSigning = now,
      maxSequencingTime = maxSequencingTime,
    )
  }

  override def createSubmission(
      submissionParam: SubmissionParam,
      mediator: MediatorGroupRecipient,
      ephemeralState: SyncEphemeralState,
      recentSnapshot: SynchronizerSnapshotSyncCryptoApi,
      generateMaxSequencingTime: CantonTimestamp => CantonTimestamp,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    (Submission, PendingSubmissionData),
  ] = {
    val SubmissionParam(
      submissionInfo,
      reassignmentId,
      _,
    ) = submissionParam
    val topologySnapshot = Target(recentSnapshot.ipsSnapshot)
    val submitter = submissionInfo.submitter

    for {
      unassignmentData <- ephemeralState.reassignmentLookup
        .lookup(reassignmentId)
        .leftMap(err => NoReassignmentData(reassignmentId, err))

      sourceSynchronizer = unassignmentData.sourcePsid

      /*
       Because an upgrade of the target synchronizer can happen between unassignment
       and assignment, the comparison needs to be logical.
       */
      _ = if (unassignmentData.targetPsid.map(_.logical) =!= psid.map(_.logical))
        throw new IllegalStateException(
          s"Assignment $reassignmentId: Reassignment data for ${unassignmentData.targetPsid
              .map(_.logical)} found on wrong synchronizer ${psid.map(_.logical)}"
        )

      stakeholders = unassignmentData.stakeholders
      _ <- ReassignmentValidation
        .checkSubmitter(
          ReassignmentRef(reassignmentId),
          topologySnapshot,
          submitter,
          participantId,
          stakeholders = stakeholders.all,
        )
        .leftMap(_.toSubmissionValidationError)

      submissionData <- buildSubmissionData(
        reassignmentId = reassignmentId,
        submissionInfo = submissionInfo,
        contractsBatch = unassignmentData.contractsBatch,
        sourceSynchronizer = sourceSynchronizer,
        mediator = mediator,
        reassigningParticipants = unassignmentData.reassigningParticipants,
        unassignmentTs = unassignmentData.unassignmentTs,
        stakeholders = stakeholders,
        recentSnapshot = recentSnapshot,
        sessionKeyStore = ephemeralState.sessionKeyStore,
        generateMaxSequencingTime = generateMaxSequencingTime,
      )

      submission <- EitherT.fromEither[FutureUnlessShutdown](
        trackedFromReplayProtection(
          ReassignmentsSubmission(
            batch = Batch.of(protocolVersion.unwrap, submissionData.messages*),
            rootHash = submissionData.rootHash,
            reassignmentRef = ReassignmentRef(reassignmentId),
            submissionInfo = submissionInfo,
            pendingSubmissionMap = pendingSubmissions(ephemeralState),
            pendingSubmission = PendingReassignmentSubmission(_ => reassignmentId),
            changeIdHash = ChangeIdHash.assignment(reassignmentId),
            approximateTimestampForSigning = submissionData.approximateTimestampForSigning,
            maxSequencingTime = submissionData.maxSequencingTime,
          )
        )
      )

      _ = reassignmentMetrics.submitted.inc()(
        ReassignmentMetrics
          .assignment(sourceSynchronizer.map(_.logical), psid.map(_.logical))
          .withExtraLabels("origin" -> submissionParam.submissionInfo.origin.label)
      )

    } yield submission
  }

  override def validateSubmittersNotOnboarding(
      submissionParam: SubmissionParam,
      topologySnapshot: TopologySnapshot,
      participantId: ParticipantId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit] = {
    val submitter = submissionParam.submitterLf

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
    AssignmentSubmitted(pendingSubmission.value.reassignmentCompletion.future)

  override protected def submissionFailure(
      cause: Option[com.google.rpc.status.Status]
  ): SubmissionResult = AssignmentSubmissionFailure(cause)

  override protected def submissionUnknown(maxSequencingTime: CantonTimestamp): SubmissionResult =
    AssignmentSubmissionUnknown(maxSequencingTime)

  override protected def decryptTree(
      snapshot: SynchronizerSnapshotSyncCryptoApi,
      sessionKeyStore: ConfirmationRequestSessionKeyStore,
  )(
      envelope: OpenEnvelope[EncryptedViewMessage[AssignmentViewType]]
  )(implicit
      tc: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    EncryptedViewMessageError,
    (WithRecipients[FullAssignmentTree], Option[Signature]),
  ] = {
    val message = envelope.protocolMessage

    def deserializeTree(bytes: ByteString): Either[DeserializationError, FullAssignmentTree] = {
      val targetPVV = protocolVersion.map(ProtocolVersionValidation.PV(_))
      FullAssignmentTree
        .fromByteString(snapshot.pureCrypto, targetPVV)(bytes)
        .leftMap(e => DefaultDeserializationError(e.toString))
    }

    EncryptedViewMessage
      .decryptFor(
        snapshot,
        sessionKeyStore,
        message,
        participantId,
      )(deserializeTree)
      .flatMap { multiView =>
        EitherT.cond(
          multiView.viewTrees.length === 1,
          (
            WithRecipients(multiView.viewTrees.head1, envelope.recipients),
            message.submittingParticipantSignature,
          ),
          TooManyViews(
            s"Exactly 1 view is expected for Assignment, ${multiView.viewTrees.length} given."
          ),
        )
      }
  }

  override def computeActivenessSet(
      parsedRequest: ParsedReassignmentRequest[FullAssignmentTree]
  )(implicit
      traceContext: TraceContext
  ): Either[ReassignmentProcessorError, ActivenessSet] =
    if (Target(parsedRequest.fullViewTree.psid) === psid.map(_.opaque)) {
      val contractIds = parsedRequest.fullViewTree.contracts.contractIds.toSet
      val contractCheck = ActivenessCheck.tryCreate(
        checkFresh = Set.empty,
        checkFree = contractIds,
        checkActive = Set.empty,
        lock = contractIds,
        lockMaybeUnknown = Set.empty,
        needPriorState = Set.empty,
      )
      val activenessSet = ActivenessSet(
        contracts = contractCheck,
        reassignmentIds = Set(parsedRequest.reassignmentId),
      )
      Right(activenessSet)
    } else
      Left(
        UnexpectedSynchronizer(
          parsedRequest.reassignmentId,
          targetSynchronizerId = parsedRequest.fullViewTree.psid,
          receivedOn = psid.unwrap,
        )
      )

  // assigned contracts should always be "known" as assignments include the contracts
  protected override def contractsMaybeUnknown(
      fullView: FullView,
      snapshot: SynchronizerSnapshotSyncCryptoApi,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Boolean] =
    FutureUnlessShutdown.pure(false)

  override def constructPendingDataAndResponse(
      parsedRequest: ParsedRequestType,
      reassignmentLookup: ReassignmentLookup,
      activenessResultFuture: FutureUnlessShutdown[ActivenessResult],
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
    val reassignmentId = parsedRequest.reassignmentId
    val sourceSynchronizer = parsedRequest.fullViewTree.sourceSynchronizer

    reassignmentMetrics.requests.inc()(ReassignmentMetrics.assignmentRequest)
    reassignmentMetrics.batchSize.update(parsedRequest.fullViewTree.contracts.contractIds.size)(
      ReassignmentMetrics.assignmentRequest
    )

    for {
      reassignmentDataE <- EitherT.right[ReassignmentProcessorError](
        reassignmentCoordination
          .waitForStartedUnassignmentToCompletePhase7(
            reassignmentId,
            sourceSynchronizer.map(_.logical),
          )
          .flatMap(_ => reassignmentLookup.lookup(reassignmentId).value)
      )

      assignmentValidationResult <- assignmentValidation
        .perform(
          reassignmentDataE,
          activenessResultFuture,
        )(parsedRequest)

    } yield {
      val confirmationResponseF =
        createConfirmationResponses(
          parsedRequest.requestId,
          parsedRequest.malformedPayloads,
          protocolVersion.unwrap,
          assignmentValidationResult,
        )

      val responseF = confirmationResponseF.map(_.map((_, Recipients.cc(parsedRequest.mediator))))

      // We consider that we rejected if we fail to process or if at least one of the responses is a "reject"
      val locallyRejectedF = responseF.map(
        _.exists { case (confirmation, _) =>
          confirmation.responses.exists(_.localVerdict.isReject)
        }
      )

      val engineAbortStatusF =
        assignmentValidationResult.commonValidationResult.contractAuthenticationResultF.value.map {
          case Left(ReassignmentValidationError.ReinterpretationAborted(_, reason)) =>
            EngineAbortStatus.aborted(reason)
          case _ => EngineAbortStatus.notAborted
        }

      // construct pending data and response
      val entry = PendingAssignment(
        parsedRequest.isFreshOwnTimelyRequest,
        parsedRequest.requestId,
        parsedRequest.rc,
        parsedRequest.sc,
        assignmentValidationResult,
        parsedRequest.mediator,
        locallyRejectedF,
        engineController.abort,
        engineAbortStatusF,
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
            LocalRejectError.TimeRejects.LocalTimeout.Reject()
          ),
        ),
      )
    }
  }

  override def getCommitSetAndContractsToBeStoredAndEventFactory(
      resultTs: CantonTimestamp,
      verdict: Verdict,
      pendingRequestData: PendingAssignment,
      pendingSubmissionDataO: Option[PendingSubmissionData],
      hashOps: HashOps,
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    ReassignmentProcessorError,
    CommitAndStoreContractsAndPublishEvent,
  ] = {
    val PendingAssignment(
      freshOwnTimelyTx,
      requestId,
      _requestCounter,
      _requestSequencerCounter,
      assignmentValidationResult,
      _,
      _locallyRejectedF,
      _engineController,
      _abortedF,
      _decisionTimeTickRequest,
      _publishUpdate,
      trafficCost,
    ) = pendingRequestData

    def rejected(
        errorDetails: ErrorDetails
    ): EitherT[
      FutureUnlessShutdown,
      ReassignmentProcessorError,
      CommitAndStoreContractsAndPublishEvent,
    ] = {
      val commit = for {
        eventO <- createRejectionEvent(RejectionArgs(pendingRequestData, errorDetails))
      } yield CommitAndStoreContractsAndPublishEvent(
        None,
        Seq.empty,
        eventO.map(event => _ => _ => event),
      )
      EitherT.fromEither[FutureUnlessShutdown](commit)
    }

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
        checkPhase7Validations(assignmentValidationResult.commonValidationResult)
      )

      // Additional validation requested during security audit as DIA-003-013.
      // Activeness of the mediator already gets checked in Phase 3,
      // this additional validation covers the case that the mediator gets deactivated between Phase 3 and Phase 7.
      topologySnapshotAtTs <- EitherT(
        targetCrypto.ips.awaitSnapshot(resultTs).map(snapshot => Either.right(Target(snapshot)))
      )

      mediatorCheckResultO <- EitherT.right(
        ReassignmentValidation
          .ensureMediatorActive(
            topologySnapshotAtTs,
            mediator = pendingRequestData.mediator,
            reassignmentId = assignmentValidationResult.reassignmentId,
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

      commitAndStoreContract <- (verdict, rejectionO) match {
        case (_: Verdict.Approve, Some(rejection)) =>
          rejected(ErrorDetails.fromLocalError(rejection))
        case (_: Verdict.Approve, _) =>
          assignmentValidationResult.alarmIfActivenessCheckFailed(
            requestId,
            participantNodeParameters.crashAfterFailedValidation,
          )
          val contractsToBeStored = assignmentValidationResult.contracts.contracts.map(_.contract)

          for {
            storedInReassignmentStore <-
              if (
                assignmentValidationResult.reassigningParticipantValidationResult.isUnassignmentDataNotFound
                && assignmentValidationResult.isReassigningParticipant
              ) {
                EitherT(
                  reassignmentCoordination
                    .addAssignmentData(
                      assignmentValidationResult.reassignmentId,
                      contracts = assignmentValidationResult.contracts,
                      source = assignmentValidationResult.sourcePsid.map(_.logical),
                      target = psid.map(_.logical),
                    )
                    .value
                    .map {
                      case Left(error: UnknownSynchronizer) =>
                        alarmOnUnknownSource(error)
                        Right(false)
                      case outcome => outcome.map(_ => true)
                    }
                )
              } else
                EitherT.pure[FutureUnlessShutdown, ReassignmentProcessorError](
                  assignmentValidationResult.isReassigningParticipant
                )

            _ = if (storedInReassignmentStore) {
              val source = assignmentValidationResult.sourcePsid.map(_.logical)
              val target = psid.map(_.logical)
              reassignmentMetrics.finalized.inc()(ReassignmentMetrics.assignment(source, target))
              val duration = resultTs - assignmentValidationResult.unassignmentTs
              reassignmentMetrics.duration.update(math.max(0L, duration.toMillis))(
                ReassignmentMetrics.synchronizers(source, target)
              )
            }
            update = assignmentValidationResult.createReassignmentAccepted(
              psid.map(_.logical),
              shouldEmitCompletion(assignmentValidationResult.submitterMetadata, freshOwnTimelyTx),
              requestId.unwrap,
              trafficCost,
              storedInReassignmentStore = storedInReassignmentStore,
            )
          } yield CommitAndStoreContractsAndPublishEvent(
            Some(
              FutureUnlessShutdown.pure(
                assignmentValidationResult.commitSet(storedInReassignmentStore)
              )
            ),
            contractsToBeStored,
            Some(update),
          )

        case (reasons: Verdict.ParticipantReject, rejectionO) =>
          val mergedError = mergeRejectionReasons(rejectionO, reasons.keyErrorDetails)
          rejected(mergedError)

        case (rejection: Verdict.MediatorReject, rejectionO) =>
          val mergedError =
            mergeRejectionReasons(rejectionO, rejection.errorDetails)
          rejected(mergedError)
      }
    } yield commitAndStoreContract
  }

  /** An unknown source synchronizer looks like malicious behaviour. */
  private[this] def alarmOnUnknownSource(error: UnknownSynchronizer)(implicit
      traceContext: TraceContext
  ): Unit =
    SyncServiceAlarm.Warn(s"${error.message}. Skipping storing assignment data.").report()

  override def handleTimeout(parsedRequest: ParsedReassignmentRequest[FullView])(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, ReassignmentProcessorError, Unit] = EitherT.pure(())

  override def localRejectFromActivenessCheck(
      requestId: RequestId,
      validationResult: ReassignmentValidationResult,
  ): Option[LocalRejectError] = {
    val activenessResult = validationResult.commonValidationResult.activenessResult
    if (validationResult.activenessResultIsSuccessful) None
    else if (activenessResult.inactiveReassignments.contains(validationResult.reassignmentId))
      Some(
        LocalRejectError.AssignmentRejects.AlreadyCompleted
          .Reject("")
      )
    else if (activenessResult.contracts.notFree.nonEmpty)
      Some(
        LocalRejectError.AssignmentRejects.ActivatesExistingContracts
          .Reject(activenessResult.contracts.notFree.keys.toSeq.map(_.coid))
      )
    else if (activenessResult.contracts.alreadyLocked.nonEmpty)
      Some(
        LocalRejectError.ConsistencyRejections.LockedContracts
          .Reject(activenessResult.contracts.alreadyLocked.toSeq.map(_.coid))
      )
    else
      throw new RuntimeException(
        s"Assignment $requestId: Unexpected activeness result $activenessResult"
      )
  }
}

object AssignmentProcessingSteps {

  final case class AssignmentSubmissionData(
      messages: Seq[(ProtocolMessage, Recipients)],
      rootHash: RootHash,
      approximateTimestampForSigning: CantonTimestamp,
      maxSequencingTime: CantonTimestamp,
  )

  final case class SubmissionParam(
      submissionInfo: ReassignmentSubmissionInfo,
      reassignmentId: ReassignmentId,
      accounting: SubmissionAccounting,
  ) {
    val submitterLf: LfPartyId = submissionInfo.submitter
  }

  sealed trait SubmissionResult extends Product with Serializable
  final case class AssignmentSubmitted(assignmentCompletionF: Future[com.google.rpc.status.Status])
      extends SubmissionResult
  final case class AssignmentSubmissionFailure(cause: Option[com.google.rpc.status.Status])
      extends SubmissionResult
  final case class AssignmentSubmissionUnknown(maxSequencingTime: CantonTimestamp)
      extends SubmissionResult

  final case class PendingAssignment(
      override val freshOwnTimelyTx: Boolean,
      override val requestId: RequestId,
      override val requestCounter: RequestCounter,
      override val requestSequencerCounter: SequencerCounter,
      assignmentValidationResult: AssignmentValidationResult,
      mediator: MediatorGroupRecipient,
      override val locallyRejectedF: FutureUnlessShutdown[Boolean],
      override val abortEngine: String => Unit,
      override val engineAbortStatusF: FutureUnlessShutdown[EngineAbortStatus],
      decisionTimeTickRequest: SynchronizerTimeTracker.TickRequest,
      publishUpdate: PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate],
      trafficCost: NonNegativeLong,
  ) extends PendingReassignment {

    override def rootHashO: Option[RootHash] = Some(assignmentValidationResult.rootHash)

    override def submitterMetadata: ReassignmentSubmitterMetadata =
      assignmentValidationResult.submitterMetadata

    override def cancelDecisionTimeTickRequest(): Unit = decisionTimeTickRequest.cancel()

    override def publishUpdateO
        : Option[PublishUpdateViaRecordOrderPublisher[SequencedEventUpdate]] =
      Some(publishUpdate)
  }

  private[reassignment] def makeFullAssignmentTree(
      pureCrypto: CryptoPureApi,
      seed: SaltSeed,
      reassignmentId: ReassignmentId,
      submitterMetadata: ReassignmentSubmitterMetadata,
      contracts: ContractsReassignmentBatch,
      sourceSynchronizer: Source[OpaquePhysicalSynchronizerId],
      targetSynchronizer: Target[PhysicalSynchronizerId],
      targetMediator: MediatorGroupRecipient,
      assignmentUuid: UUID,
      targetProtocolVersion: Target[ProtocolVersion],
      reassigningParticipants: Set[ParticipantId],
      unassignmentTs: CantonTimestamp,
  ): Either[ReassignmentProcessorError, FullAssignmentTree] = {
    val commonDataSalt = Salt.tryDeriveSalt(seed, 0, pureCrypto)
    val viewSalt = Salt.tryDeriveSalt(seed, 1, pureCrypto)
    val stakeholders = contracts.stakeholders

    val commonData = AssignmentCommonData
      .create(pureCrypto)(
        commonDataSalt,
        sourceSynchronizer,
        targetSynchronizer,
        targetMediator,
        stakeholders = stakeholders,
        uuid = assignmentUuid,
        submitterMetadata,
        reassigningParticipants,
        unassignmentTs,
      )

    for {
      view <- AssignmentView
        .create(pureCrypto)(
          viewSalt,
          reassignmentId,
          contracts,
          targetProtocolVersion,
        )
        .leftMap(reason => InvalidReassignmentView(reason))
      tree = AssignmentViewTree(commonData, view, targetProtocolVersion, pureCrypto)
    } yield FullAssignmentTree(tree)
  }
}
