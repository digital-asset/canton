// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant

import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.config.{GeneratorsConfig, SynchronizerTimeTrackerConfig}
import com.digitalasset.canton.crypto.{Hash, Signature}
import com.digitalasset.canton.data.{CantonTimestamp, Counter, DeduplicationPeriod, GeneratorsData}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.{CompletionInfo, Update}
import com.digitalasset.canton.participant.admin.data.ActiveContract
import com.digitalasset.canton.participant.admin.party.PartyReplicationStatus
import com.digitalasset.canton.participant.admin.party.PartyReplicationStatus.{
  AcsIndexingProgress,
  Disconnected,
  PartyReplicationAuthorization,
  PartyReplicationError,
  PartyReplicationFailed,
  ReplicationParams,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AgreementStatus.{
  Exists,
  NotProposed,
  ProposalSent,
  Proposed,
}
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.{
  AcsReplicationError,
  AcsReplicationParameters,
  AcsReplicationProgress,
  AgreementStatus,
  PersistentProgress,
}
import com.digitalasset.canton.participant.commitment.{
  AcsDigestTrace,
  ReceivedAcsCommitments,
  SingleTrace,
  TraceElement,
  TraceGroup,
}
import com.digitalasset.canton.participant.protocol.party.acsreplication.{
  AcsReplicationSourceParticipantMessage,
  AcsReplicationTargetParticipantMessage,
}
import com.digitalasset.canton.participant.protocol.party.{
  FreezingToOnboardingOperation,
  OnboardingClearanceOperation,
}
import com.digitalasset.canton.participant.protocol.submission.SubmissionTrackingData.{
  CauseWithTemplate,
  RejectionCause,
  TimeoutCause,
}
import com.digitalasset.canton.participant.protocol.submission.{
  ReassignmentSubmissionTrackingData,
  SubmissionTrackingData,
  TransactionSubmissionTrackingData,
}
import com.digitalasset.canton.participant.pruning.{
  CommitmentContractMetadata,
  CommitmentInspectContract,
  ContractArchived,
  ContractAssigned,
  ContractCreated,
  ContractState,
  ContractStateOnSynchronizer,
  ContractUnassigned,
  ContractUnknown,
}
import com.digitalasset.canton.participant.synchronizer.{
  PendingLsuOperation,
  PendingOnboardingTransactions,
  SynchronizerConnectionConfig,
}
import com.digitalasset.canton.protocol.messages.{AcsCommitmentProtocolMessage, GeneratorsMessages}
import com.digitalasset.canton.protocol.{GeneratorsProtocol, LfContractId, ReassignmentId}
import com.digitalasset.canton.sequencing.{GeneratorsSequencing, SequencerConnections}
import com.digitalasset.canton.time.{GeneratorsTime, NonNegativeFiniteDuration}
import com.digitalasset.canton.topology.processing.EffectiveTime
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.{GeneratorsTransaction, ParticipantPermission}
import com.digitalasset.canton.topology.{
  GeneratorsTopology,
  ParticipantId,
  PartyId,
  PhysicalSynchronizerId,
  SequencerId,
  SynchronizerId,
  UniqueIdentifier,
}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  GeneratorsLf,
  LedgerUserId,
  LfPartyId,
  ReassignmentCounter,
  RepairCounter,
  SynchronizerAlias,
}
import com.digitalasset.daml.lf.transaction.CreationTime
import com.google.protobuf.ByteString
import magnolify.scalacheck.auto.*
import org.scalacheck.{Arbitrary, Gen}

final class GeneratorsParticipant(
    generatorsData: GeneratorsData,
    generatorsProtocol: GeneratorsProtocol,
    generatorsTopology: GeneratorsTopology,
    generatorsTransaction: GeneratorsTransaction,
    generatorsSequencing: GeneratorsSequencing,
    generatorsMessages: GeneratorsMessages,
    generatorsLf: GeneratorsLf,
    version: ProtocolVersion,
) {

  import GeneratorsConfig.*
  import GeneratorsTime.*
  import com.digitalasset.canton.Generators.*
  import generatorsTopology.*
  import generatorsData.*
  import generatorsTransaction.*
  import generatorsSequencing.*
  import generatorsMessages.*
  import generatorsLf.*
  import com.digitalasset.canton.ledger.api.GeneratorsApi.*
  import com.digitalasset.canton.GeneratorsLapi.arbCreatedEvent
  import com.digitalasset.canton.crypto.GeneratorsCrypto.*

  implicit val completionInfoArb: Arbitrary[CompletionInfo] = Arbitrary {
    for {
      actAs <- boundedListGen[LfPartyId]
      userId <- Arbitrary.arbitrary[LedgerUserId]
      commandId <- ledgerStringArb.arbitrary
      optDedupPeriod <- Gen.option(Arbitrary.arbitrary[DeduplicationPeriod])
      submissionId <- Gen.option(lfSubmissionIdArb.arbitrary)
      trafficCost <- Arbitrary.arbitrary[NonNegativeLong]
    } yield CompletionInfo(actAs, userId, commandId, optDedupPeriod, submissionId, trafficCost)
  }

  implicit val finalReasonArb: Arbitrary[Update.CommandRejected.FinalReason] =
    Arbitrary(
      for {
        statusCode <- Gen.oneOf(
          com.google.rpc.Code.INVALID_ARGUMENT_VALUE,
          com.google.rpc.Code.CANCELLED_VALUE,
        )
      } yield Update.CommandRejected.FinalReason(com.google.rpc.status.Status(statusCode))
    )

  val causeWithTemplateGen: Gen[CauseWithTemplate] = for {
    template <- Arbitrary.arbitrary[Update.CommandRejected.FinalReason]
  } yield CauseWithTemplate(template)
  val timeoutCauseGen: Gen[TimeoutCause.type] = Gen.const(TimeoutCause)
  implicit val rejectionCauseArb: Arbitrary[RejectionCause] =
    arbitraryForAllSubclasses(classOf[RejectionCause])(
      GeneratorForClass(causeWithTemplateGen, classOf[CauseWithTemplate]),
      GeneratorForClass(timeoutCauseGen, classOf[TimeoutCause.type]),
    )

  val transactionSubmissionTrackingDataGen: Gen[TransactionSubmissionTrackingData] =
    for {
      completionInfo <- Arbitrary.arbitrary[CompletionInfo]
      rejectionCause <- Arbitrary.arbitrary[RejectionCause]
      physicalSynchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      transactionHash <- Gen.option(Arbitrary.arbitrary[Hash])
      maxSequencingTimeO <- Gen.option(Arbitrary.arbitrary[CantonTimestamp])
    } yield TransactionSubmissionTrackingData(
      completionInfo,
      rejectionCause,
      physicalSynchronizerId,
      transactionHash,
      maxSequencingTimeO,
    )(
      SubmissionTrackingData.protocolVersionRepresentativeFor(
        physicalSynchronizerId.protocolVersion
      )
    )

  val reassignmentSubmissionTrackingDataGen: Gen[ReassignmentSubmissionTrackingData] =
    for {
      completionInfo <- Arbitrary.arbitrary[CompletionInfo]
      rejectionCause <- Arbitrary.arbitrary[RejectionCause]
      physicalSynchronizerId <- Arbitrary.arbitrary[PhysicalSynchronizerId]
      maxSequencingTimeO <- Gen.option(Arbitrary.arbitrary[CantonTimestamp])
    } yield ReassignmentSubmissionTrackingData(
      completionInfo,
      rejectionCause,
      physicalSynchronizerId,
      maxSequencingTimeO,
    )(
      SubmissionTrackingData.protocolVersionRepresentativeFor(
        physicalSynchronizerId.protocolVersion
      )
    )

  implicit val submissionTrackingDataArg: Arbitrary[SubmissionTrackingData] =
    arbitraryForAllSubclasses(classOf[SubmissionTrackingData])(
      GeneratorForClass(
        transactionSubmissionTrackingDataGen,
        classOf[TransactionSubmissionTrackingData],
      ),
      GeneratorForClass(
        reassignmentSubmissionTrackingDataGen,
        classOf[ReassignmentSubmissionTrackingData],
      ),
    )

  implicit val reassignmentCounterArb: Arbitrary[ReassignmentCounter] =
    Arbitrary(Gen.chooseNum(0L, Long.MaxValue).map(ReassignmentCounter(_)))

  import com.daml.ledger.api.v2.state_service.ActiveContract as LapiActiveContract
  import com.daml.ledger.api.v2.event.CreatedEvent

  implicit val activeContractArb: Arbitrary[ActiveContract] =
    Arbitrary(
      for {
        synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
        reassignmentCounter <- Arbitrary.arbitrary[ReassignmentCounter]
        createdEventP <- Arbitrary.arbitrary[CreatedEvent]
      } yield {
        val lapiActiveContract = LapiActiveContract(
          Some(createdEventP),
          synchronizerId.toProtoPrimitive,
          reassignmentCounter.unwrap,
          None,
        )
        ActiveContract.create(lapiActiveContract)(version)
      }
    )

  // If this pattern match is not exhaustive anymore, update the message generator below
  {
    ((_: AcsReplicationSourceParticipantMessage.DataOrStatus) match {
      case _: AcsReplicationSourceParticipantMessage.AcsBatch => ()
      case _: AcsReplicationSourceParticipantMessage.EndOfAcs => ()
      case _: AcsReplicationSourceParticipantMessage.Error => ()
    }).discard
  }

  implicit val replicationParamsArb: Arbitrary[ReplicationParams] =
    Arbitrary(
      for {
        requestId <- Arbitrary.arbitrary[Hash]
        partyId <- Arbitrary.arbitrary[PartyId]
        synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
        sourceParticipantId <- Arbitrary.arbitrary[ParticipantId]
        targetParticipantId <- Arbitrary.arbitrary[ParticipantId]
        serial <- Arbitrary.arbitrary[PositiveInt]
        participantPermission <- Arbitrary.arbitrary[ParticipantPermission]
      } yield ReplicationParams(
        requestId,
        partyId,
        synchronizerId,
        sourceParticipantId,
        targetParticipantId,
        serial,
        participantPermission,
      )
    )

  implicit val existingSequencerChannelAgreementArb: Arbitrary[Exists] =
    Arbitrary(
      for {
        damlAgreementContractId <- Arbitrary.arbitrary[LfContractId]
        agreedAt <- Arbitrary.arbitrary[CantonTimestamp]
        sequencerId <- Arbitrary.arbitrary[SequencerId]
      } yield Exists(damlAgreementContractId, agreedAt, sequencerId)
    )

  implicit val sequencerChannelAgreementStatusArb: Arbitrary[AgreementStatus] =
    Arbitrary(
      Gen.oneOf[AgreementStatus](
        Gen.const(NotProposed),
        Gen.const(ProposalSent),
        Arbitrary.arbitrary[LfContractId].map(Proposed(_)),
        existingSequencerChannelAgreementArb.arbitrary,
      )
    )

  implicit val partyReplicationAuthorizationArb: Arbitrary[PartyReplicationAuthorization] =
    Arbitrary(
      for {
        onboardingAt <- Arbitrary.arbitrary[CantonTimestamp]
        fullyOnboarded <- Arbitrary.arbitrary[Boolean]
      } yield PartyReplicationAuthorization(EffectiveTime(onboardingAt), fullyOnboarded)
    )

  implicit val repairCounterArb: Arbitrary[RepairCounter] =
    Arbitrary(Gen.chooseNum(0L, Long.MaxValue).map(RepairCounter(_)))

  implicit val acsReplicationProgressArb: Arbitrary[AcsReplicationProgress] =
    Arbitrary(
      for {
        replicatedContractCount <- Arbitrary.arbitrary[NonNegativeLong]
        nextPersistenceCounter <- Arbitrary.arbitrary[RepairCounter]
        acsHashO <- Arbitrary.arbitrary[Option[ByteString]]
        fullyReplicatedAcs <- Arbitrary.arbitrary[Boolean]
      } yield {
        // Alternative AcsReplicationProgressRuntime is not serializable (due to processor field)
        PersistentProgress(
          replicatedContractCount,
          nextPersistenceCounter,
          acsHashO,
          fullyReplicatedAcs,
        )
      }
    )

  implicit val acsIndexingProgressArb: Arbitrary[AcsIndexingProgress] =
    Arbitrary(
      for {
        indexedContractActivationChangeCount <- Arbitrary.arbitrary[NonNegativeLong]
        nextIndexingCounter <- Arbitrary.arbitrary[NonNegativeLong]
        indexingAlmostDoneWatermarkO <- Gen.option(Arbitrary.arbitrary[NonNegativeLong])
      } yield AcsIndexingProgress(
        indexedContractActivationChangeCount,
        nextIndexingCounter,
        indexingAlmostDoneWatermarkO,
      )
    )

  implicit val partyReplicationErrorArb: Arbitrary[PartyReplicationError] =
    Arbitrary(
      for {
        message <- Arbitrary.arbitrary[String]
        error <- Gen
          .oneOf[PartyReplicationError](Disconnected(message), PartyReplicationFailed(message))
      } yield error
    )

  implicit val acsReplicationParameters: Arbitrary[AcsReplicationParameters] =
    Arbitrary(
      for {
        requestId <- Arbitrary.arbitrary[Hash]
        partyId <- Arbitrary.arbitrary[PartyId]
        synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
        sourceParticipantId <- Arbitrary.arbitrary[ParticipantId]
        targetParticipantId <- Arbitrary.arbitrary[ParticipantId]
        timestamp <- Arbitrary.arbitrary[CantonTimestamp]
        acsReplicationDestination = AcsReplicationDestination.Persistence
      } yield AcsReplicationParameters(
        requestId,
        partyId,
        synchronizerId,
        sourceParticipantId,
        targetParticipantId,
        timestamp,
        acsReplicationDestination,
      )
    )

  implicit val acsReplicationStatusArb: Arbitrary[AcsReplicationStatus] =
    Arbitrary(
      for {
        params <- Arbitrary.arbitrary[AcsReplicationParameters]
        agreement <- Arbitrary.arbitrary[AgreementStatus]
        authorizationO <- Gen.option(
          Arbitrary.arbitrary[AcsReplicationStatus.PartyToParticipantTopologyTransaction]
        )
        replicationO <- Gen.option(Arbitrary.arbitrary[AcsReplicationProgress])
        hasCompleted <- Arbitrary.arbitrary[Boolean]
        errorO <- Gen.option(Arbitrary.arbitrary[AcsReplicationError])
      } yield AcsReplicationStatus.apply(
        params,
        version,
        agreement,
        authorizationO,
        replicationO,
        hasCompleted,
        errorO,
      )
    )

  implicit val replicationModeArb: Arbitrary[PartyReplicationStatus.ReplicationMode] =
    Arbitrary(
      Gen.oneOf[PartyReplicationStatus.ReplicationMode](
        PartyReplicationStatus.ReplicationMode.File,
        PartyReplicationStatus.ReplicationMode.SequencerChannel,
      )
    )

  implicit val partyReplicationStatusArb: Arbitrary[PartyReplicationStatus] =
    Arbitrary(
      for {
        params <- Arbitrary.arbitrary[ReplicationParams]
        authorizationO <- Gen.option(Arbitrary.arbitrary[PartyReplicationAuthorization])
        replicationO <- Gen.option(Arbitrary.arbitrary[AcsReplicationProgress])
        acsReplicationO <- Gen.option(Arbitrary.arbitrary[AcsReplicationStatus])
        indexingO <- Gen.option(Arbitrary.arbitrary[AcsIndexingProgress])
        hasCompleted <- Arbitrary.arbitrary[Boolean]
        errorO <- Gen.option(Arbitrary.arbitrary[PartyReplicationError])
        replicationMode <- Arbitrary.arbitrary[PartyReplicationStatus.ReplicationMode]
      } yield PartyReplicationStatus.apply(
        params,
        version,
        authorizationO,
        authorizationO.flatMap(_ => replicationO),
        acsReplicationO,
        // Can only have indexing status if we have authorization and replication status
        authorizationO.flatMap(_ => replicationO).flatMap(_ => indexingO),
        hasCompleted,
        errorO,
        replicationMode,
      )
    )

  implicit val acsReplicationAcsBatchArb
      : Arbitrary[AcsReplicationSourceParticipantMessage.AcsBatch] =
    Arbitrary(
      for {
        acsBatch <- nonEmptyListGen[ActiveContract]
      } yield AcsReplicationSourceParticipantMessage.AcsBatch(
        acsBatch
      )
    )

  implicit val acsReplicationGetAcsArgumentsArb
      : Arbitrary[AcsReplicationSourceParticipantMessage.GetAcsArguments] =
    Arbitrary(
      for {
        partyId <- Arbitrary.arbitrary[PartyId]
        synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
        asOf <- Arbitrary.arbitrary[CantonTimestamp]
        excludedStakeholders <- boundedListGen[PartyId]
      } yield AcsReplicationSourceParticipantMessage.GetAcsArguments(
        partyId,
        synchronizerId,
        asOf,
        excludedStakeholders.toSet,
      )
    )

  implicit val acsReplicationAcsDigestArb
      : Arbitrary[AcsReplicationSourceParticipantMessage.AcsDigest] =
    Arbitrary(
      for {
        acsHash <- Arbitrary.arbitrary[ByteString]
        getAcsArgs <- Arbitrary.arbitrary[AcsReplicationSourceParticipantMessage.GetAcsArguments]
        sourceParticipantUid <- Arbitrary.arbitrary[UniqueIdentifier]
        agreedAt <- Arbitrary.arbitrary[CantonTimestamp]
      } yield AcsReplicationSourceParticipantMessage.AcsDigest(
        acsHash,
        getAcsArgs,
        sourceParticipantUid,
        agreedAt,
        version,
      )
    )

  implicit val acsReplicationEndOfAcsArb
      : Arbitrary[AcsReplicationSourceParticipantMessage.EndOfAcs] =
    Arbitrary(
      for {
        acsDigest <- Arbitrary.arbitrary[AcsReplicationSourceParticipantMessage.AcsDigest]
        acsDigestByteString = acsDigest.toByteString
        signature <- Arbitrary.arbitrary[Signature]
      } yield AcsReplicationSourceParticipantMessage.EndOfAcs(
        acsDigest,
        acsDigestByteString,
        signature,
      )
    )

  implicit val acsReplicationSourceParticipantMessageArb
      : Arbitrary[AcsReplicationSourceParticipantMessage] =
    Arbitrary(
      for {
        message <- Gen
          .oneOf[AcsReplicationSourceParticipantMessage.DataOrStatus](
            Arbitrary.arbitrary[AcsReplicationSourceParticipantMessage.AcsBatch],
            Arbitrary.arbitrary[AcsReplicationSourceParticipantMessage.EndOfAcs],
            Gen.alphaNumStr
              .map(reason => AcsReplicationSourceParticipantMessage.Error(s"error $reason")),
          )
      } yield AcsReplicationSourceParticipantMessage.apply(
        message,
        version,
      )
    )

  // If this pattern match is not exhaustive anymore, update the instruction generator below
  {
    ((_: AcsReplicationTargetParticipantMessage.Instruction) match {
      case _: AcsReplicationTargetParticipantMessage.Initialize => ()
      case _: AcsReplicationTargetParticipantMessage.SendAcsUpTo => ()
      case _: AcsReplicationTargetParticipantMessage.Cancel => ()
    }).discard
  }

  implicit val acsReplicationTargetParticipantMessageArb
      : Arbitrary[AcsReplicationTargetParticipantMessage] = Arbitrary(
    for {
      contractOrdinal <- nonNegativeLongArb.arbitrary
      reason <- Gen.alphaNumStr
      instruction <- Gen
        .oneOf[AcsReplicationTargetParticipantMessage.Instruction](
          AcsReplicationTargetParticipantMessage.Initialize(contractOrdinal),
          AcsReplicationTargetParticipantMessage.SendAcsUpTo(contractOrdinal),
          AcsReplicationTargetParticipantMessage.Cancel(reason),
        )
    } yield AcsReplicationTargetParticipantMessage.apply(instruction, version)
  )

  implicit val singleTraceArb: Arbitrary[SingleTrace] = Arbitrary(
    for {
      contractId <- Arbitrary.arbitrary[LfContractId]
      reassignmentCounter <- Arbitrary.arbitrary[ReassignmentCounter]
      isActivation <- Arbitrary.arbitrary[Boolean]
      partyId1 <- Arbitrary.arbitrary[LfPartyId]
      partyId2 <- Arbitrary.arbitrary[LfPartyId]
    } yield SingleTrace(
      contractId = contractId,
      reassignmentCounter = reassignmentCounter,
      partyId1 = partyId1,
      partyId2 = partyId2,
      isActivation = isActivation,
    )
  )

  implicit val traceGroupArb: Arbitrary[TraceGroup] = Arbitrary(
    for {
      description <- Gen.stringOfN(20, Gen.alphaNumChar)
      traces <- nonEmptyListGen[SingleTrace]
      addedToHash <- Arbitrary.arbitrary[Boolean]
    } yield TraceGroup(description = description, traces = traces, addedToHash = addedToHash)
  )

  implicit val traceElementArb: Arbitrary[TraceElement] =
    arbitraryForAllSubclasses(classOf[TraceElement])(
      GeneratorForClass(singleTraceArb.arbitrary, classOf[SingleTrace]),
      GeneratorForClass(traceGroupArb.arbitrary, classOf[TraceGroup]),
    )

  implicit val acsDigestTraceArb: Arbitrary[AcsDigestTrace] = Arbitrary(
    for {
      traces <- nonEmptyListGen[TraceElement]
    } yield AcsDigestTrace(traces)
  )

  implicit val commitmentContractMetadataArb: Arbitrary[CommitmentContractMetadata] = Arbitrary(
    for {
      cid <- Arbitrary.arbitrary[LfContractId]
      reassignmentCounter <- Gen.long
    } yield CommitmentContractMetadata(
      cid = cid,
      reassignmentCounter = Counter(reassignmentCounter),
    )
  )

  implicit val contractCreatedArb: Arbitrary[ContractCreated] = genArbitrary
  implicit val contractUnknownArb: Arbitrary[ContractUnknown] = genArbitrary
  implicit val contractArchivedArb: Arbitrary[ContractArchived] = genArbitrary

  implicit val contractAssignedArb: Arbitrary[ContractAssigned] = Arbitrary(
    for {
      reassignmentCounter <- Gen.long
      reassignmentIdO <- Gen.option(Arbitrary.arbitrary[ReassignmentId])
    } yield ContractAssigned(
      reassignmentCounterTarget = Counter(reassignmentCounter),
      reassignmentId = reassignmentIdO,
    )
  )

  implicit val contractUnassignedArb: Arbitrary[ContractUnassigned] = Arbitrary(
    for {
      synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
      reassignmentCounter <- Gen.long
      reassignmentIdO <- Gen.option(Arbitrary.arbitrary[ReassignmentId])
    } yield ContractUnassigned(
      targetSynchronizerId = synchronizerId,
      reassignmentCounterSrc = Counter(reassignmentCounter),
      reassignmentId = reassignmentIdO,
    )
  )

  implicit val contractStateArb: Arbitrary[ContractState] =
    arbitraryForAllSubclasses(classOf[ContractState])(
      GeneratorForClass(contractCreatedArb.arbitrary, classOf[ContractCreated]),
      GeneratorForClass(contractArchivedArb.arbitrary, classOf[ContractArchived]),
      GeneratorForClass(contractAssignedArb.arbitrary, classOf[ContractAssigned]),
      GeneratorForClass(contractUnassignedArb.arbitrary, classOf[ContractUnassigned]),
      GeneratorForClass(contractUnknownArb.arbitrary, classOf[ContractUnknown]),
    )

  implicit val contractStateOnSynchronizerArb: Arbitrary[ContractStateOnSynchronizer] = Arbitrary(
    for {
      synchronizerId <- Arbitrary.arbitrary[SynchronizerId]
      contractState <- Arbitrary.arbitrary[ContractState]
    } yield ContractStateOnSynchronizer(
      synchronizerId = synchronizerId,
      contractState = contractState,
    )
  )

  implicit val commitmentInspectContractArb: Arbitrary[CommitmentInspectContract] = Arbitrary(
    for {
      cid <- Arbitrary.arbitrary[LfContractId]
      activeOnExpectedSynchronizer <- Arbitrary.arbitrary[Boolean]
      contract <- Gen.option(
        generatorsProtocol
          .contractInstanceArb(genTime = Arbitrary.arbitrary[CreationTime.CreatedAt])
          .arbitrary
      )
      state <- nonEmptyListGen[ContractStateOnSynchronizer]
    } yield CommitmentInspectContract(
      cid = cid,
      activeOnExpectedSynchronizer = activeOnExpectedSynchronizer,
      contract = contract,
      state = state,
    )
  )

  implicit val synchronizerConnectionConfigArb: Arbitrary[SynchronizerConnectionConfig] = Arbitrary(
    for {
      synchronizerAlias <- Arbitrary.arbitrary[SynchronizerAlias]
      sequencerConnections <- Arbitrary.arbitrary[SequencerConnections]
      manualConnect <- Arbitrary.arbitrary[Boolean]
      psidO <- Gen.option(Arbitrary.arbitrary[PhysicalSynchronizerId])
      priority <- Arbitrary.arbitrary[Int]
      initialRetryDelayO <- Gen.option(Arbitrary.arbitrary[NonNegativeFiniteDuration])
      maxRetryDelayO <- Gen.option(Arbitrary.arbitrary[NonNegativeFiniteDuration])
      timeTracker <- Arbitrary.arbitrary[SynchronizerTimeTrackerConfig]
      initializeFromTrustedSynchronizer <- Arbitrary.arbitrary[Boolean]
      disableAuthorizedStoreDispatching <- Arbitrary.arbitrary[Boolean]
    } yield SynchronizerConnectionConfig(
      synchronizerAlias = synchronizerAlias,
      sequencerConnections = sequencerConnections,
      manualConnect = manualConnect,
      psid = psidO,
      priority = priority,
      initialRetryDelay = initialRetryDelayO,
      maxRetryDelay = maxRetryDelayO,
      timeTracker = timeTracker,
      initializeFromTrustedSynchronizer = initializeFromTrustedSynchronizer,
      disableAuthorizedStoreDispatching = disableAuthorizedStoreDispatching,
    )
  )

  implicit val receivedAcsCommitmentsArb: Arbitrary[ReceivedAcsCommitments] = Arbitrary(
    nonEmptyListGen[AcsCommitmentProtocolMessage].map(ReceivedAcsCommitments.apply)
  )

  implicit val pendingLsuOperationArb: Arbitrary[PendingLsuOperation] =
    Arbitrary(
      for {
        psid <- Arbitrary.arbitrary[PhysicalSynchronizerId]
        rpv = PendingLsuOperation.protocolVersionRepresentativeFor(version)
      } yield PendingLsuOperation(psid)(rpv)
    )

  implicit val pendingOnboardingTransactionsArb: Arbitrary[PendingOnboardingTransactions] =
    Arbitrary(
      for {
        transactions <- nonEmptyListGen[GenericSignedTopologyTransaction]
        rpv = PendingOnboardingTransactions.protocolVersionRepresentativeFor(version)
      } yield PendingOnboardingTransactions(transactions)(rpv)
    )

  implicit val onboardingClearanceOperationArb: Arbitrary[OnboardingClearanceOperation] =
    Arbitrary(
      Gen
        .option(Arbitrary.arbitrary[EffectiveTime])
        .map(
          OnboardingClearanceOperation(_)(
            OnboardingClearanceOperation.protocolVersionRepresentativeFor(version)
          )
        )
    )

  implicit val freezingToOnboardingOperationArb: Arbitrary[FreezingToOnboardingOperation] =
    Arbitrary(
      Gen.const(
        FreezingToOnboardingOperation()(
          FreezingToOnboardingOperation.protocolVersionRepresentativeFor(version)
        )
      )
    )
}
