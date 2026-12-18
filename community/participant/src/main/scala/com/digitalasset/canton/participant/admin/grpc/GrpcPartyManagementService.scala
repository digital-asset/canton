// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.admin.grpc

import cats.Eval
import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.daml.ledger.api.v2.topology_transaction.TopologyTransaction as LapiTopologyTransaction
import com.digitalasset.canton.ProtoDeserializationError.OtherError
import com.digitalasset.canton.admin.participant.v30
import com.digitalasset.canton.admin.participant.v30.*
import com.digitalasset.canton.crypto.{Hash, HashPurpose}
import com.digitalasset.canton.data.{CantonTimestamp, Offset}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.ledger.participant.state.InternalIndexService
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.grpc.CantonGrpcUtil.{GrpcErrors, mapErrNewEUS}
import com.digitalasset.canton.participant.ParticipantNodeParameters
import com.digitalasset.canton.participant.admin.data.{
  ActiveContract,
  ContractImportMode,
  ImportPartyAcsForceFlag,
  RepresentativePackageIdOverride,
  *,
}
import com.digitalasset.canton.participant.admin.grpc.GrpcPartyManagementService.{
  ImportPartyAcsContext,
  ImportTarget,
}
import com.digitalasset.canton.participant.admin.party.*
import com.digitalasset.canton.participant.admin.party.PartyReplicator.PartyReplicationArguments
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicationStatus.AcsReplicationParameters.AcsReplicationDestination
import com.digitalasset.canton.participant.admin.party.acsreplication.AcsReplicator.AcsReplicationArguments
import com.digitalasset.canton.participant.admin.party.acsreplication.{
  AcsReplicationTopologyWorkflow,
  AcsReplicator,
  PartyParticipantPermission,
}
import com.digitalasset.canton.participant.ledger.api.LedgerApiStore.LastSynchronizerOffset
import com.digitalasset.canton.participant.protocol.party.{
  FreezingToOnboardingOperation,
  OnboardingClearanceOperation,
}
import com.digitalasset.canton.participant.store.SyncPersistentState
import com.digitalasset.canton.participant.sync.{CantonSyncService, SyncEphemeralStateFactory}
import com.digitalasset.canton.participant.topology.TopologyLookup
import com.digitalasset.canton.platform.store.backend.EventStorageBackend.SynchronizerOffset
import com.digitalasset.canton.platform.store.backend.LedgerEnd
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.time.NonNegativeFiniteDuration
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.client.TopologySnapshot
import com.digitalasset.canton.topology.processing.EffectiveTime
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.PositiveStoredTopologyTransactions
import com.digitalasset.canton.topology.store.TopologyStore
import com.digitalasset.canton.topology.store.TopologyStoreId.SynchronizerStore
import com.digitalasset.canton.topology.transaction.HostingParticipant.HostingState
import com.digitalasset.canton.topology.transaction.{
  ParticipantPermission,
  PartyToParticipant,
  TopologyMapping,
}
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.EitherUtil.RichEither
import com.digitalasset.canton.util.{EitherTUtil, GrpcStreamingUtils, OptionUtil, retry}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseProtocolVersion}
import com.digitalasset.nonempty.NonEmpty
import com.google.protobuf.duration.Duration
import io.grpc.stub.StreamObserver
import io.grpc.{Status, StatusRuntimeException}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.stream.scaladsl.Sink

import java.io.OutputStream
import java.util.UUID
import java.util.zip.GZIPOutputStream
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContextExecutor, Future, TimeoutException}
import scala.util.{Failure, Success, Try}

/** grpc service to allow modifying party hosting on participants
  */
class GrpcPartyManagementService(
    participantId: ParticipantId,
    partyReplicatorO: Option[PartyReplicator],
    acsReplicatorO: Option[AcsReplicator],
    sync: CantonSyncService,
    internalIndexService: Eval[InternalIndexService],
    topologyLookup: TopologyLookup,
    parameters: ParticipantNodeParameters,
    protected val loggerFactory: NamedLoggerFactory,
)(implicit
    ec: ExecutionContextExecutor,
    actorSystem: ActorSystem,
) extends v30.PartyManagementServiceGrpc.PartyManagementService
    with NamedLogging {

  override def addPartyAsync(
      request: v30.AddPartyAsyncRequest
  ): Future[v30.AddPartyAsyncResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    EitherTUtil.toFuture(for {
      partyReplicator <- EitherT.fromEither[Future](
        ensureOnlinePartyReplicationEnabled()
      )

      argsP <- EitherT
        .fromEither[Future](
          ProtoConverter
            .required("arguments", request.arguments)
            .leftMap(err => toStatusRuntimeException(Status.INVALID_ARGUMENT)(err.message))
        )

      args <- EitherT.fromEither[Future](
        verifyArguments(argsP).leftMap(toStatusRuntimeException(Status.INVALID_ARGUMENT))
      )

      hash <- partyReplicator
        .addPartyAsync(args)
        .leftMap(toStatusRuntimeException(Status.FAILED_PRECONDITION))
        .onShutdown(Left(GrpcErrors.AbortedDueToShutdown.Error().asGrpcError))
    } yield v30.AddPartyAsyncResponse(addPartyRequestId = hash.toHexString))
  }

  override def addPartyWithAcsAsync(
      responseObserver: StreamObserver[AddPartyWithAcsAsyncResponse]
  ): StreamObserver[AddPartyWithAcsAsyncRequest] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    GrpcStreamingUtils.streamGzippedChunksFromClient[
      AddPartyWithAcsAsyncRequest,
      AddPartyWithAcsAsyncResponse,
      PartyReplicationArguments,
      ActiveContract,
    ](
      responseObserver,
      Failure(
        PartyManagementServiceError.InvalidArgument
          .Error(
            "The request stream must contain at least one message with the required AddPartyArguments."
          )
          .asGrpcError
      ),
      getGzippedBytes = _.acsSnapshot,
      parseMessage = ActiveContract.parseDelimitedFromTrusted,
    )(contextFromFirstRequest =
      firstRequest =>
        (for {
          argsP <- ProtoConverter
            .required("arguments", firstRequest.arguments)
            .leftMap(err => s"Arguments must be set on the first request: $err")
          args <- verifyArguments(argsP)
        } yield args)
          .leftMap(PartyManagementServiceError.InvalidArgument.Error(_).asGrpcError)
          .toTry
    ) { case (args, source) =>
      val resultET = for {
        partyReplicator <- EitherT.fromEither[FutureUnlessShutdown](
          ensureOnlinePartyReplicationEnabled()
        )
        requestId <- partyReplicator
          .addPartyWithAcsAsync(args, source)
          .leftMap(toStatusRuntimeException(Status.FAILED_PRECONDITION))
      } yield AddPartyWithAcsAsyncResponse(requestId.toHexString)

      EitherTUtil.toFutureUnlessShutdown(resultET)
    }
  }

  private def verifyArguments(
      argsP: v30.AddPartyArguments
  ): Either[String, PartyReplicationArguments] =
    for {
      partyId <- convert(argsP.partyId, "party_id", PartyId(_))
      sourceParticipantId <- convert(
        argsP.sourceParticipantUid,
        "source_participant_uid",
        ParticipantId(_),
      )
      synchronizerId <- convert(
        argsP.synchronizerId,
        "synchronizer_id",
        SynchronizerId(_),
      )
      serial <- ProtoConverter
        .parsePositiveInt("topology_serial", argsP.topologySerial)
        .leftMap(_.message)
      participantPermission <- ProtoConverter
        .parseEnum[ParticipantPermission, v30.ParticipantPermission](
          PartyParticipantPermission.fromProtoV30,
          "participant_permission",
          argsP.participantPermission,
        )
        .leftMap(_.message)
    } yield PartyReplicationArguments(
      partyId,
      synchronizerId,
      sourceParticipantId,
      serial,
      participantPermission,
    )

  override def getAddPartyStatus(
      request: v30.GetAddPartyStatusRequest
  ): Future[v30.GetAddPartyStatusResponse] =
    (for {
      partyReplicator <- ensureOnlinePartyReplicationEnabled()

      requestId <- Hash
        .fromHexString(request.addPartyRequestId)
        .leftMap(err => toStatusRuntimeException(Status.INVALID_ARGUMENT)(err.message))

      apiStatus <- partyReplicator
        .getAddPartyStatus(requestId)
        .toRight(
          toStatusRuntimeException(Status.UNKNOWN)(
            s"Add party request id ${request.addPartyRequestId} not found"
          )
        )
    } yield v30.GetAddPartyStatusResponse(Some(apiStatus.toProtoV30))).toFuture(identity)

  private def convert[T](
      rawId: String,
      field: String,
      wrap: UniqueIdentifier => T,
  ): Either[String, T] =
    UniqueIdentifier.fromProtoPrimitive(rawId, field).bimap(_.toString, wrap)

  private def toStatusRuntimeException(status: Status)(err: String): StatusRuntimeException =
    status.withDescription(err).asRuntimeException()

  private def ensureOnlinePartyReplicationEnabled() = partyReplicatorO
    .toRight(
      toStatusRuntimeException(Status.UNIMPLEMENTED)(
        "Online party replication commands require the `alpha-online-party-replication-support` and `acs-replication-support` configurations"
      )
    )

  override def getAcsReplicationStatus(
      request: GetAcsReplicationStatusRequest
  ): Future[GetAcsReplicationStatusResponse] =
    (for {
      acsReplicator <- ensureSequencerChannelAcsReplicationEnabled()
      requestId <- Hash
        .fromHexString(request.acsReplicationRequestId)
        .leftMap(err => toStatusRuntimeException(Status.INVALID_ARGUMENT)(err.message))
      status <- acsReplicator
        .getAcsReplicationStatus(requestId)
        .toRight(
          toStatusRuntimeException(Status.UNKNOWN)(
            s"ACS replication request id ${request.acsReplicationRequestId} not found"
          )
        )
      apiStatus = com.digitalasset.canton.participant.admin.data.AcsReplicationStatus
        .fromInternal(status)
    } yield v30.GetAcsReplicationStatusResponse(Some(apiStatus.toProtoV30))).toFuture(identity)

  private def ensureSequencerChannelAcsReplicationEnabled() = acsReplicatorO
    .toRight(
      toStatusRuntimeException(Status.UNIMPLEMENTED)(
        "ACS replication commands require the `acs-replication-support` configuration"
      )
    )

  override def exportPartyAcs(
      request: v30.ExportPartyAcsRequest,
      responseObserver: StreamObserver[v30.ExportPartyAcsResponse],
  ): Unit = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    GrpcStreamingUtils.streamToClient(
      (out: OutputStream) => processExportPartyAcsRequest(request, new GZIPOutputStream(out)),
      responseObserver,
      byteString => v30.ExportPartyAcsResponse(byteString),
      parameters.processingTimeouts.adminStreamOpenBound.duration,
      chunkSizeO = None,
    )
  }

  private def processExportPartyAcsRequest(
      request: v30.ExportPartyAcsRequest,
      out: OutputStream,
  )(implicit traceContext: TraceContext): Future[Unit] = {

    val res = for {
      ledgerEnd <- EitherT
        .fromEither[FutureUnlessShutdown](ParticipantCommon.findLedgerEnd(sync))
        .leftMap(PartyManagementServiceError.InvalidState.Error(_))
      allLogicalSynchronizerIds = sync.syncPersistentStateManager.getAllLatest.keySet

      validRequest <- validatePartyReplicationCommonRequestParams(
        request.partyId,
        request.synchronizerId,
        request.beginOffsetExclusive,
        request.waitForActivationTimeout,
      )(ledgerEnd, allLogicalSynchronizerIds)

      ValidPartyReplicationCommonRequestParams(
        party,
        synchronizerId,
        beginOffsetExclusive,
        waitForActivationTimeout,
      ) = validRequest

      targetParticipant <- EitherT.fromEither[FutureUnlessShutdown](
        UniqueIdentifier
          .fromProtoPrimitive(request.targetParticipantUid, "target_participant_uid")
          .map(ParticipantId(_))
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )

      topologyTx <-
        findSinglePartyActivationTopologyTransaction(
          internalIndexService.value,
          party,
          beginOffsetExclusive,
          synchronizerId,
          targetParticipant = targetParticipant,
          waitForActivationTimeout,
        )

      (activationOffset, activationTimestamp) = extractOffsetAndTimestamp(topologyTx)

      snapshot <- topologyLookup
        .maybeOfflineAwaitTopologySnapshot(
          synchronizerId,
          activationTimestamp.immediateSuccessor.value,
        )
        .leftMap(err =>
          PartyManagementServiceError.InvalidState
            .Error(
              s"Unable to query topology for $synchronizerId at ${activationTimestamp.immediateSuccessor}: $err"
            )
        )

      // TODO(#28208) - Indirection because LAPI topology transaction does not include the onboarding flag,
      // so read the target's hosting state instead
      targetIsOnboarding <- EitherT.right(isOnboarding(snapshot, party, targetParticipant))
      _ <-
        EitherT.cond[FutureUnlessShutdown](
          targetIsOnboarding,
          (),
          PartyManagementServiceError.AcsExportMissingTargetOnboardingMapping.Error(
            party,
            targetParticipant,
          ): PartyManagementServiceError,
        )

      partiesWithTargetEntry <- EitherT.right(
        snapshot.inspectKnownParties(
          filterParty = "",
          filterParticipant = targetParticipant.filterString,
          // we cannot filter by participant in the db, therefore we also cannot impose a limit.
          limit = Int.MaxValue,
        )
      )
      // Leave out the contracts the target gets as host of another stakeholder: a party for which
      // the target has an Onboarding or Active entry, frozen or not. With a Nominated or Freezing
      // entry, the target does not host the party.
      partyInfos <- EitherT.right(
        snapshot.activeParticipantsOfPartiesWithInfoIgnoringFreeze(
          partiesWithTargetEntry.toSeq.map(_.toLf)
        )
      )
      partiesHostedByTargetParticipant = partiesWithTargetEntry.filter(p =>
        partyInfos.get(p.toLf).exists(_.participants.contains(targetParticipant))
      )

      // Set removal (excl) is O(1); filterNot is O(N)
      otherPartiesHostedByTargetParticipant = partiesHostedByTargetParticipant
        .excl(party)
        .excl(targetParticipant.adminParty)

      _ <- ParticipantCommon
        .writeAcsSnapshot(
          internalIndexService.value,
          Set(party),
          atOffset = activationOffset,
          out,
          excludedStakeholders = otherPartiesHostedByTargetParticipant,
          Some(synchronizerId),
        )(ec, traceContext, actorSystem)
        .leftMap(msg =>
          PartyManagementServiceError.IOStream.Error(msg): PartyManagementServiceError
        )
    } yield ()

    mapErrNewEUS(res.leftMap(_.toCantonRpcError))
  }

  private def validatePartyReplicationCommonRequestParams(
      partyId: String,
      synchronizerId: String,
      beginOffsetExclusive: Long,
      waitForActivationTimeout: Option[Duration],
  )(
      ledgerEnd: Offset,
      synchronizerIds: Set[SynchronizerId],
  )(implicit
      elc: ErrorLoggingContext
  ): EitherT[
    FutureUnlessShutdown,
    PartyManagementServiceError,
    ValidPartyReplicationCommonRequestParams,
  ] = {
    val parsingResult = for {
      party <- UniqueIdentifier
        .fromProtoPrimitive(partyId, "party_id")
        .map(PartyId(_))
      parsedSynchronizerId <- SynchronizerId.fromProtoPrimitive(
        synchronizerId,
        "synchronizer_id",
      )
      synchronizerId <- Either.cond(
        synchronizerIds.contains(parsedSynchronizerId),
        parsedSynchronizerId,
        OtherError(s"Synchronizer ID $parsedSynchronizerId is unknown"),
      )
      parsedBeginOffsetExclusive <- ProtoConverter
        .parseOffset("begin_offset_exclusive", beginOffsetExclusive)
      beginOffsetExclusive <- Either.cond(
        parsedBeginOffsetExclusive <= ledgerEnd,
        parsedBeginOffsetExclusive,
        OtherError(
          s"Begin ledger offset $parsedBeginOffsetExclusive needs to be smaller or equal to the ledger end $ledgerEnd"
        ),
      )
      waitForActivationTimeout <- waitForActivationTimeout.traverse(
        NonNegativeFiniteDuration.fromProtoPrimitive("wait_for_activation_timeout")(_)
      )
    } yield ValidPartyReplicationCommonRequestParams(
      party,
      synchronizerId,
      beginOffsetExclusive,
      waitForActivationTimeout,
    )
    EitherT.fromEither[FutureUnlessShutdown](
      parsingResult.leftMap(error =>
        PartyManagementServiceError.InvalidArgument.Error(error.message)
      )
    )
  }

  // TODO(#24065) - There may be multiple party on- and offboarding transactions which may break this method
  private def findSinglePartyActivationTopologyTransaction(
      indexService: InternalIndexService,
      party: PartyId,
      beginOffsetExclusive: Offset,
      synchronizerId: SynchronizerId,
      targetParticipant: ParticipantId,
      waitForActivationTimeout: Option[NonNegativeFiniteDuration],
  )(implicit
      ec: ExecutionContextExecutor,
      traceContext: TraceContext,
      actorSystem: ActorSystem,
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, LapiTopologyTransaction] = {
    val timeout =
      waitForActivationTimeout.getOrElse(NonNegativeFiniteDuration.tryOfMinutes(2)).toScala
    for {
      topologyTx <- EitherT
        .apply[Future, PartyManagementServiceError, LapiTopologyTransaction](
          indexService
            .topologyTransactions(party.toLf, beginOffsetExclusive)
            .filter(_.synchronizerId === synchronizerId.toProtoPrimitive)
            .filter { topologyTransaction =>
              topologyTransaction.events.exists { event =>
                // Search for onboarding or added event and let caller decide whether we found the right event
                (event.event.isParticipantAuthorizationOnboarding &&
                  event.getParticipantAuthorizationOnboarding.participantId === targetParticipant.uid.toProtoPrimitive)
                || (event.event.isParticipantAuthorizationAdded &&
                  event.getParticipantAuthorizationAdded.participantId === targetParticipant.uid.toProtoPrimitive)
              }
            }
            .take(1)
            .completionTimeout(timeout)
            .runWith(Sink.head)
            .transform {
              case Success(tx) => Success(Right(tx))
              case Failure(_: TimeoutException) =>
                Success(
                  Left(
                    PartyManagementServiceError.EffectivePartyToParticipantMappingNotFound
                      .Error(
                        party,
                        targetParticipant,
                        s"No topology transaction onboarding or adding participant $targetParticipant as host " +
                          s"of the party was found after ledger offset ${beginOffsetExclusive.unwrap} " +
                          s"(exclusive) within $timeout. Ensure that the begin offset strictly predates the " +
                          s"party-to-participant mapping that onboards the party on the target participant. " +
                          s"Exporting the ACS of a party already hosted on the target participant (e.g., the " +
                          s"exporting participant itself) is not supported; use `repair.export_acs` instead.",
                      )
                  )
                )
              case Failure(e) =>
                Success(
                  Left(
                    PartyManagementServiceError.EffectivePartyToParticipantMappingNotFound
                      .Error(party, targetParticipant, e.getMessage)
                  )
                )
            }
        )
        .mapK(FutureUnlessShutdown.outcomeK)
    } yield topologyTx
  }

  private def extractOffsetAndTimestamp(
      topologyTransaction: LapiTopologyTransaction
  ): (Offset, EffectiveTime) = (for {
    offset <- ProtoConverter.parseOffset("offset", topologyTransaction.offset)
    effectiveTime <- ProtoConverter.parseRequired(
      CantonTimestamp.fromProtoTimestamp,
      "record_time",
      topologyTransaction.recordTime,
    )
  } yield (offset, EffectiveTime(effectiveTime))).valueOr(error =>
    throw new IllegalStateException(s"Unable to parse topology data from LAPI: ${error.message}")
  )

  /** Returns whether the participant's entry for the party is Onboarding in the snapshot.
    *
    * Reads the freeze-ignoring view, because the hosting view is empty while any entry of the party
    * is Freezing, but legacy OffPR must keep working during a freeze.
    */
  private def isOnboarding(
      snapshot: TopologySnapshot,
      party: PartyId,
      participant: ParticipantId,
  )(implicit traceContext: TraceContext): FutureUnlessShutdown[Boolean] =
    snapshot
      .activeParticipantsOfPartiesWithInfoIgnoringFreeze(Seq(party.toLf))
      .map(_.get(party.toLf).flatMap(_.participants.get(participant)).exists(_.onboarding))

  /** Parse the global parameters that can be set only in the first message of the stream.
    */
  private def parseImportPartyAcsStreamingRequestGlobal(
      request: ImportPartyAcsRequest
  ): ParsingResult[ImportPartyAcsContext] =
    for {
      synchronizerId <- ProtoConverter.parseRequired(
        SynchronizerId.fromProtoPrimitive(_, "synchronizer_id"),
        "synchronizer_id",
        request.synchronizerId,
      )
      partyIdO <- request.partyId.traverse(
        UniqueIdentifier
          .fromProtoPrimitive(_, "party_id")
          .map(PartyId(_))
      )
      representativePackageIdOverride <- request.representativePackageIdOverride
        .traverse(RepresentativePackageIdOverride.fromProtoV30)
        .map(_.getOrElse(RepresentativePackageIdOverride.NoOverride))

      contractImportMode <- ProtoConverter.parseRequired(
        ContractImportMode.fromProtoV30,
        "contract_import_mode",
        request.contractImportMode,
      )
      forceFlags <- request.forceFlags.traverse(ImportPartyAcsForceFlag.fromProtoV30)
      workflowIdPrefix = request.workflowIdPrefix
        .flatMap(OptionUtil.emptyStringAsNone)
        .orElse(Some(s"import-${UUID.randomUUID}"))
    } yield ImportPartyAcsContext(
      synchronizerId = synchronizerId,
      partyIdO = partyIdO,
      workflowIdPrefix = workflowIdPrefix,
      contractImportMode = contractImportMode,
      representativePackageIdOverride = representativePackageIdOverride,
      forceFlags = forceFlags.toSet,
    )

  override def importPartyAcs(
      responseObserver: StreamObserver[ImportPartyAcsResponse]
  ): StreamObserver[ImportPartyAcsRequest] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    GrpcStreamingUtils.streamGzippedChunksFromClient[
      ImportPartyAcsRequest,
      ImportPartyAcsResponse,
      ImportPartyAcsContext,
      ActiveContract,
    ](
      responseObserver,
      Success(ImportPartyAcsResponse()),
      getGzippedBytes = _.acsSnapshot,
      parseMessage = ActiveContract.parseDelimitedFromTrusted,
    )(contextFromFirstRequest =
      firstRequest =>
        parseImportPartyAcsStreamingRequestGlobal(firstRequest)
          .leftMap(error =>
            PartyManagementServiceError.InvalidArgument.Error(error.message).asGrpcError
          )
          .toTry
    ) {
      case (
            ImportPartyAcsContext(
              synchronizerId,
              partyIdO,
              workflowIdPrefix,
              contractImportMode,
              representativePackageIdOverride,
              forceFlags,
            ),
            source,
          ) =>
        val repairContractSource = source
          .map { activeContract =>
            RepairContract
              .fromLapiActiveContract(activeContract.contract)
              // Use InvalidArgument if the provided contracts are malformed
              .valueOr(err =>
                // NOTE: We must throw here because this iterator is evaluated lazily inside
                // `addContracts`. Throwing a StatusRuntimeException is the only way to
                // short-circuit the upstream gRPC stream when we encounter malformed data.
                throw PartyManagementServiceError.InvalidArgument.Error(err).asGrpcError
              )
          }

        val resultET = for {
          importTargetO <- partyIdO.traverse(partyId =>
            preImportValidation(synchronizerId, partyId, contractImportMode, forceFlags)
              .map(partyId -> _)
          )

          // Import ACS
          _ <- sync.repairService
            .addContracts(
              synchronizerId = synchronizerId,
              contracts = repairContractSource,
              contractImportMode = contractImportMode,
              packageMetadataSnapshot = sync.getPackageMetadataSnapshot,
              representativePackageIdOverride = representativePackageIdOverride,
              workflowIdPrefix = workflowIdPrefix,
              // in case of party replication, the topology transaction at the ledger end won't cause any
              // issues, because it does not affect the replicated party
              forceRepairWhenTopologyTransactionAtLedgerEnd = true,
            )
            .leftMap(err => PartyManagementServiceError.IOStream.Error(err))

          _ <- importTargetO match {
            case Some((partyId, ImportTarget.Onboarding(effectiveTimestampO))) =>
              persistPendingOnboardingClearance(
                partyId,
                synchronizerId,
                effectiveTimestampO,
                logAction = _ => {
                  effectiveTimestampO match {
                    case Some(timestamp) =>
                      // Unexpected, because following offline party replication steps results in a proposal
                      logger.info(
                        s"Pending clearance recorded for $partyId on $synchronizerId at $timestamp despite pre-existing effective mapping."
                      )
                    case None => // Expected (Proposal)
                      logger.info(
                        s"Recording pending onboarding clearance for proposed $partyId on $synchronizerId."
                      )
                  }
                },
              )
            case Some((partyId, ImportTarget.Freezing)) =>
              persistPendingFreezingToActive(partyId, synchronizerId)
            case None =>
              logger.warn(
                "Action Required: Skipped pending onboarding clearance (no party ID provided). " +
                  "Please invoke the onboarding flag clearance endpoint after reconnecting to the synchronizer. " +
                  "If this participant is Freezing for the party, import the ACS again with the party ID instead."
              )
              EitherT.rightT[FutureUnlessShutdown, PartyManagementServiceError](())
          }

        } yield ImportPartyAcsResponse()

        EitherTUtil.toFutureUnlessShutdown(resultET.leftMap(_.toGrpcError))
    }
  }

  /** Pre-import Topology Check: Abort import if a party is provided but no PTP mapping is found in
    * which this participant is Onboarding or Freezing. This prevents creating a phantom "pending
    * clearance" record for a party that isn't actually onboarding here, which would otherwise
    * remain stranded in the database requiring manual cleanup.
    *
    * If this participant is Freezing for the party, the import requires the Validation mode.
    * Otherwise, unless forced, it aborts the import once this participant has processed events past
    * the party's activation.
    */
  private def preImportValidation(
      synchronizerId: SynchronizerId,
      partyId: PartyId,
      contractImportMode: ContractImportMode,
      forceFlags: Set[ImportPartyAcsForceFlag],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, ImportTarget] =
    for {
      // Dependency validation for persisting a pending onboarding clearance operation as part of the import
      _ <- getPersistentState(synchronizerId)

      store <- EitherT.fromEither[FutureUnlessShutdown](
        topologyLookup.topologyStore(synchronizerId).leftMap { err =>
          PartyManagementServiceError.InvalidState
            .Error(s"Topology store not available for $synchronizerId: $err")
        }
      )

      // Query the effective transactions here, and the proposals only for an Onboarding participant.
      // Filter by the uid only, as the store returns the transactions that match the uid or the
      // namespace filter.
      effectiveTxs <- EitherT.right[PartyManagementServiceError](
        store.findPositiveTransactions(
          asOf = CantonTimestamp.MaxValue,
          asOfInclusive = false,
          isProposal = false,
          types = Seq(TopologyMapping.Code.PartyToParticipant),
          filterUid = Some(NonEmpty(Seq, partyId.uid)),
          filterNamespace = None,
        )
      )

      freezing = effectiveTxs.result.exists(_.mapping match {
        case ptp: PartyToParticipant =>
          ptp.participants.exists(p =>
            p.participantId === participantId && p.state === HostingState.Freezing
          )
        case _ => false
      })

      importTarget <-
        if (freezing)
          EitherT.cond[FutureUnlessShutdown](
            contractImportMode === ContractImportMode.Validation,
            ImportTarget.Freezing: ImportTarget,
            PartyManagementServiceError.InvalidArgument.Error(
              s"The import of the ACS of party $partyId, for which this participant is Freezing, requires the contract import mode Validation."
            ): PartyManagementServiceError,
          )
        else
          onboardingImportValidation(synchronizerId, partyId, forceFlags, store, effectiveTxs)
            .map(ImportTarget.Onboarding(_): ImportTarget)
    } yield importTarget

  /** The checks of [[preImportValidation]] for an Onboarding participant.
    *
    * @return
    *   The activation time if the onboarding mapping is already effective, empty if it is only
    *   proposed.
    */
  private def onboardingImportValidation(
      synchronizerId: SynchronizerId,
      partyId: PartyId,
      forceFlags: Set[ImportPartyAcsForceFlag],
      store: TopologyStore[SynchronizerStore],
      effectiveTxs: PositiveStoredTopologyTransactions,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, Option[EffectiveTime]] =
    for {
      proposalTxs <- EitherT.right[PartyManagementServiceError](
        store.findPositiveTransactions(
          asOf = CantonTimestamp.MaxValue,
          asOfInclusive = false,
          isProposal = true,
          types = Seq(TopologyMapping.Code.PartyToParticipant),
          filterUid = Some(NonEmpty(Seq, partyId.uid)),
          filterNamespace = None,
        )
      )

      allTxs = effectiveTxs.result ++ proposalTxs.result

      onboardingTxs = allTxs.filter { tx =>
        tx.mapping match {
          case ptp: PartyToParticipant =>
            ptp.participants.exists(p => p.participantId === participantId && p.onboarding)
          case _ => false
        }
      }

      _ <- EitherT.cond[FutureUnlessShutdown](
        onboardingTxs.nonEmpty,
        (),
        PartyManagementServiceError.AcsImportMissingOnboardingMapping
          .Error(partyId): PartyManagementServiceError,
      )

      // If an effective transaction already exists (unexpected, but possible not following OffPR steps), extract its timestamp
      effectiveTimestamp = onboardingTxs
        .filterNot(_.transaction.isProposal)
        .map(_.validFrom)
        .maxOption

      // Past the activation, this participant may have processed archivals of contracts in the snapshot,
      // which the onboarding flag lets it accept without their creation. Events at the activation time
      // itself do not see the new hosting yet.
      participantRecordTime = SyncEphemeralStateFactory.currentRecordTime(
        sync.participantNodePersistentState.value.ledgerApiStore
          .cleanSynchronizerIndex(synchronizerId)
      )
      _ <- effectiveTimestamp match {
        case Some(activation)
            if !forceFlags.contains(ImportPartyAcsForceFlag.AllowImportAfterActivation) =>
          EitherT.cond[FutureUnlessShutdown](
            participantRecordTime <= activation.value,
            (),
            PartyManagementServiceError.AcsImportAfterActivation
              .Error(partyId, activation.value, participantRecordTime): PartyManagementServiceError,
          )
        case _ => EitherTUtil.unitUS[PartyManagementServiceError]
      }

    } yield effectiveTimestamp

  override def getHighestOffsetByTimestamp(
      request: v30.GetHighestOffsetByTimestampRequest
  ): Future[v30.GetHighestOffsetByTimestampResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    val allSynchronizerIds = sync.syncPersistentStateManager.getAllLatest.keySet

    val res = for {
      synchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        SynchronizerId
          .fromProtoPrimitive(
            request.synchronizerId,
            "synchronizer_id",
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )
      _ <- EitherT.fromEither[FutureUnlessShutdown](
        Either.cond(
          allSynchronizerIds.contains(synchronizerId),
          (),
          PartyManagementServiceError.InvalidArgument.Error(
            s"Synchronizer id ${synchronizerId.uid} is unknown"
          ),
        )
      )
      timestamp <- EitherT.fromEither[FutureUnlessShutdown](
        ProtoConverter
          .parseRequired(
            CantonTimestamp.fromProtoTimestamp,
            "timestamp",
            request.timestamp,
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )
      forceFlag = request.force

      _ = logger.debug(
        s"Find highest offset for: timestamp=$timestamp, forceFlag=$forceFlag, synchronizerId=$synchronizerId"
      )

      invalidTimestampError = (reason: String) =>
        PartyManagementServiceError.InvalidTimestamp
          .Error(
            synchronizerId,
            timestamp,
            forceFlag,
            reason,
          )

      // Retrieve a consistent DB snapshot of the ledger end and clean index
      // to prevent race conditions between persisted state and memory caches.
      lastSynchronizerOffset <- EitherT
        .fromOptionF[FutureUnlessShutdown, PartyManagementServiceError, LastSynchronizerOffset](
          sync.participantNodePersistentState.value.ledgerApiStore
            .lastSynchronizerOffsetBeforeOrAtRecordTime(
              synchronizerId,
              timestamp,
            ),
          invalidTimestampError(
            "Cannot use LastSynchronizerOffset because it is empty (clean SynchronizerIndex is not available)"
          ),
        )
      _ = logger.debug(
        s"Retrieved lastSynchronizerOffsetBeforeOrAtRecordTime: $lastSynchronizerOffset"
      )

      synchronizerOffsetBeforeOrAtRequestedTimestamp <- EitherT.fromOption[FutureUnlessShutdown](
        lastSynchronizerOffset.lastSynchronizerOffset,
        invalidTimestampError(
          s"The participant does not yet have a ledger offset before or at the requested timestamp: $timestamp"
        ),
      )

      foundOffsetAndRecordTime <- EitherT.fromEither[FutureUnlessShutdown](
        GrpcPartyManagementService.identifyHighestOffsetByTimestamp(
          requestedTimestamp = timestamp,
          synchronizerOffsetBeforeOrAtRequestedTimestamp =
            synchronizerOffsetBeforeOrAtRequestedTimestamp,
          forceFlag = forceFlag,
          cleanSynchronizerTimestamp = lastSynchronizerOffset.synchronizerIndex.recordTime,
          ledgerEnd = lastSynchronizerOffset.ledgerEnd,
          synchronizerId = synchronizerId,
        )
      )
      (foundOffset, foundRecordTime) = foundOffsetAndRecordTime

      _ <- EitherT.cond[FutureUnlessShutdown](
        forceFlag || foundRecordTime === timestamp,
        (),
        PartyManagementServiceError.ExactRecordTimeMatchNotFound.Error(
          foundOffset,
          timestamp,
          foundRecordTime,
        ): PartyManagementServiceError,
      )

      _ = logger.debug(s"Found highest offset ${foundOffset.unwrap}")

      // Synchronization barrier (max 10s): Wait for the asynchronous in-memory cache
      // to catch up to the DB snapshot. This prevents subsequent Ledger API queries
      // from sporadically failing with "offset not found" errors.
      _ <- EitherT.right[PartyManagementServiceError](
        retry
          .Pause(
            logger = logger,
            hasSynchronizeWithClosing = sync,
            maxRetries = 2000,
            delay = 5.millis,
            operationName = "getHighestOffsetByTimestamp",
            longDescription = "Waiting for observable ledger-end catching up with found offset",
          )
          .unlessShutdown(
            FutureUnlessShutdown.pure(
              sync.participantNodePersistentState.value.ledgerApiStore.ledgerEndCache
                .apply()
                .exists(
                  _.lastOffset >= foundOffset
                )
            ),
            retry.NoExceptionRetryPolicy,
          )
      )

      _ = logger.debug(s"Awaited observable LedgerEnd moving past offset ${foundOffset.unwrap}")
    } yield v30.GetHighestOffsetByTimestampResponse(foundOffset.unwrap)
    mapErrNewEUS(res.leftMap(_.toCantonRpcError))
  }

  override def clearPartyOnboardingFlag(
      request: v30.ClearPartyOnboardingFlagRequest
  ): Future[v30.ClearPartyOnboardingFlagResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val res = processClearPartyOnboardingFlagRequest(request).map { status =>
      val (onboarded, timestamp) = PartyOnboardingFlagStatus.toProtoV30(status)
      v30.ClearPartyOnboardingFlagResponse(onboarded, timestamp)
    }
    mapErrNewEUS(res.leftMap(_.toCantonRpcError))
  }

  private def processClearPartyOnboardingFlagRequest(
      request: v30.ClearPartyOnboardingFlagRequest
  )(implicit
      traceContext: TraceContext
  ): EitherT[
    FutureUnlessShutdown,
    PartyManagementServiceError,
    PartyOnboardingFlagStatus,
  ] =
    for {
      ledgerEnd <- EitherT
        .fromEither[FutureUnlessShutdown](ParticipantCommon.findLedgerEnd(sync))
        .leftMap(PartyManagementServiceError.InvalidState.Error(_))

      allLogicalSynchronizerIds = sync.syncPersistentStateManager.getAllLatest.keySet

      validRequest <- validateClearPartyOnboardingFlagRequest(
        request,
        ledgerEnd,
        allLogicalSynchronizerIds,
      )

      ValidPartyReplicationCommonRequestParams(
        party,
        synchronizerId,
        beginOffsetExclusive,
        waitForActivationTimeout,
      ) = validRequest

      connectedSynchronizer <- EitherT.fromOption[FutureUnlessShutdown](
        sync.readyConnectedSynchronizerById(synchronizerId),
        PartyManagementServiceError.InvalidState.Error(
          s"A connection to synchronizer $synchronizerId is required to perform this operation."
        ): PartyManagementServiceError,
      )

      activationTimestamp <- validateTopologyStateForClearance(
        internalIndexService.value,
        connectedSynchronizer,
        party,
        synchronizerId,
        beginOffsetExclusive,
        waitForActivationTimeout,
      )

      // Persist intent; wanting to clear the onboarding flag
      _ <- persistPendingOnboardingClearance(party, synchronizerId, Some(activationTimestamp))

      onboardingFlagClearanceOutcome <- connectedSynchronizer.ephemeral.onboardingClearanceScheduler
        .requestClearance(party, activationTimestamp)
        .leftMap(PartyManagementServiceError.InvalidState.Error(_): PartyManagementServiceError)

    } yield onboardingFlagClearanceOutcome

  private def getPersistentState(
      synchronizerId: SynchronizerId
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, SyncPersistentState] =
    for {
      psid <- EitherT.fromOption[FutureUnlessShutdown](
        sync.activePsidForLsid(synchronizerId),
        PartyManagementServiceError.InvalidState.Error(
          s"No active physical synchronizer found for $synchronizerId."
        ): PartyManagementServiceError,
      )
      persistentState <- EitherT.fromOption[FutureUnlessShutdown](
        sync.syncPersistentStateManager.get(psid),
        PartyManagementServiceError.InvalidState.Error(
          s"No persistent state found for $psid."
        ): PartyManagementServiceError,
      )
    } yield persistentState

  private def persistPendingOnboardingClearance(
      partyId: PartyId,
      synchronizerId: SynchronizerId,
      effectiveTimestampO: Option[EffectiveTime],
      logAction: ProtocolVersion => Unit = _ => (),
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, Unit] =
    for {
      persistentState <- getPersistentState(synchronizerId)
      protocolVersion = persistentState.staticSynchronizerParameters.protocolVersion

      _ = logAction(protocolVersion)
      pendingOp = OnboardingClearanceOperation(effectiveTimestampO)(
        OnboardingClearanceOperation.protocolVersionRepresentativeFor(protocolVersion)
      ).toPendingOperation(synchronizerId, partyId)

      _ <- persistentState.pendingOnboardingClearanceStore
        .insert(pendingOp)
        .leftMap(err =>
          PartyManagementServiceError.InvalidState
            .Error(
              s"Failed to insert pending onboarding operation for party $partyId on synchronizer $synchronizerId: $err."
            ): PartyManagementServiceError
        )
    } yield ()

  /** Records the pending operations of an import for a party this participant is Freezing for: the
    * onboarding clearance, which the Onboarding event of the move starts, and then the move to
    * Onboarding. In this order, a crash in between leaves no move without its clearance.
    */
  private def persistPendingFreezingToActive(
      partyId: PartyId,
      synchronizerId: SynchronizerId,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, Unit] =
    for {
      _ <- persistPendingOnboardingClearance(partyId, synchronizerId, effectiveTimestampO = None)
      persistentState <- getPersistentState(synchronizerId)
      _ = logger.info(
        s"Recording the pending move from Freezing to Onboarding for $partyId on $synchronizerId."
      )
      _ <- persistentState.pendingFreezingToOnboardingStore
        .insert(
          FreezingToOnboardingOperation(ReleaseProtocolVersion.latest)
            .toPendingOperation(synchronizerId, partyId)
        )
        .leftMap(err =>
          PartyManagementServiceError.InvalidState
            .Error(
              s"Failed to insert the pending move from Freezing to Onboarding for party $partyId on synchronizer $synchronizerId: ${err.message}"
            ): PartyManagementServiceError
        )
    } yield ()

  private def validateTopologyStateForClearance(
      indexService: InternalIndexService,
      connectedSynchronizer: com.digitalasset.canton.participant.sync.ConnectedSynchronizer,
      party: PartyId,
      synchronizerId: SynchronizerId,
      beginOffsetExclusive: Offset,
      waitForActivationTimeout: Option[NonNegativeFiniteDuration],
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, PartyManagementServiceError, EffectiveTime] =
    for {
      topologyTx <- findSinglePartyActivationTopologyTransaction(
        indexService,
        party,
        beginOffsetExclusive,
        synchronizerId,
        targetParticipant = participantId,
        waitForActivationTimeout,
      )

      (_, activationTimestamp) = extractOffsetAndTimestamp(topologyTx)

      snapshot <- EitherT.right(
        connectedSynchronizer.topologyClient.awaitSnapshot(
          activationTimestamp.immediateSuccessor.value
        )
      )

      // TODO(#28208) - Indirection because LAPI topology transaction does not include the onboarding flag,
      // so read the participant's hosting state instead
      participantIsOnboarding <- EitherT.right(isOnboarding(snapshot, party, participantId))

      _ <- EitherT.cond[FutureUnlessShutdown](
        participantIsOnboarding,
        (),
        PartyManagementServiceError.OnboardingClearanceMissingMapping.Error(
          party,
          participantId,
        ): PartyManagementServiceError,
      )
    } yield activationTimestamp

  private def validateClearPartyOnboardingFlagRequest(
      request: v30.ClearPartyOnboardingFlagRequest,
      ledgerEnd: Offset,
      synchronizerIds: Set[SynchronizerId],
  )(implicit
      elc: ErrorLoggingContext
  ): EitherT[
    FutureUnlessShutdown,
    PartyManagementServiceError,
    ValidPartyReplicationCommonRequestParams,
  ] =
    validatePartyReplicationCommonRequestParams(
      request.partyId,
      request.synchronizerId,
      request.beginOffsetExclusive,
      request.waitForActivationTimeout,
    )(ledgerEnd, synchronizerIds)

  override def getRemoteAcs(
      request: GetRemoteAcsRequest,
      responseObserver: StreamObserver[GetRemoteAcsResponse],
  ): Unit = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext

    GrpcStreamingUtils.streamToClient(
      (out: OutputStream) => processGetRemoteAcsRequest(request, out),
      responseObserver,
      byteString => v30.GetRemoteAcsResponse(byteString),
      parameters.processingTimeouts.adminStreamOpenBound.duration,
      chunkSizeO = None,
    )
  }

  /** @param rawOut
    *   the raw output stream to the client. Closing it fails a write that blocks on a slow client,
    *   whereas closing the GZIP wrapper would first write the GZIP trailer and could block itself.
    */
  private def processGetRemoteAcsRequest(
      request: v30.GetRemoteAcsRequest,
      rawOut: OutputStream,
  )(implicit traceContext: TraceContext): Future[Unit] = {
    val out = new GZIPOutputStream(rawOut)
    val grpcContext = io.grpc.Context.current()
    val allLogicalSynchronizerIds = sync.syncPersistentStateManager.getAllLatest.keySet
    val res = for {
      partyIdP <- EitherT.fromEither[FutureUnlessShutdown](request.partyIds match {
        case singlePartyIdP +: Nil => Right(singlePartyIdP)
        case _ =>
          Left(
            PartyManagementServiceError.InvalidArgument.Error(
              s"party_ids must specify exactly one party"
            )
          )
      })
      partyId <- EitherT.fromEither[FutureUnlessShutdown](
        UniqueIdentifier
          .fromProtoPrimitive(partyIdP, "party_ids")
          .bimap(
            error => PartyManagementServiceError.InvalidArgument.Error(error.message),
            PartyId(_),
          )
      )
      parsedSynchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        SynchronizerId
          .fromProtoPrimitive(
            request.synchronizerId,
            "synchronizer_id",
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )
      synchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        Either
          .cond(
            allLogicalSynchronizerIds.contains(parsedSynchronizerId),
            parsedSynchronizerId,
            OtherError(s"Synchronizer ID $parsedSynchronizerId is unknown"),
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )

      sourceParticipantId <- EitherT.fromEither[FutureUnlessShutdown](
        UniqueIdentifier
          .fromProtoPrimitive(request.sourceParticipantUid, "source_participant_uid")
          .bimap(
            error => PartyManagementServiceError.InvalidArgument.Error(error.message),
            ParticipantId(_),
          )
      )

      asOf <- EitherT.fromEither[FutureUnlessShutdown](
        ProtoConverter
          .parseRequired(CantonTimestamp.fromProtoTimestamp, "as_of", request.asOf)
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )

      acsReplicator <- EitherT.fromEither[FutureUnlessShutdown](
        acsReplicatorO
          .toRight(PartyManagementServiceError.InvalidState.Error("ACS replication is not enabled"))
      )

      connectedSynchronizer <- EitherT.fromOption[FutureUnlessShutdown](
        sync.readyConnectedSynchronizerById(synchronizerId),
        PartyManagementServiceError.InvalidState.Error(
          s"A connection to synchronizer $synchronizerId is required to perform this operation."
        ): PartyManagementServiceError,
      )
      _ <- EitherT.cond[FutureUnlessShutdown](
        connectedSynchronizer.psid.protocolVersion >= ProtocolVersion.v38,
        (),
        PartyManagementServiceError.InvalidState.Error(
          s"get_remote_acs requires protocol version 38 or higher, but synchronizer $synchronizerId runs ${connectedSynchronizer.psid.protocolVersion}"
        ): PartyManagementServiceError,
      )

      requestId =
        connectedSynchronizer.synchronizerHandle.syncPersistentState.pureCryptoApi
          .build(HashPurpose.OnlinePartyReplicationId)
          .addString(partyId.toProtoPrimitive)
          .addString(synchronizerId.toProtoPrimitive)
          .addString(sourceParticipantId.toProtoPrimitive)
          .addString(participantId.toProtoPrimitive)
          .addLong(asOf.toMicros)
          .finish()

      partyReplicationArguments = AcsReplicationArguments(
        requestId,
        partyId,
        synchronizerId,
        sourceParticipantId,
        asOf,
        AcsReplicationDestination.OutputStream(out)(abort = () => Try(rawOut.close()).discard),
      )

      _ <- acsReplicator
        .replicateAcsAsync(partyReplicationArguments)
        .leftMap(error =>
          PartyManagementServiceError.GetRemoteAcsFailed.Error(
            partyId,
            synchronizerId,
            sourceParticipantId,
            asOf,
            error,
          ): PartyManagementServiceError
        )

      _ <- acsReplicator
        .awaitRemoteAcsReadCompletion(partyReplicationArguments.requestId, out, grpcContext)
        .leftMap(error =>
          PartyManagementServiceError.GetRemoteAcsFailed.Error(
            partyId,
            synchronizerId,
            sourceParticipantId,
            asOf,
            error,
          ): PartyManagementServiceError
        )
    } yield ()

    mapErrNewEUS(res.leftMap(_.toCantonRpcError))
  }

  override def getPartyFreezingTime(
      request: GetPartyFreezingTimeRequest
  ): Future[GetPartyFreezingTimeResponse] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    val allLogicalSynchronizerIds = sync.syncPersistentStateManager.getAllLatest.keySet
    val res = for {
      partyId <- EitherT.fromEither[FutureUnlessShutdown](
        UniqueIdentifier
          .fromProtoPrimitive(request.partyId, "party_id")
          .bimap(
            error => PartyManagementServiceError.InvalidArgument.Error(error.message),
            PartyId(_),
          )
      )
      parsedSynchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        SynchronizerId
          .fromProtoPrimitive(
            request.synchronizerId,
            "synchronizer_id",
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )
      synchronizerId <- EitherT.fromEither[FutureUnlessShutdown](
        Either
          .cond(
            allLogicalSynchronizerIds.contains(parsedSynchronizerId),
            parsedSynchronizerId,
            OtherError(s"Synchronizer ID $parsedSynchronizerId is unknown"),
          )
          .leftMap(error => PartyManagementServiceError.InvalidArgument.Error(error.message))
      )
      connectedSynchronizer <- EitherT.fromOption[FutureUnlessShutdown](
        sync.readyConnectedSynchronizerById(synchronizerId),
        PartyManagementServiceError.InvalidState.Error(
          s"A connection to synchronizer $synchronizerId is required to perform this operation."
        ): PartyManagementServiceError,
      )
      effectiveTime <- EitherT(
        AcsReplicationTopologyWorkflow
          .partyToParticipantHostingStateValidFrom(
            partyId,
            participantId,
            HostingState.Freezing,
            connectedSynchronizer.synchronizerHandle.syncPersistentState.topologyStore,
          )
          .map(
            _.toRight(
              PartyManagementServiceError.PartyNotInFreezingHostingState.Error(
                partyId,
                synchronizerId,
                participantId,
              ): PartyManagementServiceError
            )
          )
      )
    } yield GetPartyFreezingTimeResponse(Some(effectiveTime.value.toProtoTimestamp))

    mapErrNewEUS(res.leftMap(_.toCantonRpcError))
  }
}

object GrpcPartyManagementService {

  /** How this participant's entry for the party admits a party ACS import. */
  private sealed trait ImportTarget extends Product with Serializable
  private object ImportTarget {

    /** Legacy offline party replication: the participant is Onboarding.
      *
      * @param activation
      *   The effective time of the onboarding mapping, empty if it is only proposed.
      */
    final case class Onboarding(activation: Option[EffectiveTime]) extends ImportTarget

    /** HyPR (Hybrid Party Replication): the participant is Freezing, and moves to Onboarding once
      * connected.
      */
    case object Freezing extends ImportTarget
  }

  /** The parameters of a party ACS import, set in the first message of the stream.
    *
    * @param partyIdO
    *   Empty if not provided by the user (backwards compatibility).
    */
  private final case class ImportPartyAcsContext(
      synchronizerId: SynchronizerId,
      partyIdO: Option[PartyId],
      workflowIdPrefix: Option[String],
      contractImportMode: ContractImportMode,
      representativePackageIdOverride: RepresentativePackageIdOverride,
      forceFlags: Set[ImportPartyAcsForceFlag],
  )

  /** [[com.digitalasset.canton.participant.admin.grpc.GrpcPartyManagementService#getHighestOffsetByTimestamp]]
    * computation of offset from timestamp placed in a pure function for unit testing.
    */
  def identifyHighestOffsetByTimestamp(
      requestedTimestamp: CantonTimestamp,
      synchronizerOffsetBeforeOrAtRequestedTimestamp: SynchronizerOffset,
      forceFlag: Boolean,
      cleanSynchronizerTimestamp: CantonTimestamp,
      ledgerEnd: LedgerEnd,
      synchronizerId: SynchronizerId,
  )(implicit
      elc: ErrorLoggingContext
  ): Either[PartyManagementServiceError, (Offset, CantonTimestamp)] = {
    val synchronizerTimestampBeforeOrAtRequestedTimestamp =
      CantonTimestamp(synchronizerOffsetBeforeOrAtRequestedTimestamp.recordTime)
    for {
      // Paranoid check: The DB query for `synchronizerTimestampBeforeOrAtRequestedTimestamp` should never ever have returned a timestamp > requested
      _ <- Either.cond(
        synchronizerTimestampBeforeOrAtRequestedTimestamp <= requestedTimestamp,
        (),
        PartyManagementServiceError.InternalInvariantViolation.Error(
          s"Coding bug: Returned offset record time $synchronizerTimestampBeforeOrAtRequestedTimestamp must be before or at the requested timestamp $requestedTimestamp."
        ),
      )

      // User asked for an unprocessed timestamp without the force flag
      _ <- Either.cond(
        forceFlag || requestedTimestamp <= cleanSynchronizerTimestamp,
        (),
        PartyManagementServiceError.UnprocessedRequestedTimestamp.Error(
          synchronizerId,
          requestedTimestamp,
          cleanSynchronizerTimestamp,
        ),
      )

      offsetAndRecordTimeBeforeOrAtRequestedTimestamp <-
        // Use the ledger end offset only if the requested timestamp is at least
        // the clean synchronizer timestamp which caps the ledger end offset.
        Option
          .when(forceFlag && requestedTimestamp >= cleanSynchronizerTimestamp)(
            ledgerEnd.lastOffset -> cleanSynchronizerTimestamp
          )
          .orElse(
            // Paranoid check: Historical offset must be <= ledger end from the same DB snapshot
            Option.when(
              synchronizerOffsetBeforeOrAtRequestedTimestamp.offset <= ledgerEnd.lastOffset
            )(
              synchronizerOffsetBeforeOrAtRequestedTimestamp.offset -> CantonTimestamp(
                synchronizerOffsetBeforeOrAtRequestedTimestamp.recordTime
              )
            )
          )
          .toRight(
            PartyManagementServiceError.InternalInvariantViolation.Error(
              s"The synchronizer offset ${synchronizerOffsetBeforeOrAtRequestedTimestamp.offset} exceeds the ledger end offset ${ledgerEnd.lastOffset}."
            )
          )
    } yield offsetAndRecordTimeBeforeOrAtRequestedTimestamp
  }
}

private final case class ValidPartyReplicationCommonRequestParams(
    party: PartyId,
    synchronizerId: SynchronizerId,
    beginOffsetExclusive: Offset,
    waitForActivationTimeout: Option[NonNegativeFiniteDuration],
)
