// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.commands

import cats.syntax.either.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.daml.jwt.JwksUrl
import com.daml.ledger.api.v2.admin.command_inspection_service.CommandInspectionServiceGrpc.CommandInspectionServiceStub
import com.daml.ledger.api.v2.admin.command_inspection_service.{
  CommandInspectionServiceGrpc,
  CommandState,
  GetCommandStatusRequest,
  GetCommandStatusResponse,
}
import com.daml.ledger.api.v2.admin.identity_provider_config_service.*
import com.daml.ledger.api.v2.admin.identity_provider_config_service.IdentityProviderConfigServiceGrpc.IdentityProviderConfigServiceStub
import com.daml.ledger.api.v2.admin.object_meta.ObjectMeta
import com.daml.ledger.api.v2.admin.package_management_service
import com.daml.ledger.api.v2.admin.package_management_service.*
import com.daml.ledger.api.v2.admin.package_management_service.PackageManagementServiceGrpc.PackageManagementServiceStub
import com.daml.ledger.api.v2.admin.participant_pruning_service.*
import com.daml.ledger.api.v2.admin.participant_pruning_service.ParticipantPruningServiceGrpc.ParticipantPruningServiceStub
import com.daml.ledger.api.v2.admin.party_management_alpha_service.PartyManagementAlphaServiceGrpc.PartyManagementAlphaServiceStub
import com.daml.ledger.api.v2.admin.party_management_alpha_service.{
  PartyReplicationStatus as LapiPartyReplicationStatus,
  *,
}
import com.daml.ledger.api.v2.admin.party_management_service.*
import com.daml.ledger.api.v2.admin.party_management_service.PartyManagementServiceGrpc.PartyManagementServiceStub
import com.daml.ledger.api.v2.admin.user_management_service.UserManagementServiceGrpc.UserManagementServiceStub
import com.daml.ledger.api.v2.admin.user_management_service.{
  CreateUserRequest,
  CreateUserResponse,
  DeleteUserRequest,
  DeleteUserResponse,
  GetUserRequest,
  GetUserResponse,
  GrantUserRightsRequest,
  GrantUserRightsResponse,
  ListUserRightsRequest,
  ListUserRightsResponse,
  ListUsersRequest,
  ListUsersResponse,
  RevokeUserRightsRequest,
  RevokeUserRightsResponse,
  UpdateUserIdentityProviderIdRequest,
  UpdateUserIdentityProviderIdResponse,
  UpdateUserRequest,
  UpdateUserResponse,
  User,
  UserManagementServiceGrpc,
  Right as UserRight,
}
import com.daml.ledger.api.v2.command_completion_service.CommandCompletionServiceGrpc.CommandCompletionServiceStub
import com.daml.ledger.api.v2.command_completion_service.{
  CommandCompletionServiceGrpc,
  CompletionStreamRequest,
  CompletionStreamResponse,
}
import com.daml.ledger.api.v2.command_service.CommandServiceGrpc.CommandServiceStub
import com.daml.ledger.api.v2.command_service.{
  CommandServiceGrpc,
  SubmitAndWaitForReassignmentRequest,
  SubmitAndWaitForReassignmentResponse,
  SubmitAndWaitForTransactionRequest,
  SubmitAndWaitForTransactionResponse,
}
import com.daml.ledger.api.v2.command_submission_service.CommandSubmissionServiceGrpc.CommandSubmissionServiceStub
import com.daml.ledger.api.v2.command_submission_service.{
  CommandSubmissionServiceGrpc,
  SubmitReassignmentRequest,
  SubmitReassignmentResponse,
  SubmitRequest,
  SubmitResponse,
}
import com.daml.ledger.api.v2.commands.{Command, Commands, DisclosedContract, PrefetchContractKey}
import com.daml.ledger.api.v2.completion.Completion
import com.daml.ledger.api.v2.crypto as lapicrypto
import com.daml.ledger.api.v2.event.CreatedEvent
import com.daml.ledger.api.v2.event_query_service.EventQueryServiceGrpc.EventQueryServiceStub
import com.daml.ledger.api.v2.event_query_service.{
  EventQueryServiceGrpc,
  GetEventsByContractIdRequest,
  GetEventsByContractIdResponse,
}
import com.daml.ledger.api.v2.interactive.interactive_submission_service.InteractiveSubmissionServiceGrpc.InteractiveSubmissionServiceStub
import com.daml.ledger.api.v2.interactive.interactive_submission_service.{
  CostEstimationHints,
  ExecuteSubmissionAndWaitForTransactionRequest,
  ExecuteSubmissionAndWaitForTransactionResponse,
  ExecuteSubmissionAndWaitRequest,
  ExecuteSubmissionAndWaitResponse,
  ExecuteSubmissionRequest,
  ExecuteSubmissionResponse,
  GetPreferredPackagesRequest,
  GetPreferredPackagesResponse,
  HashingSchemeVersion,
  InteractiveSubmissionServiceGrpc,
  MinLedgerTime,
  PackageVettingRequirement,
  PartySignatures,
  PrepareSubmissionRequest,
  PrepareSubmissionResponse,
  PreparedTransaction,
  SinglePartySignatures,
}
import com.daml.ledger.api.v2.package_reference.PriorTopologySerial
import com.daml.ledger.api.v2.package_service.PackageServiceGrpc.PackageServiceStub
import com.daml.ledger.api.v2.package_service.{
  ListVettedPackagesRequest,
  ListVettedPackagesResponse,
  PackageMetadataFilter,
  PackageServiceGrpc,
  TopologyStateFilter,
}
import com.daml.ledger.api.v2.reassignment.{
  AssignedEvent,
  Reassignment,
  ReassignmentEvent,
  UnassignedEvent,
}
import com.daml.ledger.api.v2.reassignment_commands.{
  AssignCommand,
  ReassignmentCommand,
  ReassignmentCommands,
  UnassignCommand,
}
import com.daml.ledger.api.v2.state_service.StateServiceGrpc.StateServiceStub
import com.daml.ledger.api.v2.state_service.{
  ConvertRecordTimeToOffsetRequest,
  ConvertRecordTimeToOffsetResponse,
  GetActiveContractsRequest,
  GetActiveContractsResponse,
  GetConnectedSynchronizersRequest,
  GetConnectedSynchronizersResponse,
  GetLedgerEndRequest,
  GetLedgerEndResponse,
  StateServiceGrpc,
}
import com.daml.ledger.api.v2.testing.time_service.TimeServiceGrpc.TimeServiceStub
import com.daml.ledger.api.v2.testing.time_service.{
  GetTimeRequest,
  GetTimeResponse,
  SetTimeRequest,
  TimeServiceGrpc,
}
import com.daml.ledger.api.v2.topology_transaction.TopologyEvent.Event
import com.daml.ledger.api.v2.topology_transaction.{
  ParticipantAuthorizationAdded,
  TopologyTransaction,
}
import com.daml.ledger.api.v2.transaction.Transaction
import com.daml.ledger.api.v2.transaction_filter.CumulativeFilter.IdentifierFilter
import com.daml.ledger.api.v2.transaction_filter.{
  CumulativeFilter,
  EventFormat,
  Filters,
  InterfaceFilter,
  TemplateFilter,
  TransactionFormat,
  TransactionShape,
  UpdateFormat,
  WildcardFilter,
}
import com.daml.ledger.api.v2.update_service.UpdateServiceGrpc.UpdateServiceStub
import com.daml.ledger.api.v2.update_service.{
  GetUpdateByHashRequest,
  GetUpdateByIdRequest,
  GetUpdateByOffsetRequest,
  GetUpdateResponse,
  GetUpdatesRequest,
  GetUpdatesResponse,
  UpdateServiceGrpc,
}
import com.digitalasset.canton.admin.api.client
import com.digitalasset.canton.admin.api.client.commands.GrpcAdminCommand.{
  CustomClientTimeout,
  DefaultUnboundedTimeout,
  ServerEnforcedTimeout,
  TimeoutType,
}
import com.digitalasset.canton.admin.api.client.commands.LedgerApiCommands.UpdateService.{
  EmptyOrAssignedWrapper,
  EmptyOrUnassignedWrapper,
}
import com.digitalasset.canton.admin.api.client.data.{
  LedgerApiUser,
  ListLedgerApiUsersResult,
  TemplateId,
  UserRights,
}
import com.digitalasset.canton.config.NonNegativeDuration
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.{Signature, SigningPublicKey}
import com.digitalasset.canton.data.{CantonTimestamp, DeduplicationPeriod, Offset}
import com.digitalasset.canton.ledger.client.services.admin.IdentityProviderConfigClient
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.networking.grpc.ForwardingStreamObserver
import com.digitalasset.canton.platform.apiserver.execution.CommandStatus
import com.digitalasset.canton.protocol.LfContractId
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.tea.v1.TrafficServiceGrpc.TrafficServiceStub
import com.digitalasset.canton.tea.v1.{
  GetAccountRequest,
  GetAccountResponse,
  ListAccountsRequest,
  ListAccountsResponse,
  PruneEventsRequest,
  PruneEventsResponse,
  TrafficServiceGrpc,
  UpdateAccountRequest,
  UpdateAccountResponse,
  PruneRequest as TeaPruneRequest,
  PruneResponse as TeaPruneResponse,
}
import com.digitalasset.canton.topology.transaction.ParticipantPermission
import com.digitalasset.canton.topology.transaction.TopologyTransaction.GenericTopologyTransaction
import com.digitalasset.canton.topology.{ParticipantId, Party, PartyId, SynchronizerId}
import com.digitalasset.canton.user.{
  IdentityProviderId,
  IdentityProviderConfig as ApiIdentityProviderConfig,
}
import com.digitalasset.canton.util.BinaryFileUtil
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{
  GrpcServiceInvocationMethod,
  LfPackageId,
  LfPackageName,
  LfPartyId,
  config,
}
import com.google.protobuf.ByteString
import com.google.protobuf.empty.Empty
import com.google.protobuf.field_mask.FieldMask
import io.grpc.*
import io.grpc.stub.StreamObserver
import io.scalaland.chimney.dsl.*

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ScheduledExecutorService
import scala.annotation.nowarn
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

object LedgerApiCommands {

  final val defaultUserId = "CantonConsole"

  object PartyManagementService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = PartyManagementServiceStub

      override def createService(channel: ManagedChannel): PartyManagementServiceStub =
        PartyManagementServiceGrpc.stub(channel)
    }

    final case class AllocateParty(
        partyIdHint: String,
        annotations: Map[String, String],
        identityProviderId: String,
        synchronizerId: Option[SynchronizerId],
        userId: String,
    ) extends BaseCommand[AllocatePartyRequest, AllocatePartyResponse, PartyDetails] {
      override protected def createRequest(): Either[String, AllocatePartyRequest] =
        Right(
          AllocatePartyRequest(
            partyIdHint = partyIdHint,
            localMetadata = Some(ObjectMeta(resourceVersion = "", annotations = annotations)),
            identityProviderId = identityProviderId,
            synchronizerId = synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
            userId = userId,
          )
        )
      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: AllocatePartyRequest,
      ): Future[AllocatePartyResponse] =
        service.allocateParty(request)
      override protected def handleResponse(
          response: AllocatePartyResponse
      ): Either[String, PartyDetails] =
        response.partyDetails.toRight("Party could not be created")
    }

    final case class GenerateExternalPartyTopology(
        synchronizerId: SynchronizerId,
        partyHint: String,
        publicKey: SigningPublicKey,
        localParticipantObservationOnly: Boolean,
        otherConfirmingParticipantIds: Seq[ParticipantId],
        confirmationThreshold: NonNegativeInt,
        observingParticipantIds: Seq[ParticipantId],
        protocolVersion: Option[ProtocolVersion],
    ) extends BaseCommand[
          GenerateExternalPartyTopologyRequest,
          GenerateExternalPartyTopologyResponse,
          client.data.parties.GenerateExternalPartyTopology,
        ] {

      import com.digitalasset.canton.crypto.LedgerApiCryptoConversions.*
      import com.daml.ledger.api.v2

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: GenerateExternalPartyTopologyRequest,
      ): Future[GenerateExternalPartyTopologyResponse] =
        service.generateExternalPartyTopology(request)

      override protected def createRequest(): Either[String, GenerateExternalPartyTopologyRequest] =
        publicKey.toProtoV30.map(serializedPublicKey =>
          GenerateExternalPartyTopologyRequest(
            synchronizer = synchronizerId.toProtoPrimitive,
            partyHint = partyHint,
            publicKey = Some(
              serializedPublicKey
                .into[v2.crypto.SigningPublicKey]
                .withFieldRenamed(_.publicKey, _.keyData)
                .transform
            ),
            localParticipantObservationOnly = localParticipantObservationOnly,
            otherConfirmingParticipantUids =
              otherConfirmingParticipantIds.map(_.uid.toProtoPrimitive),
            confirmationThreshold = confirmationThreshold.value,
            observingParticipantUids = observingParticipantIds.map(_.uid.toProtoPrimitive),
            protocolVersion = protocolVersion.map(_.toProtoPrimitive),
          )
        )

      override protected def handleResponse(
          response: GenerateExternalPartyTopologyResponse
      ): Either[
        String,
        client.data.parties.GenerateExternalPartyTopology,
      ] =
        client.data.parties.GenerateExternalPartyTopology
          .fromProto(response)
          .leftMap(_.message)
    }

    final case class AllocateExternalParty(
        synchronizerId: SynchronizerId,
        transactions: Seq[(GenericTopologyTransaction, Seq[Signature])],
        multiHashSignatures: Seq[Signature],
        synchronize: Boolean,
        identityProviderId: String,
        userId: String,
    ) extends BaseCommand[
          AllocateExternalPartyRequest,
          AllocateExternalPartyResponse,
          AllocateExternalPartyResponse,
        ] {
      import com.digitalasset.canton.validation.ProtoUnvalidated.chimney.*

      override protected def createRequest(): Either[String, AllocateExternalPartyRequest] =
        for {
          onboardingTransactions <- transactions.traverse { case (transaction, signatures) =>
            signatures
              .traverse(_.toProtoV30.transformIntoPartial[lapicrypto.Signature].toEitherString)
              .map(sigs =>
                AllocateExternalPartyRequest.SignedTransaction(
                  transaction.getCryptographicEvidence,
                  sigs,
                )
              )
          }
          multiHashSigs <- multiHashSignatures.traverse(
            _.toProtoV30.transformIntoPartial[lapicrypto.Signature].toEitherString
          )
        } yield AllocateExternalPartyRequest(
          synchronizer = synchronizerId.toProtoPrimitive,
          onboardingTransactions = onboardingTransactions,
          multiHashSignatures = multiHashSigs,
          waitForAllocation = Some(synchronize),
          identityProviderId = identityProviderId,
          userId = userId,
        )
      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: AllocateExternalPartyRequest,
      ): Future[AllocateExternalPartyResponse] =
        service.allocateExternalParty(request)
      override protected def handleResponse(
          response: AllocateExternalPartyResponse
      ): Either[String, AllocateExternalPartyResponse] =
        Right(response)
    }

    final case class Update(
        party: Party,
        annotationsUpdate: Option[Map[String, String]],
        resourceVersionO: Option[String],
        identityProviderId: String,
    ) extends BaseCommand[UpdatePartyDetailsRequest, UpdatePartyDetailsResponse, PartyDetails] {

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: UpdatePartyDetailsRequest,
      ): Future[UpdatePartyDetailsResponse] =
        service.updatePartyDetails(request)

      override protected def createRequest(): Either[String, UpdatePartyDetailsRequest] = {
        val metadata = ObjectMeta(
          annotations = annotationsUpdate.getOrElse(Map.empty),
          resourceVersion = resourceVersionO.getOrElse(""),
        )
        val partyDetails =
          PartyDetails(
            party = party.toProtoPrimitive,
            isLocal = false,
            localMetadata = Some(metadata),
            identityProviderId = identityProviderId,
          )
        val updatePaths =
          annotationsUpdate.fold(Seq.empty[String])(_ => Seq("local_metadata.annotations"))
        val req = UpdatePartyDetailsRequest(
          partyDetails = Some(partyDetails),
          updateMask = Some(FieldMask(paths = updatePaths)),
        )
        Right(req)
      }

      override protected def handleResponse(
          response: UpdatePartyDetailsResponse
      ): Either[String, PartyDetails] =
        response.partyDetails.toRight("Failed to update the party details")

    }

    final case class ListKnownParties(identityProviderId: String, filterParty: String)
        extends BaseCommand[ListKnownPartiesRequest, ListKnownPartiesResponse, Seq[
          PartyDetails
        ]] {
      override protected def createRequest(): Either[String, ListKnownPartiesRequest] =
        Right(
          ListKnownPartiesRequest(
            pageToken = "",
            pageSize = 0,
            identityProviderId = identityProviderId,
            filterParty = filterParty,
          )
        )
      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: ListKnownPartiesRequest,
      ): Future[ListKnownPartiesResponse] =
        service.listKnownParties(request)
      override protected def handleResponse(
          response: ListKnownPartiesResponse
      ): Either[String, Seq[PartyDetails]] =
        Right(response.partyDetails)
    }

    final case class GetParties(
        parties: Seq[PartyId],
        identityProviderId: String,
        failOnNotFound: Boolean,
    ) extends BaseCommand[GetPartiesRequest, GetPartiesResponse, Map[PartyId, PartyDetails]] {

      override protected def createRequest(): Either[String, GetPartiesRequest] =
        Right(
          GetPartiesRequest(
            parties = parties.map(_.toProtoPrimitive),
            identityProviderId = identityProviderId,
          )
        )

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: GetPartiesRequest,
      ): Future[GetPartiesResponse] = service.getParties(request)

      override protected def handleResponse(
          response: GetPartiesResponse
      ): Either[String, Map[PartyId, PartyDetails]] = {
        val result =
          response.partyDetails.map(d => (PartyId.tryFromProtoPrimitive(d.party), d)).toMap
        if (failOnNotFound) {
          val notFound = parties.toSet -- result.keySet
          Either.cond(
            notFound.isEmpty,
            result,
            s"The following parties were not found on the Ledger API: $notFound",
          )
        } else Right(result)
      }
    }

    final case class UpdateIdp(
        party: PartyId,
        sourceIdentityProviderId: String,
        targetIdentityProviderId: String,
    ) extends BaseCommand[
          UpdatePartyIdentityProviderIdRequest,
          UpdatePartyIdentityProviderIdResponse,
          Unit,
        ] {

      override protected def submitRequest(
          service: PartyManagementServiceStub,
          request: UpdatePartyIdentityProviderIdRequest,
      ): Future[UpdatePartyIdentityProviderIdResponse] =
        service.updatePartyIdentityProviderId(request)

      override protected def createRequest(): Either[String, UpdatePartyIdentityProviderIdRequest] =
        Right(
          UpdatePartyIdentityProviderIdRequest(
            party = party.toProtoPrimitive,
            sourceIdentityProviderId = sourceIdentityProviderId,
            targetIdentityProviderId = targetIdentityProviderId,
          )
        )

      override protected def handleResponse(
          response: UpdatePartyIdentityProviderIdResponse
      ): Either[String, Unit] = Either.unit

    }

  }

  object PartyManagementAlphaService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = PartyManagementAlphaServiceStub

      override def createService(channel: ManagedChannel): PartyManagementAlphaServiceStub =
        PartyManagementAlphaServiceGrpc.stub(channel)
    }

    final case class GetAddPartyStatus(
        partyId: PartyId,
        synchronizerId: SynchronizerId,
        targetParticipantId: ParticipantId,
    ) extends BaseCommand[
          GetAddPartyStatusRequest,
          GetAddPartyStatusResponse,
          LapiPartyReplicationStatus,
        ] {

      override protected def createRequest(): Either[String, GetAddPartyStatusRequest] =
        Right(
          GetAddPartyStatusRequest(
            partyId.toProtoPrimitive,
            synchronizerId.toProtoPrimitive,
            targetParticipantId.uid.toProtoPrimitive,
          )
        )

      override protected def submitRequest(
          service: PartyManagementAlphaServiceStub,
          request: GetAddPartyStatusRequest,
      ): Future[GetAddPartyStatusResponse] = service.getAddPartyStatus(request)

      override protected def handleResponse(
          response: GetAddPartyStatusResponse
      ): Either[String, LapiPartyReplicationStatus] =
        ProtoConverter
          .required("status", response.status)
          .leftMap(_.toString)
    }

    final case class GeneratePartyTopologyUpdate(
        partyId: PartyId,
        synchronizerId: SynchronizerId,
        targetParticipantId: ParticipantId,
        participantPermission: ParticipantPermission,
    ) extends BaseCommand[
          GeneratePartyTopologyUpdateRequest,
          GeneratePartyTopologyUpdateResponse,
          GeneratePartyTopologyUpdateResponse,
        ] {
      override protected def createRequest(): Either[String, GeneratePartyTopologyUpdateRequest] =
        Right(
          GeneratePartyTopologyUpdateRequest(
            partyId.toProtoPrimitive,
            synchronizerId.toProtoPrimitive,
            targetParticipantId.uid.toProtoPrimitive,
            participantPermission match {
              case ParticipantPermission.Observation =>
                com.daml.ledger.api.v2.state_service.ParticipantPermission.PARTICIPANT_PERMISSION_OBSERVATION
              case ParticipantPermission.Confirmation =>
                com.daml.ledger.api.v2.state_service.ParticipantPermission.PARTICIPANT_PERMISSION_CONFIRMATION
              case ParticipantPermission.Submission =>
                com.daml.ledger.api.v2.state_service.ParticipantPermission.PARTICIPANT_PERMISSION_SUBMISSION
            },
          )
        )

      override protected def submitRequest(
          service: PartyManagementAlphaServiceStub,
          request: GeneratePartyTopologyUpdateRequest,
      ): Future[GeneratePartyTopologyUpdateResponse] =
        service.generatePartyTopologyUpdate(request)

      override protected def handleResponse(
          response: GeneratePartyTopologyUpdateResponse
      ): Either[String, GeneratePartyTopologyUpdateResponse] = Right(response)
    }

    final case class AuthorizePartyUpdate(
        partyToParticipantTopologyTransaction: ByteString,
        signatures: Seq[Signature],
        synchronizerId: SynchronizerId,
        userId: String,
        identityProviderId: String,
    ) extends BaseCommand[
          AuthorizePartyUpdateRequest,
          AuthorizePartyUpdateResponse,
          Unit,
        ] {
      import com.digitalasset.canton.validation.ProtoUnvalidated.chimney.*

      override protected def createRequest(): Either[String, AuthorizePartyUpdateRequest] =
        signatures
          .traverse(_.toProtoV30.transformIntoPartial[lapicrypto.Signature].toEitherString)
          .map(sigs =>
            AuthorizePartyUpdateRequest(
              synchronizerId.toProtoPrimitive,
              partyToParticipantTopologyTransaction,
              sigs,
              userId,
              identityProviderId,
            )
          )

      override protected def submitRequest(
          service: PartyManagementAlphaServiceStub,
          request: AuthorizePartyUpdateRequest,
      ): Future[AuthorizePartyUpdateResponse] =
        service.authorizePartyUpdate(request)

      override protected def handleResponse(
          response: AuthorizePartyUpdateResponse
      ): Either[String, Unit] = Either.unit
    }

  }

  object PackageService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = PackageServiceStub

      override def createService(channel: ManagedChannel): PackageServiceStub =
        PackageServiceGrpc.stub(channel)
    }

    final case class ListVettedPackages(
        packageIds: Seq[LfPackageId],
        packageNamePrefixes: Seq[String],
        participantIds: Seq[ParticipantId],
        synchronizerIds: Seq[SynchronizerId],
        pageToken: Option[String],
        pageSize: Int,
    ) extends BaseCommand[
          ListVettedPackagesRequest,
          ListVettedPackagesResponse,
          ListVettedPackagesResponse,
        ] {

      override protected def createRequest(): Either[String, ListVettedPackagesRequest] =
        Right(
          ListVettedPackagesRequest(
            packageMetadataFilter =
              Option.unless(packageIds.isEmpty && packageNamePrefixes.isEmpty) {
                PackageMetadataFilter(
                  packageIds = packageIds,
                  packageNamePrefixes = packageNamePrefixes,
                )
              },
            topologyStateFilter = Option.unless(
              participantIds.isEmpty && synchronizerIds.isEmpty
            ) {
              TopologyStateFilter(
                participantIds = participantIds.map(_.uid.toProtoPrimitive),
                synchronizerIds = synchronizerIds.map(_.uid.toProtoPrimitive),
              )
            },
            pageToken = pageToken.getOrElse(""),
            pageSize = pageSize,
          )
        )

      override protected def submitRequest(
          service: PackageServiceStub,
          request: ListVettedPackagesRequest,
      ): Future[ListVettedPackagesResponse] =
        service.listVettedPackages(request)

      override protected def handleResponse(
          response: ListVettedPackagesResponse
      ): Either[String, ListVettedPackagesResponse] =
        Right(response)
    }
  }

  object PackageManagementService {

    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = PackageManagementServiceStub
      override def createService(channel: ManagedChannel): PackageManagementServiceStub =
        PackageManagementServiceGrpc.stub(channel)
    }

    final case class UploadDarFile(darPath: String, synchronizerId: Option[SynchronizerId])
        extends BaseCommand[UploadDarFileRequest, UploadDarFileResponse, Unit] {

      override protected def createRequest(): Either[String, UploadDarFileRequest] =
        for {
          bytes <- BinaryFileUtil.readByteStringFromFile(darPath)
        } yield UploadDarFileRequest(
          bytes,
          submissionId = "",
          vettingChange = UploadDarFileRequest.VettingChange.VETTING_CHANGE_VET_ALL_PACKAGES,
          synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
        )
      override protected def submitRequest(
          service: PackageManagementServiceStub,
          request: UploadDarFileRequest,
      ): Future[UploadDarFileResponse] =
        service.uploadDarFile(request)
      override protected def handleResponse(response: UploadDarFileResponse): Either[String, Unit] =
        Either.unit

      // package upload time might take long if it is a big package
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ValidateDarFile(darPath: String, synchronizerId: Option[SynchronizerId])
        extends BaseCommand[ValidateDarFileRequest, ValidateDarFileResponse, Unit] {

      override protected def createRequest(): Either[String, ValidateDarFileRequest] =
        for {
          bytes <- BinaryFileUtil.readByteStringFromFile(darPath)
        } yield ValidateDarFileRequest(
          bytes,
          submissionId = "",
          synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
        )

      override protected def submitRequest(
          service: PackageManagementServiceStub,
          request: ValidateDarFileRequest,
      ): Future[ValidateDarFileResponse] =
        service.validateDarFile(request)
      override protected def handleResponse(
          response: ValidateDarFileResponse
      ): Either[String, Unit] = Either.unit

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class ListKnownPackages(limit: PositiveInt)
        extends BaseCommand[ListKnownPackagesRequest, ListKnownPackagesResponse, Seq[
          PackageDetails
        ]] {

      override protected def createRequest(): Either[String, ListKnownPackagesRequest] = Right(
        ListKnownPackagesRequest()
      )

      override protected def submitRequest(
          service: PackageManagementServiceStub,
          request: ListKnownPackagesRequest,
      ): Future[ListKnownPackagesResponse] =
        service.listKnownPackages(request)

      override protected def handleResponse(
          response: ListKnownPackagesResponse
      ): Either[String, Seq[PackageDetails]] =
        Right(response.packageDetails.take(limit.value))
    }

    final case class UpdateVettedPackages(
        addOrUpdate: Seq[VettedPackagesChange.Vet],
        remove: Seq[VettedPackagesRef],
        dryRun: Boolean,
        synchronizerId: Option[SynchronizerId],
        expectedPriorTopologySerial: Option[PriorTopologySerial],
        forceFlags: Seq[package_management_service.UpdateVettedPackagesForceFlag],
    ) extends BaseCommand[
          UpdateVettedPackagesRequest,
          UpdateVettedPackagesResponse,
          UpdateVettedPackagesResponse,
        ] {

      override protected def createRequest(): Either[String, UpdateVettedPackagesRequest] = {
        val unvetOps = remove.map { vettedPackagesRef =>
          package_management_service.VettedPackagesChange.Unvet(packages = Seq(vettedPackagesRef))
        }

        val changes = addOrUpdate.map(vetOp =>
          package_management_service.VettedPackagesChange(
            package_management_service.VettedPackagesChange.Operation.Vet(vetOp)
          )
        ) ++ unvetOps.map(unvetOp =>
          package_management_service.VettedPackagesChange(
            package_management_service.VettedPackagesChange.Operation.Unvet(unvetOp)
          )
        )

        Right(
          UpdateVettedPackagesRequest(
            changes = changes,
            dryRun = dryRun,
            synchronizerId = synchronizerId.map(_.uid.toProtoPrimitive).getOrElse(""),
            expectedTopologySerial = expectedPriorTopologySerial,
            updateVettedPackagesForceFlags = forceFlags,
          )
        )
      }

      override protected def submitRequest(
          service: PackageManagementServiceStub,
          request: UpdateVettedPackagesRequest,
      ): Future[UpdateVettedPackagesResponse] =
        service.updateVettedPackages(request)

      override protected def handleResponse(
          response: UpdateVettedPackagesResponse
      ): Either[String, UpdateVettedPackagesResponse] =
        Right(response)
    }
  }

  object CommandInspectionService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = CommandInspectionServiceStub

      override def createService(channel: ManagedChannel): CommandInspectionServiceStub =
        CommandInspectionServiceGrpc.stub(channel)
    }

    final case class GetCommandStatus(commandIdPrefix: String, state: CommandState, limit: Int)
        extends BaseCommand[GetCommandStatusRequest, GetCommandStatusResponse, Seq[CommandStatus]] {
      override protected def createRequest(): Either[String, GetCommandStatusRequest] = Right(
        GetCommandStatusRequest(commandIdPrefix = commandIdPrefix, state = state, limit = limit)
      )

      override protected def submitRequest(
          service: CommandInspectionServiceStub,
          request: GetCommandStatusRequest,
      ): Future[GetCommandStatusResponse] = service.getCommandStatus(request)

      override protected def handleResponse(
          response: GetCommandStatusResponse
      ): Either[String, Seq[CommandStatus]] =
        response.commandStatus.traverse(CommandStatus.fromProto).leftMap(_.message)
    }
  }

  object ParticipantPruningService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = ParticipantPruningServiceStub
      override def createService(channel: ManagedChannel): ParticipantPruningServiceStub =
        ParticipantPruningServiceGrpc.stub(channel)

      // all pruning commands will take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class Prune(pruneUpTo: Long) extends BaseCommand[PruneRequest, PruneResponse, Unit] {

      override def timeoutType: TimeoutType =
        DefaultUnboundedTimeout // pruning can take a very long time

      override protected def createRequest(): Either[String, PruneRequest] =
        Right(
          PruneRequest(
            pruneUpTo,
            submissionId = "",
            // canton always prunes divulged contracts both in the ledger api index-db and in canton stores
            pruneAllDivulgedContracts = true,
          )
        )

      override protected def submitRequest(
          service: ParticipantPruningServiceStub,
          request: PruneRequest,
      ): Future[PruneResponse] =
        service.prune(request)

      override protected def handleResponse(response: PruneResponse): Either[String, Unit] =
        Either.unit
    }
  }

  object Users {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = UserManagementServiceStub

      override def createService(channel: ManagedChannel): UserManagementServiceStub =
        UserManagementServiceGrpc.stub(channel)
    }

    trait HasRights {
      def actAs: Set[LfPartyId]
      def readAs: Set[LfPartyId]
      def executeAs: Set[LfPartyId]
      def participantAdmin: Boolean
      def identityProviderAdmin: Boolean
      def readAsAnyParty: Boolean
      def executeAsAnyParty: Boolean
      def actAsAnyParty: Boolean
      def debitTrafficFrom: Set[String]
      def debitTrafficFromAnyAccount: Boolean

      protected def getRights: Seq[UserRight] =
        actAs.toSeq.map(x => UserRight.defaultInstance.withCanActAs(UserRight.CanActAs(x))) ++
          readAs.toSeq.map(x => UserRight.defaultInstance.withCanReadAs(UserRight.CanReadAs(x))) ++
          executeAs.toSeq
            .map(UserRight.CanExecuteAs.apply)
            .map(UserRight.defaultInstance.withCanExecuteAs) ++
          (if (participantAdmin)
             Seq(UserRight.defaultInstance.withParticipantAdmin(UserRight.ParticipantAdmin()))
           else Seq()) ++
          (if (identityProviderAdmin)
             Seq(
               UserRight.defaultInstance
                 .withIdentityProviderAdmin(UserRight.IdentityProviderAdmin())
             )
           else Seq()) ++
          (if (readAsAnyParty)
             Seq(UserRight.defaultInstance.withCanReadAsAnyParty(UserRight.CanReadAsAnyParty()))
           else Seq()) ++
          (if (executeAsAnyParty)
             Seq(
               UserRight.defaultInstance.withCanExecuteAsAnyParty(UserRight.CanExecuteAsAnyParty())
             )
           else Seq()) ++
          (if (actAsAnyParty)
             Seq(
               UserRight.defaultInstance.withCanActAsAnyParty(UserRight.CanActAsAnyParty())
             )
           else Seq()) ++
          debitTrafficFrom.toSeq
            .map(UserRight.CanDebitTrafficFrom.apply)
            .map(UserRight.defaultInstance.withCanDebitTrafficFrom) ++
          (if (debitTrafficFromAnyAccount)
             Seq(
               UserRight.defaultInstance.withCanDebitTrafficFromAnyAccount(
                 UserRight.CanDebitTrafficFromAnyAccount()
               )
             )
           else Seq())
    }

    final case class Create(
        id: String,
        actAs: Set[LfPartyId],
        primaryParty: Option[LfPartyId],
        readAs: Set[LfPartyId],
        participantAdmin: Boolean,
        identityProviderAdmin: Boolean,
        isDeactivated: Boolean,
        annotations: Map[String, String],
        identityProviderId: String,
        primaryPartyAuthentication: Boolean,
        readAsAnyParty: Boolean,
        executeAs: Set[LfPartyId],
        executeAsAnyParty: Boolean,
        actAsAnyParty: Boolean,
        debitTrafficFrom: Set[String],
        debitTrafficFromAnyAccount: Boolean,
    ) extends BaseCommand[CreateUserRequest, CreateUserResponse, LedgerApiUser]
        with HasRights {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: CreateUserRequest,
      ): Future[CreateUserResponse] =
        service.createUser(request)

      override protected def createRequest(): Either[String, CreateUserRequest] = Right(
        CreateUserRequest(
          user = Some(
            User(
              id = id,
              primaryParty = primaryParty.getOrElse(""),
              isDeactivated = isDeactivated,
              metadata = Some(ObjectMeta(resourceVersion = "", annotations = annotations)),
              identityProviderId = identityProviderId,
              primaryPartyAuthentication = primaryPartyAuthentication,
            )
          ),
          rights = getRights,
        )
      )

      override protected def handleResponse(
          response: CreateUserResponse
      ): Either[String, LedgerApiUser] =
        ProtoConverter
          .parseRequired(LedgerApiUser.fromProtoV0, "user", response.user)
          .leftMap(_.toString)

    }

    final case class Update(
        id: String,
        primaryPartyUpdate: Option[Option[PartyId]],
        isDeactivatedUpdate: Option[Boolean],
        annotationsUpdate: Option[Map[String, String]],
        resourceVersionO: Option[String],
        identityProviderId: String,
        primaryPartyAuthenticationUpdate: Option[Boolean],
    ) extends BaseCommand[UpdateUserRequest, UpdateUserResponse, LedgerApiUser] {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: UpdateUserRequest,
      ): Future[UpdateUserResponse] =
        service.updateUser(request)

      override protected def createRequest(): Either[String, UpdateUserRequest] = {
        val user = User(
          id = id,
          primaryParty = primaryPartyUpdate.fold("")(_.fold("")(_.toProtoPrimitive)),
          isDeactivated = isDeactivatedUpdate.getOrElse(false),
          metadata = Some(
            ObjectMeta(
              annotations = annotationsUpdate.getOrElse(Map.empty),
              resourceVersion = resourceVersionO.getOrElse(""),
            )
          ),
          identityProviderId = identityProviderId,
          primaryPartyAuthentication = primaryPartyAuthenticationUpdate.getOrElse(false),
        )
        val updatePaths: Seq[String] = Seq(
          primaryPartyUpdate.map(_ => "primary_party"),
          isDeactivatedUpdate.map(_ => "is_deactivated"),
          annotationsUpdate.map(_ => "metadata.annotations"),
          primaryPartyAuthenticationUpdate.map(_ => "primary_party_authentication"),
        ).flatten
        Right(
          UpdateUserRequest(
            user = Some(user),
            updateMask = Some(FieldMask(paths = updatePaths)),
          )
        )
      }

      override protected def handleResponse(
          response: UpdateUserResponse
      ): Either[String, LedgerApiUser] =
        ProtoConverter
          .parseRequired(LedgerApiUser.fromProtoV0, "user", response.user)
          .leftMap(_.toString)

    }

    final case class Get(
        id: String,
        identityProviderId: String,
    ) extends BaseCommand[GetUserRequest, GetUserResponse, LedgerApiUser] {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: GetUserRequest,
      ): Future[GetUserResponse] =
        service.getUser(request)

      override protected def createRequest(): Either[String, GetUserRequest] = Right(
        GetUserRequest(
          userId = id,
          identityProviderId = identityProviderId,
        )
      )

      override protected def handleResponse(
          response: GetUserResponse
      ): Either[String, LedgerApiUser] =
        ProtoConverter
          .parseRequired(LedgerApiUser.fromProtoV0, "user", response.user)
          .leftMap(_.toString)

    }

    final case class Delete(
        id: String,
        identityProviderId: String,
    ) extends BaseCommand[DeleteUserRequest, DeleteUserResponse, Unit] {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: DeleteUserRequest,
      ): Future[DeleteUserResponse] =
        service.deleteUser(request)

      override protected def createRequest(): Either[String, DeleteUserRequest] = Right(
        DeleteUserRequest(
          userId = id,
          identityProviderId = identityProviderId,
        )
      )

      override protected def handleResponse(response: DeleteUserResponse): Either[String, Unit] =
        Either.unit

    }

    final case class UpdateIdp(
        id: String,
        sourceIdentityProviderId: String,
        targetIdentityProviderId: String,
    ) extends BaseCommand[
          UpdateUserIdentityProviderIdRequest,
          UpdateUserIdentityProviderIdResponse,
          Unit,
        ] {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: UpdateUserIdentityProviderIdRequest,
      ): Future[UpdateUserIdentityProviderIdResponse] =
        service.updateUserIdentityProviderId(request)

      override protected def createRequest(): Either[String, UpdateUserIdentityProviderIdRequest] =
        Right(
          UpdateUserIdentityProviderIdRequest(
            userId = id,
            sourceIdentityProviderId = sourceIdentityProviderId,
            targetIdentityProviderId = targetIdentityProviderId,
          )
        )

      override protected def handleResponse(
          response: UpdateUserIdentityProviderIdResponse
      ): Either[String, Unit] = Either.unit

    }

    final case class List(
        filterUser: String,
        pageToken: String,
        pageSize: Int,
        identityProviderId: String,
    ) extends BaseCommand[ListUsersRequest, ListUsersResponse, ListLedgerApiUsersResult] {

      override protected def submitRequest(
          service: UserManagementServiceStub,
          request: ListUsersRequest,
      ): Future[ListUsersResponse] =
        service.listUsers(request)

      override protected def createRequest(): Either[String, ListUsersRequest] = Right(
        ListUsersRequest(
          pageToken = pageToken,
          pageSize = pageSize,
          identityProviderId = identityProviderId,
        )
      )

      override protected def handleResponse(
          response: ListUsersResponse
      ): Either[String, ListLedgerApiUsersResult] =
        ListLedgerApiUsersResult.fromProtoV0(response, filterUser).leftMap(_.toString)

    }

    object Rights {
      final case class Grant(
          id: String,
          actAs: Set[LfPartyId],
          readAs: Set[LfPartyId],
          executeAs: Set[LfPartyId],
          participantAdmin: Boolean,
          identityProviderAdmin: Boolean,
          identityProviderId: String,
          readAsAnyParty: Boolean,
          executeAsAnyParty: Boolean,
          actAsAnyParty: Boolean,
          debitTrafficFrom: Set[String],
          debitTrafficFromAnyAccount: Boolean,
      ) extends BaseCommand[GrantUserRightsRequest, GrantUserRightsResponse, UserRights]
          with HasRights {

        override protected def submitRequest(
            service: UserManagementServiceStub,
            request: GrantUserRightsRequest,
        ): Future[GrantUserRightsResponse] =
          service.grantUserRights(request)

        override protected def createRequest(): Either[String, GrantUserRightsRequest] = Right(
          GrantUserRightsRequest(
            userId = id,
            rights = getRights,
            identityProviderId = identityProviderId,
          )
        )

        override protected def handleResponse(
            response: GrantUserRightsResponse
        ): Either[String, UserRights] =
          UserRights.fromProtoV0(response.newlyGrantedRights).leftMap(_.toString)

      }

      final case class Revoke(
          id: String,
          actAs: Set[LfPartyId],
          readAs: Set[LfPartyId],
          executeAs: Set[LfPartyId],
          participantAdmin: Boolean,
          identityProviderAdmin: Boolean,
          identityProviderId: String,
          readAsAnyParty: Boolean,
          executeAsAnyParty: Boolean,
          actAsAnyParty: Boolean,
          debitTrafficFrom: Set[String],
          debitTrafficFromAnyAccount: Boolean,
      ) extends BaseCommand[RevokeUserRightsRequest, RevokeUserRightsResponse, UserRights]
          with HasRights {

        override protected def submitRequest(
            service: UserManagementServiceStub,
            request: RevokeUserRightsRequest,
        ): Future[RevokeUserRightsResponse] =
          service.revokeUserRights(request)

        override protected def createRequest(): Either[String, RevokeUserRightsRequest] = Right(
          RevokeUserRightsRequest(
            userId = id,
            rights = getRights,
            identityProviderId = identityProviderId,
          )
        )

        override protected def handleResponse(
            response: RevokeUserRightsResponse
        ): Either[String, UserRights] =
          UserRights.fromProtoV0(response.newlyRevokedRights).leftMap(_.toString)

      }

      final case class List(id: String, identityProviderId: String)
          extends BaseCommand[ListUserRightsRequest, ListUserRightsResponse, UserRights] {

        override protected def submitRequest(
            service: UserManagementServiceStub,
            request: ListUserRightsRequest,
        ): Future[ListUserRightsResponse] =
          service.listUserRights(request)

        override protected def createRequest(): Either[String, ListUserRightsRequest] = Right(
          ListUserRightsRequest(userId = id, identityProviderId = identityProviderId)
        )

        override protected def handleResponse(
            response: ListUserRightsResponse
        ): Either[String, UserRights] =
          UserRights.fromProtoV0(response.rights).leftMap(_.toString)

      }

    }

  }

  object IdentityProviderConfigs {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = IdentityProviderConfigServiceStub

      override def createService(channel: ManagedChannel): IdentityProviderConfigServiceStub =
        IdentityProviderConfigServiceGrpc.stub(channel)
    }

    final case class Create(
        identityProviderId: IdentityProviderId.Id,
        isDeactivated: Boolean = false,
        jwksUrl: JwksUrl,
        issuer: String,
        audience: Option[String],
    ) extends BaseCommand[
          CreateIdentityProviderConfigRequest,
          CreateIdentityProviderConfigResponse,
          IdentityProviderConfig,
        ] {

      override protected def submitRequest(
          service: IdentityProviderConfigServiceStub,
          request: CreateIdentityProviderConfigRequest,
      ): Future[CreateIdentityProviderConfigResponse] =
        service.createIdentityProviderConfig(request)

      override protected def createRequest(): Either[String, CreateIdentityProviderConfigRequest] =
        Right(
          CreateIdentityProviderConfigRequest(
            Some(
              IdentityProviderConfig(
                identityProviderId = identityProviderId.value,
                isDeactivated = isDeactivated,
                issuer = issuer,
                jwksUrl = jwksUrl.value,
                audience = audience.getOrElse(""),
              )
            )
          )
        )

      override protected def handleResponse(
          response: CreateIdentityProviderConfigResponse
      ): Either[String, IdentityProviderConfig] =
        response.identityProviderConfig.toRight("config could not be created")
    }

    final case class Update(
        identityProviderConfig: ApiIdentityProviderConfig,
        updateMask: FieldMask,
    ) extends BaseCommand[
          UpdateIdentityProviderConfigRequest,
          UpdateIdentityProviderConfigResponse,
          IdentityProviderConfig,
        ] {

      override protected def submitRequest(
          service: IdentityProviderConfigServiceStub,
          request: UpdateIdentityProviderConfigRequest,
      ): Future[UpdateIdentityProviderConfigResponse] =
        service.updateIdentityProviderConfig(request)

      override protected def createRequest(): Either[String, UpdateIdentityProviderConfigRequest] =
        Right(
          UpdateIdentityProviderConfigRequest(
            identityProviderConfig =
              Some(IdentityProviderConfigClient.toProtoConfig(identityProviderConfig)),
            Some(updateMask),
          )
        )

      override protected def handleResponse(
          response: UpdateIdentityProviderConfigResponse
      ): Either[String, IdentityProviderConfig] =
        response.identityProviderConfig.toRight("config could not be updated")
    }

    final case class Delete(identityProviderId: IdentityProviderId)
        extends BaseCommand[
          DeleteIdentityProviderConfigRequest,
          DeleteIdentityProviderConfigResponse,
          Unit,
        ] {

      override protected def submitRequest(
          service: IdentityProviderConfigServiceStub,
          request: DeleteIdentityProviderConfigRequest,
      ): Future[DeleteIdentityProviderConfigResponse] =
        service.deleteIdentityProviderConfig(request)

      override protected def createRequest(): Either[String, DeleteIdentityProviderConfigRequest] =
        Right(
          DeleteIdentityProviderConfigRequest(identityProviderId =
            identityProviderId.toRequestString
          )
        )

      override protected def handleResponse(
          response: DeleteIdentityProviderConfigResponse
      ): Either[String, Unit] =
        Either.unit
    }

    final case class Get(identityProviderId: IdentityProviderId)
        extends BaseCommand[
          GetIdentityProviderConfigRequest,
          GetIdentityProviderConfigResponse,
          IdentityProviderConfig,
        ] {

      override protected def submitRequest(
          service: IdentityProviderConfigServiceStub,
          request: GetIdentityProviderConfigRequest,
      ): Future[GetIdentityProviderConfigResponse] =
        service.getIdentityProviderConfig(request)

      override protected def createRequest(): Either[String, GetIdentityProviderConfigRequest] =
        Right(
          GetIdentityProviderConfigRequest(identityProviderId.toRequestString)
        )

      override protected def handleResponse(
          response: GetIdentityProviderConfigResponse
      ): Either[String, IdentityProviderConfig] =
        Right(response.getIdentityProviderConfig)
    }

    final case class List()
        extends BaseCommand[
          ListIdentityProviderConfigsRequest,
          ListIdentityProviderConfigsResponse,
          Seq[IdentityProviderConfig],
        ] {

      override protected def submitRequest(
          service: IdentityProviderConfigServiceStub,
          request: ListIdentityProviderConfigsRequest,
      ): Future[ListIdentityProviderConfigsResponse] =
        service.listIdentityProviderConfigs(request)

      override protected def createRequest(): Either[String, ListIdentityProviderConfigsRequest] =
        Right(
          ListIdentityProviderConfigsRequest()
        )

      override protected def handleResponse(
          response: ListIdentityProviderConfigsResponse
      ): Either[String, Seq[IdentityProviderConfig]] =
        Right(response.identityProviderConfigs)
    }

  }

  object UpdateService {

    sealed trait UpdateWrapper {
      def commandId: Option[String]
      def updateId: String
      def paidTrafficCost: Option[Long]

      def isUnassignment = this match {
        case _: UnassignedWrapper => true
        case _ => false
      }
      def createEvents: Iterator[CreatedEvent] =
        this match {
          case UpdateService.TransactionWrapper(t) => t.events.iterator.map(_.getCreated)
          case u: UpdateService.AssignedWrapper => u.events.iterator.flatMap(_.createdEvent)
          case _: UpdateService.UnassignedWrapper => Iterator.empty
          case _: UpdateService.TopologyTransactionWrapper => Iterator.empty
        }

      def synchronizerId: String
    }
    final case class TransactionWrapper(transaction: Transaction) extends UpdateWrapper {
      override def updateId: String = transaction.updateId
      override def commandId: Option[String] = Some(transaction.commandId)

      override def paidTrafficCost: Option[Long] = transaction.paidTrafficCost

      override def synchronizerId: String = transaction.synchronizerId
    }
    final case class TopologyTransactionWrapper(topologyTransaction: TopologyTransaction)
        extends UpdateWrapper {
      override def updateId: String = topologyTransaction.updateId
      override def commandId: Option[String] = None

      override def paidTrafficCost: Option[Long] = None

      override def synchronizerId: String = topologyTransaction.synchronizerId

      def participantAuthorizationAdded: Seq[ParticipantAuthorizationAdded] =
        topologyTransaction.events.map(_.event).collect {
          case Event.ParticipantAuthorizationAdded(added) => added
        }
    }
    sealed trait ReassignmentWrapper extends UpdateWrapper {
      override def updateId: String = reassignment.updateId
      override def commandId: Option[String] = Some(reassignment.commandId)

      override def paidTrafficCost: Option[Long] = reassignment.paidTrafficCost

      def reassignment: Reassignment
    }

    object ReassignmentWrapper {
      def apply(reassignment: Reassignment): ReassignmentWrapper =
        reassignment.events match {
          case ReassignmentEvent(ReassignmentEvent.Event.Assigned(head)) +: tail =>
            AssignedWrapper(
              reassignment,
              head +: validateRest(head, tail, _.event.assigned),
            )
          case ReassignmentEvent(ReassignmentEvent.Event.Unassigned(head)) +: tail =>
            UnassignedWrapper(
              reassignment,
              head +: validateRest(head, tail, _.event.unassigned),
            )
          case _ =>
            throw new IllegalStateException(
              s"Invalid reassignment events: ${reassignment.events}"
            )
        }

      // Fields shared by AssignedEvent and UnassignedEvent that must be invariant with a batch.
      private type ValidatableEvent = {
        val source: String; val target: String; val reassignmentId: String
      }

      import scala.language.reflectiveCalls
      private def validateRest[E <: ValidatableEvent](
          first: E,
          rest: Seq[ReassignmentEvent],
          getEvent: ReassignmentEvent => Option[E],
      ): Seq[E] = rest match {
        case hd +: tl =>
          getEvent(hd) match {
            case Some(e) =>
              if (
                e.reassignmentId != first.reassignmentId ||
                e.source != first.source ||
                e.target != first.target
              ) throw new IllegalStateException(s"Invalid event batch elements: $first vs $e")
              e +: validateRest(first, tl, getEvent)
            case None => throw new IllegalStateException(s"Inconsistent event type: $hd")
          }
        case _ => Seq.empty
      }
    }

    sealed trait EmptyOrAssignedWrapper {
      def updateId: String

      def reassignment: Reassignment

      def synchronizerId: String

      final def assignedWrapper: AssignedWrapper = this match {
        case w: AssignedWrapper => w
        case _: EmptyReassignmentWrapper =>
          throw new IllegalStateException("Reassignment was empty")
      }
    }
    object EmptyOrAssignedWrapper {
      def apply(
          reassignment: Reassignment,
          synchronizerId: SynchronizerId,
      ): EmptyOrAssignedWrapper =
        if (reassignment.events.isEmpty)
          EmptyReassignmentWrapper(reassignment, synchronizerId.toProtoPrimitive)
        else
          ReassignmentWrapper(reassignment) match {
            case a: AssignedWrapper => a
            case invalid =>
              throw new IllegalStateException(s"Invalid reassignment wrapper: $invalid")
          }
    }

    sealed trait EmptyOrUnassignedWrapper {
      def updateId: String

      def reassignment: Reassignment

      def synchronizerId: String

      final def unassignedWrapper: UnassignedWrapper = this match {
        case w: UnassignedWrapper => w
        case _: EmptyReassignmentWrapper =>
          throw new IllegalStateException("Reassignment was empty")
      }
    }
    object EmptyOrUnassignedWrapper {
      def apply(
          reassignment: Reassignment,
          synchronizerId: SynchronizerId,
      ): EmptyOrUnassignedWrapper =
        if (reassignment.events.isEmpty)
          EmptyReassignmentWrapper(reassignment, synchronizerId.toProtoPrimitive)
        else
          ReassignmentWrapper(reassignment) match {
            case u: UnassignedWrapper => u
            case invalid =>
              throw new IllegalStateException(s"Invalid reassignment wrapper: $invalid")
          }
    }

    final case class AssignedWrapper(
        reassignment: Reassignment,
        events: Seq[AssignedEvent],
    ) extends ReassignmentWrapper
        with EmptyOrAssignedWrapper {
      private val head =
        events.headOption.getOrElse(throw new IllegalStateException("empty events"))
      override def synchronizerId = target
      def source: String = head.source
      def target: String = head.target
      def reassignmentId: String = head.reassignmentId
    }

    final case class UnassignedWrapper(
        reassignment: Reassignment,
        events: Seq[UnassignedEvent],
    ) extends ReassignmentWrapper
        with EmptyOrUnassignedWrapper {
      private val head =
        events.headOption.getOrElse(throw new IllegalStateException("empty events"))
      override def synchronizerId = source
      def source: String = head.source
      def target: String = head.target
      def reassignmentId: String = head.reassignmentId
    }

    final case class EmptyReassignmentWrapper(
        reassignment: Reassignment,
        override val synchronizerId: String,
    ) extends EmptyOrAssignedWrapper
        with EmptyOrUnassignedWrapper {
      override def updateId: String = reassignment.updateId
    }

    trait BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = UpdateServiceStub

      override def createService(channel: ManagedChannel): UpdateServiceStub =
        UpdateServiceGrpc.stub(channel)
    }

    final case class SubscribeUpdates(
        override val observer: StreamObserver[UpdateWrapper],
        beginExclusive: Long,
        endInclusive: Option[Long],
        updateFormat: UpdateFormat,
        descendingOrder: Boolean,
    )(override implicit val loggingContext: ErrorLoggingContext)
        extends BaseCommand[GetUpdatesRequest, AutoCloseable, AutoCloseable]
        with SubscribeBase[GetUpdatesRequest, GetUpdatesResponse, UpdateWrapper] {
      override def doRequest(
          service: UpdateServiceStub,
          request: GetUpdatesRequest,
          rawObserver: StreamObserver[GetUpdatesResponse],
      ): Unit =
        service.getUpdates(request, rawObserver)

      override def extractResults(response: GetUpdatesResponse): IterableOnce[UpdateWrapper] =
        response.update.transaction
          .map[UpdateWrapper](TransactionWrapper.apply)
          .orElse(response.update.reassignment.map(ReassignmentWrapper(_)))
          .orElse(response.update.topologyTransaction.map(TopologyTransactionWrapper(_)))

      override def createRequest(): Either[String, GetUpdatesRequest] = Right {
        GetUpdatesRequest(
          beginExclusive = beginExclusive,
          endInclusive = endInclusive,
          updateFormat = Some(updateFormat),
          descendingOrder = descendingOrder,
        )
      }

    }

    sealed abstract class GetUpdateCommand[Req](implicit ec: ExecutionContext)
        extends BaseCommand[Req, Option[GetUpdateResponse], Option[UpdateWrapper]]
        with PrettyPrintingFromCompanion {

      @GrpcServiceInvocationMethod
      protected def getUpdate(service: UpdateServiceStub, request: Req): Future[GetUpdateResponse]

      override protected def submitRequest(
          service: UpdateServiceStub,
          request: Req,
      ): Future[Option[GetUpdateResponse]] =
        // The Ledger API will throw an error if it can't find the update.
        // However, as Canton is distributed, an update might show up later, so we don't treat this
        // as an error and change it to a None
        getUpdate(service, request).map(Some(_)).recover {
          case e: StatusRuntimeException if e.getStatus.getCode == Status.Code.NOT_FOUND =>
            None
        }

      override protected def handleResponse(
          response: Option[GetUpdateResponse]
      ): Either[String, Option[UpdateWrapper]] =
        Right(extractUpdate(response))
    }

    final case class GetUpdateById(id: String, updateFormat: UpdateFormat)(implicit
        ec: ExecutionContext
    ) extends GetUpdateCommand[GetUpdateByIdRequest] {
      override protected def createRequest(): Either[String, GetUpdateByIdRequest] = Right {
        GetUpdateByIdRequest(
          updateId = id,
          updateFormat = Some(updateFormat),
        )
      }

      override protected def getUpdate(
          service: UpdateServiceStub,
          request: GetUpdateByIdRequest,
      ): Future[GetUpdateResponse] =
        service.getUpdateById(request)

      override def prettyCompanion: PrettyPrintingCompanion[GetUpdateById] = GetUpdateById
    }

    object GetUpdateById extends PrettyPrintingCompanion[GetUpdateById] {
      override protected val pretty: Pretty[GetUpdateById] =
        prettyOfClass(
          param("id", _.id.unquoted),
          param("updateFormat", _.updateFormat.toString.unquoted),
        )
    }

    final case class GetUpdateByOffset(offset: Long, updateFormat: UpdateFormat)(implicit
        ec: ExecutionContext
    ) extends GetUpdateCommand[GetUpdateByOffsetRequest] {
      override protected def createRequest(): Either[String, GetUpdateByOffsetRequest] = Right {
        GetUpdateByOffsetRequest(
          offset = offset,
          updateFormat = Some(updateFormat),
        )
      }

      override protected def getUpdate(
          service: UpdateServiceStub,
          request: GetUpdateByOffsetRequest,
      ): Future[GetUpdateResponse] =
        service.getUpdateByOffset(request)

      override def prettyCompanion: PrettyPrintingCompanion[GetUpdateByOffset] = GetUpdateByOffset
    }

    object GetUpdateByOffset extends PrettyPrintingCompanion[GetUpdateByOffset] {
      override protected val pretty: Pretty[GetUpdateByOffset] =
        prettyOfClass(
          param("offset", _.offset),
          param("updateFormat", _.updateFormat.toString.unquoted),
        )
    }

    final case class GetUpdateByHash(hash: ByteString, updateFormat: UpdateFormat)(implicit
        ec: ExecutionContext
    ) extends GetUpdateCommand[GetUpdateByHashRequest] {
      override protected def createRequest(): Either[String, GetUpdateByHashRequest] = Right {
        GetUpdateByHashRequest(
          transactionHash = hash,
          updateFormat = Some(updateFormat),
        )
      }

      override protected def getUpdate(
          service: UpdateServiceStub,
          request: GetUpdateByHashRequest,
      ): Future[GetUpdateResponse] =
        service.getUpdateByHash(request)

      override def prettyCompanion: PrettyPrintingCompanion[GetUpdateByHash] = GetUpdateByHash
    }

    object GetUpdateByHash extends PrettyPrintingCompanion[GetUpdateByHash] {
      override protected val pretty: Pretty[GetUpdateByHash] =
        prettyOfClass(
          param("hash", _.hash.toByteArray.map("%02x".format(_)).mkString.unquoted),
          param("updateFormat", _.updateFormat.toString.unquoted),
        )
    }

    private def extractUpdate(response: Option[GetUpdateResponse]): Option[UpdateWrapper] = {
      val updateO = response.map(_.update)
      updateO
        .flatMap(_.transaction)
        .map[UpdateWrapper](TransactionWrapper.apply)
        .orElse(updateO.flatMap(_.reassignment).map(ReassignmentWrapper(_)))
        .orElse(updateO.flatMap(_.topologyTransaction).map(TopologyTransactionWrapper(_)))
    }

  }

  private[commands] trait SubmitCommand extends PrettyPrintingFromCompanion {
    override def prettyCompanion: PrettyPrintingCompanion[SubmitCommand] = SubmitCommand

    def actAs: Seq[LfPartyId]
    def readAs: Seq[LfPartyId]
    def commands: Seq[Command]
    def workflowId: String
    def commandId: String
    def deduplicationPeriod: Option[DeduplicationPeriod]
    def submissionId: String
    def minLedgerTimeAbs: Option[Instant]
    def disclosedContracts: Seq[DisclosedContract]
    def synchronizerId: Option[SynchronizerId]
    def userId: String
    def packageIdSelectionPreference: Seq[LfPackageId]
    def tapsMaxPasses: Option[Int]
    def accountId: String

    protected def mkCommand: Commands = Commands(
      workflowId = workflowId,
      userId = userId,
      commandId = if (commandId.isEmpty) UUID.randomUUID().toString else commandId,
      actAs = actAs,
      readAs = readAs,
      commands = commands,
      deduplicationPeriod = deduplicationPeriod.fold(
        Commands.DeduplicationPeriod.Empty: Commands.DeduplicationPeriod
      ) {
        case DeduplicationPeriod.DeduplicationDuration(duration) =>
          Commands.DeduplicationPeriod.DeduplicationDuration(
            ProtoConverter.DurationConverter.toProtoPrimitive(duration)
          )
        case DeduplicationPeriod.DeduplicationOffset(offset) =>
          Commands.DeduplicationPeriod.DeduplicationOffset(
            offset.fold(0L)(_.unwrap)
          )
      },
      minLedgerTimeRel = None,
      minLedgerTimeAbs = minLedgerTimeAbs.map(ProtoConverter.InstantConverter.toProtoPrimitive),
      submissionId = submissionId,
      disclosedContracts = disclosedContracts,
      synchronizerId = synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
      packageIdSelectionPreference = packageIdSelectionPreference.map(_.toString),
      prefetchContractKeys = Nil,
      tapsMaxPasses = tapsMaxPasses,
      accountId = accountId,
    )

  }

  private[commands] object SubmitCommand extends PrettyPrintingCompanion[SubmitCommand] {
    override protected val pretty: Pretty[SubmitCommand] =
      prettyOfClass(
        param("actAs", _.actAs),
        param("readAs", _.readAs),
        param("commandId", _.commandId.singleQuoted),
        param("workflowId", _.workflowId.singleQuoted),
        param("submissionId", _.submissionId.singleQuoted),
        param("deduplicationPeriod", _.deduplicationPeriod),
        paramIfDefined("minLedgerTimeAbs", _.minLedgerTimeAbs),
        paramWithoutValue("commands"),
      )
  }

  object CommandSubmissionService {
    trait BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = CommandSubmissionServiceStub
      override def createService(channel: ManagedChannel): CommandSubmissionServiceStub =
        CommandSubmissionServiceGrpc.stub(channel)
    }

    final case class Submit(
        override val actAs: Seq[LfPartyId],
        override val readAs: Seq[LfPartyId],
        override val commands: Seq[Command],
        override val workflowId: String,
        override val commandId: String,
        override val deduplicationPeriod: Option[DeduplicationPeriod],
        override val submissionId: String,
        override val minLedgerTimeAbs: Option[Instant],
        override val disclosedContracts: Seq[DisclosedContract],
        override val synchronizerId: Option[SynchronizerId],
        override val userId: String,
        override val packageIdSelectionPreference: Seq[LfPackageId],
        override val tapsMaxPasses: Option[Int],
        override val accountId: String,
    ) extends SubmitCommand
        with BaseCommand[SubmitRequest, SubmitResponse, Unit] {
      override protected def createRequest(): Either[String, SubmitRequest] =
        try {
          Right(SubmitRequest(commands = Some(mkCommand)))
        } catch {
          case t: Throwable =>
            Left(t.getMessage)
        }

      override protected def submitRequest(
          service: CommandSubmissionServiceStub,
          request: SubmitRequest,
      ): Future[SubmitResponse] =
        service.submit(request)

      override protected def handleResponse(response: SubmitResponse): Either[String, Unit] =
        Either.unit
    }

    final case class SubmitAssignCommand(
        workflowId: String,
        userId: String,
        commandId: String,
        submitter: LfPartyId,
        submissionId: String,
        reassignmentId: String,
        source: SynchronizerId,
        target: SynchronizerId,
        accountId: String,
    ) extends BaseCommand[SubmitReassignmentRequest, SubmitReassignmentResponse, Unit] {
      override protected def createRequest(): Either[String, SubmitReassignmentRequest] = Right(
        SubmitReassignmentRequest(
          Some(
            ReassignmentCommands(
              workflowId = workflowId,
              userId = userId,
              commandId = commandId,
              submitter = submitter.toString,
              commands = Seq(
                ReassignmentCommand(
                  ReassignmentCommand.Command.AssignCommand(
                    AssignCommand(
                      reassignmentId = reassignmentId,
                      source = source.toProtoPrimitive,
                      target = target.toProtoPrimitive,
                    )
                  )
                )
              ),
              submissionId = submissionId,
              accountId = accountId,
            )
          )
        )
      )

      override protected def submitRequest(
          service: CommandSubmissionServiceStub,
          request: SubmitReassignmentRequest,
      ): Future[SubmitReassignmentResponse] =
        service.submitReassignment(request)

      override protected def handleResponse(
          response: SubmitReassignmentResponse
      ): Either[String, Unit] =
        Either.unit
    }

    final case class SubmitUnassignCommand(
        workflowId: String,
        userId: String,
        commandId: String,
        submitter: LfPartyId,
        submissionId: String,
        contractIds: Seq[LfContractId],
        overrideSourceValidationPackageIds: Map[LfContractId, LfPackageId],
        overrideTargetValidationPackageIds: Map[LfContractId, LfPackageId],
        source: SynchronizerId,
        target: SynchronizerId,
        accountId: String,
    ) extends BaseCommand[SubmitReassignmentRequest, SubmitReassignmentResponse, Unit] {
      override protected def createRequest(): Either[String, SubmitReassignmentRequest] = Right(
        SubmitReassignmentRequest(
          Some(
            ReassignmentCommands(
              workflowId = workflowId,
              userId = userId,
              commandId = commandId,
              submitter = submitter,
              commands = contractIds.map(contractId =>
                ReassignmentCommand(
                  ReassignmentCommand.Command.UnassignCommand(
                    UnassignCommand(
                      contractId = contractId.coid,
                      source = source.toProtoPrimitive,
                      target = target.toProtoPrimitive,
                      overrideSourceValidationPackageId =
                        overrideSourceValidationPackageIds.get(contractId),
                      overrideTargetValidationPackageId =
                        overrideTargetValidationPackageIds.get(contractId),
                    )
                  )
                )
              ),
              submissionId = submissionId,
              accountId = accountId,
            )
          )
        )
      )

      override protected def submitRequest(
          service: CommandSubmissionServiceStub,
          request: SubmitReassignmentRequest,
      ): Future[SubmitReassignmentResponse] =
        service.submitReassignment(request)

      override protected def handleResponse(
          response: SubmitReassignmentResponse
      ): Either[String, Unit] =
        Either.unit
    }
  }

  object InteractiveSubmissionService {
    trait BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = InteractiveSubmissionServiceStub
      override def createService(channel: ManagedChannel): InteractiveSubmissionServiceStub =
        InteractiveSubmissionServiceGrpc.stub(channel)
    }

    final case class PrepareCommand(
        actAs: Seq[LfPartyId],
        readAs: Seq[LfPartyId],
        commands: Seq[Command],
        commandId: String,
        minLedgerTimeAbs: Option[Instant],
        disclosedContracts: Seq[DisclosedContract],
        synchronizerId: Option[SynchronizerId],
        userId: String,
        packageIdSelectionPreference: Seq[LfPackageId],
        verboseHashing: Boolean,
        prefetchContractKeys: Seq[PrefetchContractKey],
        maxRecordTime: Option[CantonTimestamp],
        costEstimationHints: Option[CostEstimationHints],
        tapsMaxPasses: Option[Int],
        hashingSchemeVersion: HashingSchemeVersion,
        accountId: String,
    ) extends BaseCommand[
          PrepareSubmissionRequest,
          PrepareSubmissionResponse,
          PrepareSubmissionResponse,
        ] {

      override protected def createRequest(): Either[String, PrepareSubmissionRequest] =
        Right(
          PrepareSubmissionRequest(
            userId = userId,
            commandId = commandId,
            commands = commands,
            minLedgerTime = minLedgerTimeAbs
              .map(ProtoConverter.InstantConverter.toProtoPrimitive)
              .map(MinLedgerTime.Time.MinLedgerTimeAbs.apply)
              .map(MinLedgerTime(_)),
            actAs = actAs,
            readAs = readAs,
            disclosedContracts = disclosedContracts,
            synchronizerId = synchronizerId.map(_.toProtoPrimitive).getOrElse(""),
            packageIdSelectionPreference = packageIdSelectionPreference,
            verboseHashing = verboseHashing,
            prefetchContractKeys = prefetchContractKeys,
            maxRecordTime = maxRecordTime.map(_.toProtoTimestamp),
            estimateTrafficCost = costEstimationHints,
            tapsMaxPasses = tapsMaxPasses,
            hashingSchemeVersion = Some(hashingSchemeVersion),
            accountId = accountId,
          )
        )

      override protected def submitRequest(
          service: InteractiveSubmissionServiceStub,
          request: PrepareSubmissionRequest,
      ): Future[PrepareSubmissionResponse] =
        service.prepareSubmission(request)

      override protected def handleResponse(
          response: PrepareSubmissionResponse
      ): Either[String, PrepareSubmissionResponse] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ExecuteCommand(
        preparedTransaction: PreparedTransaction,
        transactionSignatures: Map[PartyId, Seq[Signature]],
        submissionId: String,
        userId: String,
        minLedgerTimeAbs: Option[Instant],
        deduplicationPeriod: Option[DeduplicationPeriod],
        hashingSchemeVersion: HashingSchemeVersion,
        accountId: String,
    ) extends BaseCommand[
          ExecuteSubmissionRequest,
          ExecuteSubmissionResponse,
          ExecuteSubmissionResponse,
        ] {

      import com.digitalasset.canton.crypto.LedgerApiCryptoConversions.*
      import com.digitalasset.canton.validation.ProtoUnvalidated.chimney.*
      import io.scalaland.chimney.dsl.*

      private def makePartySignatures: Either[String, PartySignatures] =
        transactionSignatures.toSeq
          .traverse { case (party, signatures) =>
            signatures
              .traverse(_.toProtoV30.transformIntoPartial[lapicrypto.Signature].toEitherString)
              .map(sigs => SinglePartySignatures(party = party.toProtoPrimitive, signatures = sigs))
          }
          .map(PartySignatures(_))

      private[commands] def serializeDeduplicationPeriod(
          deduplicationPeriod: Option[DeduplicationPeriod]
      ) = deduplicationPeriod.fold(
        ExecuteSubmissionRequest.DeduplicationPeriod.Empty: ExecuteSubmissionRequest.DeduplicationPeriod
      ) {
        case DeduplicationPeriod.DeduplicationDuration(duration) =>
          ExecuteSubmissionRequest.DeduplicationPeriod.DeduplicationDuration(
            ProtoConverter.DurationConverter.toProtoPrimitive(duration)
          )
        case DeduplicationPeriod.DeduplicationOffset(offset) =>
          ExecuteSubmissionRequest.DeduplicationPeriod.DeduplicationOffset(
            offset.fold(0L)(_.unwrap)
          )
      }

      override protected def createRequest(): Either[String, ExecuteSubmissionRequest] =
        makePartySignatures.map(partySignatures =>
          ExecuteSubmissionRequest(
            preparedTransaction = Some(preparedTransaction),
            partySignatures = Some(partySignatures),
            submissionId = submissionId,
            userId = userId,
            deduplicationPeriod = serializeDeduplicationPeriod(deduplicationPeriod),
            hashingSchemeVersion = hashingSchemeVersion,
            minLedgerTime = None,
            accountId = accountId,
          )
        )

      override protected def submitRequest(
          service: InteractiveSubmissionServiceStub,
          request: ExecuteSubmissionRequest,
      ): Future[ExecuteSubmissionResponse] =
        service.executeSubmission(request)

      override protected def handleResponse(
          response: ExecuteSubmissionResponse
      ): Either[String, ExecuteSubmissionResponse] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class ExecuteAndWaitCommand(
        preparedTransaction: PreparedTransaction,
        transactionSignatures: Map[PartyId, Seq[Signature]],
        submissionId: String,
        userId: String,
        minLedgerTimeAbs: Option[Instant],
        deduplicationPeriod: Option[DeduplicationPeriod],
        hashingSchemeVersion: HashingSchemeVersion,
        optTimeout: Option[config.NonNegativeDuration],
        accountId: String,
    ) extends BaseCommand[
          ExecuteSubmissionAndWaitRequest,
          ExecuteSubmissionAndWaitResponse,
          ExecuteSubmissionAndWaitResponse,
        ] {

      override protected def createRequest(): Either[String, ExecuteSubmissionAndWaitRequest] =
        ExecuteCommand(
          preparedTransaction = preparedTransaction,
          transactionSignatures = transactionSignatures,
          submissionId = submissionId,
          userId = userId,
          deduplicationPeriod = deduplicationPeriod,
          hashingSchemeVersion = hashingSchemeVersion,
          minLedgerTimeAbs = minLedgerTimeAbs,
          accountId = accountId,
        ).createRequestInternal()
          .map(_.transformInto[ExecuteSubmissionAndWaitRequest])

      override protected def submitRequest(
          service: InteractiveSubmissionServiceStub,
          request: ExecuteSubmissionAndWaitRequest,
      ): Future[ExecuteSubmissionAndWaitResponse] =
        service.executeSubmissionAndWait(request)

      override protected def handleResponse(
          response: ExecuteSubmissionAndWaitResponse
      ): Either[String, ExecuteSubmissionAndWaitResponse] =
        Right(response)

      override def timeoutType: TimeoutType =
        optTimeout.map(CustomClientTimeout(_)).getOrElse(DefaultUnboundedTimeout)
    }

    final case class ExecuteAndWaitForTransactionCommand(
        preparedTransaction: PreparedTransaction,
        transactionSignatures: Map[PartyId, Seq[Signature]],
        submissionId: String,
        userId: String,
        minLedgerTimeAbs: Option[Instant],
        deduplicationPeriod: Option[DeduplicationPeriod],
        hashingSchemeVersion: HashingSchemeVersion,
        transactionShape: Option[TransactionShape],
        includeCreatedEventBlob: Boolean,
        customEventFormat: Option[EventFormat],
        optTimeout: Option[config.NonNegativeDuration],
        accountId: String,
    ) extends BaseCommand[
          ExecuteSubmissionAndWaitForTransactionRequest,
          ExecuteSubmissionAndWaitForTransactionResponse,
          ExecuteSubmissionAndWaitForTransactionResponse,
        ] {

      override protected def createRequest()
          : Either[String, ExecuteSubmissionAndWaitForTransactionRequest] = {

        val transactionFormat = transactionShape.map(transactionShape =>
          TransactionFormat(
            eventFormat = customEventFormat.orElse(
              Some(
                EventFormat(
                  filtersByParty = Map.empty,
                  filtersForAnyParty = Some(
                    Filters(
                      Seq(
                        CumulativeFilter(
                          CumulativeFilter.IdentifierFilter.WildcardFilter(
                            WildcardFilter(includeCreatedEventBlob = includeCreatedEventBlob)
                          )
                        )
                      )
                    )
                  ),
                  verbose = true,
                  filtersByContractId = None,
                )
              )
            ),
            transactionShape = transactionShape,
          )
        )

        ExecuteCommand(
          preparedTransaction = preparedTransaction,
          transactionSignatures = transactionSignatures,
          submissionId = submissionId,
          userId = userId,
          deduplicationPeriod = deduplicationPeriod,
          hashingSchemeVersion = hashingSchemeVersion,
          minLedgerTimeAbs = minLedgerTimeAbs,
          accountId = accountId,
        ).createRequestInternal()
          .map(
            _.into[ExecuteSubmissionAndWaitForTransactionRequest]
              .withFieldConst(_.transactionFormat, transactionFormat)
              .transform
          )
      }

      override protected def submitRequest(
          service: InteractiveSubmissionServiceStub,
          request: ExecuteSubmissionAndWaitForTransactionRequest,
      ): Future[ExecuteSubmissionAndWaitForTransactionResponse] =
        service.executeSubmissionAndWaitForTransaction(request)

      override protected def handleResponse(
          response: ExecuteSubmissionAndWaitForTransactionResponse
      ): Either[String, ExecuteSubmissionAndWaitForTransactionResponse] =
        Right(response)

      override def timeoutType: TimeoutType =
        optTimeout.map(CustomClientTimeout(_)).getOrElse(DefaultUnboundedTimeout)
    }

    final case class PreferredPackages(
        packageVettingRequirements: Map[LfPackageName, Set[LfPartyId]],
        synchronizerIdO: Option[SynchronizerId],
        vettingValidAt: Option[CantonTimestamp],
    ) extends BaseCommand[
          GetPreferredPackagesRequest,
          GetPreferredPackagesResponse,
          GetPreferredPackagesResponse,
        ] {

      override protected def submitRequest(
          service: InteractiveSubmissionServiceStub,
          request: GetPreferredPackagesRequest,
      ): Future[GetPreferredPackagesResponse] =
        service.getPreferredPackages(request)

      override protected def createRequest(): Either[String, GetPreferredPackagesRequest] =
        Right(
          GetPreferredPackagesRequest(
            packageVettingRequirements =
              packageVettingRequirements.view.map { case (packageName, parties) =>
                PackageVettingRequirement(packageName = packageName, parties = parties.toSeq)
              }.toSeq,
            synchronizerId = synchronizerIdO.map(_.toProtoPrimitive).getOrElse(""),
            vettingValidAt = vettingValidAt.map(_.toProtoTimestamp),
          )
        )

      override protected def handleResponse(
          response: GetPreferredPackagesResponse
      ): Either[String, GetPreferredPackagesResponse] = Right(response)
    }
  }

  object CommandService {
    trait BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = CommandServiceStub
      override def createService(channel: ManagedChannel): CommandServiceStub =
        CommandServiceGrpc.stub(channel)
    }

    final case class SubmitAndWaitTransaction(
        override val actAs: Seq[LfPartyId],
        override val readAs: Seq[LfPartyId],
        override val commands: Seq[Command],
        override val workflowId: String,
        override val commandId: String,
        override val deduplicationPeriod: Option[DeduplicationPeriod],
        override val submissionId: String,
        override val minLedgerTimeAbs: Option[Instant],
        override val disclosedContracts: Seq[DisclosedContract],
        override val synchronizerId: Option[SynchronizerId],
        override val userId: String,
        override val packageIdSelectionPreference: Seq[LfPackageId],
        transactionShape: TransactionShape,
        includeCreatedEventBlob: Boolean,
        override val tapsMaxPasses: Option[Int],
        optTimeout: Option[NonNegativeDuration],
        customEventFormat: Option[EventFormat],
        override val accountId: String,
    ) extends SubmitCommand
        with BaseCommand[
          SubmitAndWaitForTransactionRequest,
          SubmitAndWaitForTransactionResponse,
          Transaction,
        ] {

      override protected def createRequest(): Either[String, SubmitAndWaitForTransactionRequest] =
        try {
          Right(
            SubmitAndWaitForTransactionRequest(
              commands = Some(mkCommand),
              transactionFormat = Some(
                TransactionFormat(
                  eventFormat = customEventFormat.orElse(
                    Some(
                      EventFormat(
                        filtersByParty = actAs
                          .map(
                            _ -> Filters(
                              Seq(
                                CumulativeFilter(
                                  IdentifierFilter.WildcardFilter(
                                    WildcardFilter(includeCreatedEventBlob =
                                      includeCreatedEventBlob
                                    )
                                  )
                                )
                              )
                            )
                          )
                          .toMap,
                        filtersForAnyParty = None,
                        verbose = true,
                        filtersByContractId = None,
                      )
                    )
                  ),
                  transactionShape = transactionShape,
                )
              ),
            )
          )
        } catch {
          case t: Throwable =>
            Left(t.getMessage)
        }

      override protected def submitRequest(
          service: CommandServiceStub,
          request: SubmitAndWaitForTransactionRequest,
      ): Future[SubmitAndWaitForTransactionResponse] =
        service.submitAndWaitForTransaction(request)

      override protected def handleResponse(
          response: SubmitAndWaitForTransactionResponse
      ): Either[String, Transaction] =
        response.transaction.toRight("Received response without any transaction")

      override def timeoutType: TimeoutType =
        optTimeout.map(CustomClientTimeout(_)).getOrElse(DefaultUnboundedTimeout)

    }

    final case class SubmitAndWaitAssign(
        workflowId: String,
        userId: String,
        commandId: String,
        submitter: LfPartyId,
        submissionId: String,
        reassignmentId: String,
        source: SynchronizerId,
        target: SynchronizerId,
        eventFormat: Option[EventFormat],
        accountId: String,
    ) extends BaseCommand[
          SubmitAndWaitForReassignmentRequest,
          SubmitAndWaitForReassignmentResponse,
          EmptyOrAssignedWrapper,
        ] {
      override protected def createRequest(): Either[String, SubmitAndWaitForReassignmentRequest] =
        Right(
          SubmitAndWaitForReassignmentRequest(
            reassignmentCommands = Some(
              ReassignmentCommands(
                workflowId = workflowId,
                userId = userId,
                commandId = commandId,
                submitter = submitter.toString,
                commands = Seq(
                  ReassignmentCommand(
                    ReassignmentCommand.Command.AssignCommand(
                      AssignCommand(
                        reassignmentId = reassignmentId,
                        source = source.toProtoPrimitive,
                        target = target.toProtoPrimitive,
                      )
                    )
                  )
                ),
                submissionId = submissionId,
                accountId = accountId,
              )
            ),
            eventFormat = eventFormat,
          )
        )

      override protected def submitRequest(
          service: CommandServiceStub,
          request: SubmitAndWaitForReassignmentRequest,
      ): Future[SubmitAndWaitForReassignmentResponse] =
        service.submitAndWaitForReassignment(request)

      override protected def handleResponse(
          response: SubmitAndWaitForReassignmentResponse
      ): Either[String, EmptyOrAssignedWrapper] =
        response.reassignment
          .toRight("Received response without any reassignment")
          .map(EmptyOrAssignedWrapper(_, target))
    }

    final case class SubmitAndWaitUnassign(
        workflowId: String,
        userId: String,
        commandId: String,
        submitter: LfPartyId,
        submissionId: String,
        contractIds: Seq[LfContractId],
        source: SynchronizerId,
        target: SynchronizerId,
        eventFormat: Option[EventFormat],
        overrideSourceValidationPackageIds: Map[LfContractId, LfPackageId],
        overrideTargetValidationPackageIds: Map[LfContractId, LfPackageId],
        accountId: String,
    ) extends BaseCommand[
          SubmitAndWaitForReassignmentRequest,
          SubmitAndWaitForReassignmentResponse,
          EmptyOrUnassignedWrapper,
        ] {
      override protected def createRequest(): Either[String, SubmitAndWaitForReassignmentRequest] =
        Right(
          SubmitAndWaitForReassignmentRequest(
            Some(
              ReassignmentCommands(
                workflowId = workflowId,
                userId = userId,
                commandId = commandId,
                submitter = submitter.toString,
                commands = contractIds.map(contractId =>
                  ReassignmentCommand(
                    ReassignmentCommand.Command.UnassignCommand(
                      UnassignCommand(
                        contractId = contractId.coid.toString,
                        source = source.toProtoPrimitive,
                        target = target.toProtoPrimitive,
                        overrideSourceValidationPackageId =
                          overrideSourceValidationPackageIds.get(contractId),
                        overrideTargetValidationPackageId =
                          overrideTargetValidationPackageIds.get(contractId),
                      )
                    )
                  )
                ),
                submissionId = submissionId,
                accountId = accountId,
              )
            ),
            eventFormat = eventFormat,
          )
        )

      override protected def submitRequest(
          service: CommandServiceStub,
          request: SubmitAndWaitForReassignmentRequest,
      ): Future[SubmitAndWaitForReassignmentResponse] =
        service.submitAndWaitForReassignment(request)

      override protected def handleResponse(
          response: SubmitAndWaitForReassignmentResponse
      ): Either[String, EmptyOrUnassignedWrapper] =
        response.reassignment
          .toRight("Received response without any reassignment")
          .map(EmptyOrUnassignedWrapper(_, source))
    }

  }

  object StateService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = StateServiceStub

      override def createService(channel: ManagedChannel): StateServiceStub =
        StateServiceGrpc.stub(channel)
    }

    final case class LedgerEnd(
        synchronizers: Seq[String]
    ) extends BaseCommand[GetLedgerEndRequest, GetLedgerEndResponse, Long] {

      override protected def createRequest(): Either[String, GetLedgerEndRequest] =
        Right(GetLedgerEndRequest(synchronizers))

      override protected def submitRequest(
          service: StateServiceStub,
          request: GetLedgerEndRequest,
      ): Future[GetLedgerEndResponse] =
        service.getLedgerEnd(request)

      override protected def handleResponse(
          response: GetLedgerEndResponse
      ): Either[String, Long] =
        Right(response.offset)
    }

    final case class ConvertRecordTimeToOffset(
        synchronizerId: SynchronizerId,
        recordTime: CantonTimestamp,
    ) extends BaseCommand[
          ConvertRecordTimeToOffsetRequest,
          ConvertRecordTimeToOffsetResponse,
          Offset,
        ] {
      override protected def submitRequest(
          service: StateServiceStub,
          request: ConvertRecordTimeToOffsetRequest,
      ): Future[ConvertRecordTimeToOffsetResponse] = service.convertRecordTimeToOffset(request)
      override protected def createRequest(): Either[String, ConvertRecordTimeToOffsetRequest] =
        Right(
          ConvertRecordTimeToOffsetRequest(
            Some(recordTime.toProtoTimestamp),
            synchronizerId.toProtoPrimitive,
          )
        )
      override protected def handleResponse(
          response: ConvertRecordTimeToOffsetResponse
      ): Either[String, Offset] = Right(Offset.tryFromLong(response.offset))
    }

    final case class GetConnectedSynchronizers(partyId: Option[LfPartyId])
        extends BaseCommand[
          GetConnectedSynchronizersRequest,
          GetConnectedSynchronizersResponse,
          GetConnectedSynchronizersResponse,
        ] {

      override protected def createRequest(): Either[String, GetConnectedSynchronizersRequest] =
        Right(
          GetConnectedSynchronizersRequest(
            partyId.getOrElse(""),
            participantId = "",
            identityProviderId = "",
          )
        )

      override protected def submitRequest(
          service: StateServiceStub,
          request: GetConnectedSynchronizersRequest,
      ): Future[GetConnectedSynchronizersResponse] =
        service.getConnectedSynchronizers(request)

      override protected def handleResponse(
          response: GetConnectedSynchronizersResponse
      ): Either[String, GetConnectedSynchronizersResponse] =
        Right(response)
    }

    final case class GetActiveContracts(
        observer: StreamObserver[GetActiveContractsResponse],
        parties: Set[LfPartyId],
        limit: PositiveInt,
        templateFilter: Seq[TemplateId] = Seq.empty,
        interfaceFilter: Seq[TemplateId] = Seq.empty,
        activeAtOffset: Long,
        verbose: Boolean = true,
        timeout: FiniteDuration,
        includeCreatedEventBlob: Boolean = false,
        includeIncompleteReassignments: Boolean,
    )(override implicit val loggingContext: ErrorLoggingContext)
        extends BaseCommand[GetActiveContractsRequest, AutoCloseable, AutoCloseable]
        with SubscribeBase[
          GetActiveContractsRequest,
          GetActiveContractsResponse,
          GetActiveContractsResponse,
        ] {

      override protected def createRequest(): Either[String, GetActiveContractsRequest] = {
        val filter =
          if (templateFilter.nonEmpty || interfaceFilter.nonEmpty) {
            Filters(
              templateFilter.map(tId =>
                CumulativeFilter(
                  IdentifierFilter.TemplateFilter(
                    TemplateFilter(Some(tId.toIdentifier), includeCreatedEventBlob)
                  )
                )
              ) ++ interfaceFilter.map(iId =>
                CumulativeFilter(
                  IdentifierFilter.InterfaceFilter(
                    InterfaceFilter(
                      Some(iId.toIdentifier),
                      includeInterfaceView = true,
                      includeCreatedEventBlob = includeCreatedEventBlob,
                    )
                  )
                )
              )
            )
          } else Filters.defaultInstance
        Right(
          GetActiveContractsRequest(
            activeAtOffset = activeAtOffset,
            eventFormat = Some(EventFormat(parties.map((_, filter)).toMap, None, verbose, None)),
            streamContinuationToken = None,
            includeIncompleteReassignments = includeIncompleteReassignments,
          )
        )
      }

      override def doRequest(
          service: StateServiceStub,
          request: GetActiveContractsRequest,
          rawObserver: StreamObserver[GetActiveContractsResponse],
      ): Unit =
        service.getActiveContracts(request, rawObserver)

      override def extractResults(
          response: GetActiveContractsResponse
      ): IterableOnce[GetActiveContractsResponse] = List(response)

      // fetching ACS might take long if we fetch a lot of data
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }
  }

  object CommandCompletionService {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = CommandCompletionServiceStub

      override def createService(channel: ManagedChannel): CommandCompletionServiceStub =
        CommandCompletionServiceGrpc.stub(channel)
    }

    final case class CompletionRequest(
        partyId: LfPartyId,
        beginOffsetExclusive: Long,
        expectedCompletions: Int,
        timeout: java.time.Duration,
        userId: String,
    )(filter: Completion => Boolean, scheduler: ScheduledExecutorService)
        extends BaseCommand[
          CompletionStreamRequest,
          Seq[Completion],
          Seq[Completion],
        ] {

      override protected def createRequest(): Either[String, CompletionStreamRequest] =
        Right(
          CompletionStreamRequest(
            userId = userId,
            parties = Seq(partyId),
            beginExclusive = beginOffsetExclusive,
          )
        )

      override protected def submitRequest(
          service: CommandCompletionServiceStub,
          request: CompletionStreamRequest,
      ): Future[Seq[Completion]] = {
        import scala.jdk.DurationConverters.*
        GrpcAdminCommand
          .streamedResponse[CompletionStreamRequest, CompletionStreamResponse, Completion](
            service.completionStream,
            response => response.completionResponse.completion.toList.filter(filter),
            request,
            expectedCompletions,
            timeout.toScala,
            scheduler,
          )
      }

      override protected def handleResponse(
          response: Seq[Completion]
      ): Either[String, Seq[Completion]] =
        Right(response)

      override def timeoutType: TimeoutType = ServerEnforcedTimeout
    }

    final case class Subscribe(
        observer: StreamObserver[Completion],
        parties: Seq[String],
        offset: Long,
        userId: String,
    )(implicit loggingContext: ErrorLoggingContext)
        extends BaseCommand[CompletionStreamRequest, AutoCloseable, AutoCloseable] {
      // The subscription should never be cut short because of a gRPC timeout
      override def timeoutType: TimeoutType = ServerEnforcedTimeout

      override protected def createRequest(): Either[String, CompletionStreamRequest] = Right {
        CompletionStreamRequest(
          userId = userId,
          parties = parties,
          beginExclusive = offset,
        )
      }

      override protected def submitRequest(
          service: CommandCompletionServiceStub,
          request: CompletionStreamRequest,
      ): Future[AutoCloseable] = {
        val rawObserver = new ForwardingStreamObserver[CompletionStreamResponse, Completion](
          observer,
          response => response.completionResponse.completion.toList,
        )
        val context = Context.current().withCancellation()
        context.run(() => service.completionStream(request, rawObserver))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: AutoCloseable
      ): Either[String, AutoCloseable] = Right(
        response
      )
    }
  }

  object Time {
    abstract class BaseCommand[Req, Resp, Res] extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = TimeServiceStub

      override def createService(channel: ManagedChannel): TimeServiceStub =
        TimeServiceGrpc.stub(channel)
    }

    final object Get
        extends BaseCommand[
          GetTimeRequest,
          GetTimeResponse,
          CantonTimestamp,
        ] {

      override protected def submitRequest(
          service: TimeServiceStub,
          request: GetTimeRequest,
      ): Future[GetTimeResponse] =
        service.getTime(request)

      /** Create the request from configured options
        */
      override protected def createRequest(): Either[String, GetTimeRequest] = Right(
        GetTimeRequest()
      )

      /** Handle the response the service has provided
        */
      override protected def handleResponse(
          response: GetTimeResponse
      ): Either[String, CantonTimestamp] =
        for {
          prototTimestamp <- response.currentTime.map(Right(_)).getOrElse(Left("currentTime empty"))
          result <- CantonTimestamp.fromProtoTimestamp(prototTimestamp).left.map(_.message)
        } yield result
    }

    final case class Set(currentTime: CantonTimestamp, newTime: CantonTimestamp)
        extends BaseCommand[
          SetTimeRequest,
          Empty,
          Unit,
        ] {

      override protected def submitRequest(
          service: TimeServiceStub,
          request: SetTimeRequest,
      ): Future[Empty] =
        service.setTime(request)

      override protected def createRequest(): Either[String, SetTimeRequest] =
        Right(
          SetTimeRequest(
            currentTime = Some(currentTime.toProtoTimestamp),
            newTime = Some(newTime.toProtoTimestamp),
          )
        )

      /** Handle the response the service has provided
        */
      override protected def handleResponse(response: Empty): Either[String, Unit] = Either.unit

    }

  }

  object QueryService {

    abstract class BaseCommand[Req, Res] extends GrpcAdminCommand[Req, Res, Res] {
      override type Svc = EventQueryServiceStub

      override def createService(channel: ManagedChannel): EventQueryServiceStub =
        EventQueryServiceGrpc.stub(channel)

      override protected def handleResponse(response: Res): Either[String, Res] = Right(response)
    }

    final case class GetEventsByContractId(
        contractId: String,
        requestingParties: Seq[String],
        includeCreatedEventBlob: Boolean,
    ) extends BaseCommand[
          GetEventsByContractIdRequest,
          GetEventsByContractIdResponse,
        ] {

      override protected def createRequest(): Either[String, GetEventsByContractIdRequest] = {
        val filters = Filters(
          Seq(
            CumulativeFilter(
              IdentifierFilter.WildcardFilter(WildcardFilter(includeCreatedEventBlob))
            )
          )
        )
        val eventFormat = EventFormat(
          filtersForAnyParty = Option.when(requestingParties.isEmpty)(filters),
          filtersByParty = requestingParties.map(_ -> filters).toMap,
          verbose = true,
          filtersByContractId = None,
        )
        Right(
          GetEventsByContractIdRequest(
            contractId = contractId,
            eventFormat = Some(eventFormat),
          )
        )
      }

      override protected def submitRequest(
          service: EventQueryServiceStub,
          request: GetEventsByContractIdRequest,
      ): Future[GetEventsByContractIdResponse] = service.getEventsByContractId(request)

    }
  }
  object Traffic {

    abstract class BaseCommand[Req, Res] extends GrpcAdminCommand[Req, Res, Res] {
      override type Svc = TrafficServiceStub

      override def createService(channel: ManagedChannel): TrafficServiceStub =
        TrafficServiceGrpc.stub(channel)

      override protected def handleResponse(response: Res): Either[String, Res] = Right(response)
    }

    final case class GetAccount(accountId: String)
        extends BaseCommand[
          GetAccountRequest,
          GetAccountResponse,
        ] {
      override protected def createRequest(): Either[String, GetAccountRequest] =
        Right(GetAccountRequest(accountId))

      override protected def submitRequest(
          service: TrafficServiceStub,
          request: GetAccountRequest,
      ): Future[GetAccountResponse] =
        service.getAccount(request)
    }

    final case class ListAccounts(
        pageSize: Option[Int],
        pageToken: Option[String],
        accountIdPrefix: Option[String],
    ) extends BaseCommand[
          ListAccountsRequest,
          ListAccountsResponse,
        ] {
      override protected def createRequest(): Either[String, ListAccountsRequest] =
        Right(ListAccountsRequest(pageSize, pageToken, accountIdPrefix))

      override protected def submitRequest(
          service: TrafficServiceStub,
          request: ListAccountsRequest,
      ): Future[ListAccountsResponse] =
        service.listAccounts(request)
    }

    final case class UpdateAccount(
        accountId: String,
        balanceDelta: Option[Long],
        deduplicationId: String,
    ) extends BaseCommand[
          UpdateAccountRequest,
          UpdateAccountResponse,
        ] {
      override protected def createRequest(): Either[String, UpdateAccountRequest] =
        Right(UpdateAccountRequest(accountId, balanceDelta, deduplicationId))

      override protected def submitRequest(
          service: TrafficServiceStub,
          request: UpdateAccountRequest,
      ): Future[UpdateAccountResponse] =
        service.updateAccount(request)
    }

    final case class Prune(
        beforeInclusive: CantonTimestamp
    ) extends BaseCommand[
          TeaPruneRequest,
          TeaPruneResponse,
        ] {
      override protected def createRequest(): Either[String, TeaPruneRequest] =
        Right(TeaPruneRequest(beforeInclusive.toProtoTimestamp.some))

      override protected def submitRequest(
          service: TrafficServiceStub,
          request: TeaPruneRequest,
      ): Future[TeaPruneResponse] =
        service.prune(request)
    }

    final case class PruneEvents(
        beforeInclusive: CantonTimestamp
    ) extends BaseCommand[
          PruneEventsRequest,
          PruneEventsResponse,
        ] {
      override protected def createRequest(): Either[String, PruneEventsRequest] =
        Right(PruneEventsRequest(beforeInclusive.toProtoTimestamp.some))

      @nowarn("cat=deprecation")
      override protected def submitRequest(
          service: TrafficServiceStub,
          request: PruneEventsRequest,
      ): Future[PruneEventsResponse] =
        service.pruneEvents(request)
    }
  }
}
