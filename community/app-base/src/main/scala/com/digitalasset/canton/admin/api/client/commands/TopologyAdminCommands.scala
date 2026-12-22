// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.commands

import cats.syntax.either.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.admin.api.client.AdminApiResponseValidation
import com.digitalasset.canton.admin.api.client.commands.GrpcAdminCommand.{
  DefaultUnboundedTimeout,
  ServerEnforcedTimeout,
  TimeoutType,
}
import com.digitalasset.canton.admin.api.client.data.*
import com.digitalasset.canton.admin.api.client.data.topology.*
import com.digitalasset.canton.config.NonNegativeDuration
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.{Fingerprint, Hash}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.logging.ErrorLoggingContext
import com.digitalasset.canton.protocol.TopologyLimitsView
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.topology.*
import com.digitalasset.canton.topology.admin.grpc.{BaseQuery, BaseWriteRequest, TopologyStoreId}
import com.digitalasset.canton.topology.admin.v30
import com.digitalasset.canton.topology.admin.v30.*
import com.digitalasset.canton.topology.admin.v30.AuthorizeRequest.Type.{Proposal, TransactionHash}
import com.digitalasset.canton.topology.admin.v30.IdentityInitializationServiceGrpc.IdentityInitializationServiceStub
import com.digitalasset.canton.topology.admin.v30.TopologyAggregationServiceGrpc.TopologyAggregationServiceStub
import com.digitalasset.canton.topology.admin.v30.TopologyManagerReadServiceGrpc.TopologyManagerReadServiceStub
import com.digitalasset.canton.topology.admin.v30.TopologyManagerWriteServiceGrpc.TopologyManagerWriteServiceStub
import com.digitalasset.canton.topology.store.StoredTopologyTransactions
import com.digitalasset.canton.topology.store.StoredTopologyTransactions.GenericStoredTopologyTransactions
import com.digitalasset.canton.topology.transaction.SignedTopologyTransaction.GenericSignedTopologyTransaction
import com.digitalasset.canton.topology.transaction.{
  SignedTopologyTransaction,
  SignedTopologyTransactions,
  TopologyChangeOp,
  TopologyMapping,
  TopologyTransaction,
  TopologyTransactionDeserializationContext,
}
import com.digitalasset.canton.util.GrpcStreamingUtils
import com.digitalasset.canton.validation.ProtoUnvalidated.syntax.*
import com.digitalasset.canton.validation.ProtoValidation
import com.digitalasset.canton.version.{ProtoVersion, ProtocolVersion, ReleaseVersion}
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import io.grpc.Context.CancellableContext
import io.grpc.stub.StreamObserver
import io.grpc.{Context, ManagedChannel}

import java.io.{ByteArrayInputStream, InputStream}
import java.time.Instant
import scala.concurrent.{ExecutionContext, Future}
import scala.reflect.ClassTag

object TopologyAdminCommands {

  object Read {

    abstract class BaseCommand[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = TopologyManagerReadServiceStub
      override def createService(channel: ManagedChannel): TopologyManagerReadServiceStub =
        v30.TopologyManagerReadServiceGrpc.stub(channel)

      //  command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ListNamespaceDelegation(
        query: BaseQuery,
        filterNamespace: String,
        filterTargetKey: Option[Fingerprint],
    ) extends BaseCommand[
          v30.ListNamespaceDelegationRequest,
          v30.ListNamespaceDelegationResponse,
          Seq[ListNamespaceDelegationResult],
        ] {

      override protected def createRequest(): Either[String, v30.ListNamespaceDelegationRequest] =
        Right(
          new v30.ListNamespaceDelegationRequest(
            baseQuery = Some(query.toProtoV1),
            filterNamespace = filterNamespace,
            filterTargetKeyFingerprint =
              filterTargetKey.map(_.toProtoPrimitive).getOrElse("").toProtoUnvalidated,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListNamespaceDelegationRequest,
      ): Future[v30.ListNamespaceDelegationResponse] =
        service.listNamespaceDelegation(request)

      override protected def handleResponse(
          response: v30.ListNamespaceDelegationResponse
      ): Either[String, Seq[ListNamespaceDelegationResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListNamespaceDelegationResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListDecentralizedNamespaceDefinition(
        query: BaseQuery,
        filterNamespace: String,
    ) extends BaseCommand[
          v30.ListDecentralizedNamespaceDefinitionRequest,
          v30.ListDecentralizedNamespaceDefinitionResponse,
          Seq[ListDecentralizedNamespaceDefinitionResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListDecentralizedNamespaceDefinitionRequest] =
        Right(
          new v30.ListDecentralizedNamespaceDefinitionRequest(
            baseQuery = Some(query.toProtoV1),
            filterNamespace = filterNamespace,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListDecentralizedNamespaceDefinitionRequest,
      ): Future[v30.ListDecentralizedNamespaceDefinitionResponse] =
        service.listDecentralizedNamespaceDefinition(request)

      override protected def handleResponse(
          response: v30.ListDecentralizedNamespaceDefinitionResponse
      ): Either[String, Seq[ListDecentralizedNamespaceDefinitionResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListDecentralizedNamespaceDefinitionResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListOwnerToKeyMapping(
        query: BaseQuery,
        filterKeyOwnerType: Option[MemberCode],
        filterKeyOwnerUid: String,
    ) extends BaseCommand[v30.ListOwnerToKeyMappingRequest, v30.ListOwnerToKeyMappingResponse, Seq[
          ListOwnerToKeyMappingResult
        ]] {

      override protected def createRequest(): Either[String, v30.ListOwnerToKeyMappingRequest] =
        Right(
          new v30.ListOwnerToKeyMappingRequest(
            baseQuery = Some(query.toProtoV1),
            filterKeyOwnerType =
              filterKeyOwnerType.map(_.toProtoPrimitive).getOrElse("").toProtoUnvalidated,
            filterKeyOwnerUid = filterKeyOwnerUid,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListOwnerToKeyMappingRequest,
      ): Future[v30.ListOwnerToKeyMappingResponse] =
        service.listOwnerToKeyMapping(request)

      override protected def handleResponse(
          response: v30.ListOwnerToKeyMappingResponse
      ): Either[String, Seq[ListOwnerToKeyMappingResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListOwnerToKeyMappingResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListPartyToKeyMapping(
        query: BaseQuery,
        filterParty: String,
    ) extends BaseCommand[v30.ListPartyToKeyMappingRequest, v30.ListPartyToKeyMappingResponse, Seq[
          ListPartyToKeyMappingResult
        ]] {

      override protected def createRequest(): Either[String, v30.ListPartyToKeyMappingRequest] =
        Right(
          new v30.ListPartyToKeyMappingRequest(
            baseQuery = Some(query.toProtoV1),
            filterParty = filterParty,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListPartyToKeyMappingRequest,
      ): Future[v30.ListPartyToKeyMappingResponse] =
        service.listPartyToKeyMapping(request)

      override protected def handleResponse(
          response: v30.ListPartyToKeyMappingResponse
      ): Either[String, Seq[ListPartyToKeyMappingResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListPartyToKeyMappingResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListSynchronizerTrustCertificate(
        query: BaseQuery,
        filterUid: String,
    ) extends BaseCommand[
          v30.ListSynchronizerTrustCertificateRequest,
          v30.ListSynchronizerTrustCertificateResponse,
          Seq[ListSynchronizerTrustCertificateResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListSynchronizerTrustCertificateRequest] =
        Right(
          new v30.ListSynchronizerTrustCertificateRequest(
            baseQuery = Some(query.toProtoV1),
            filterUid = filterUid,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListSynchronizerTrustCertificateRequest,
      ): Future[v30.ListSynchronizerTrustCertificateResponse] =
        service.listSynchronizerTrustCertificate(request)

      override protected def handleResponse(
          response: v30.ListSynchronizerTrustCertificateResponse
      ): Either[String, Seq[ListSynchronizerTrustCertificateResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListSynchronizerTrustCertificateResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListParticipantSynchronizerPermission(
        query: BaseQuery,
        filterUid: String,
    ) extends BaseCommand[
          v30.ListParticipantSynchronizerPermissionRequest,
          v30.ListParticipantSynchronizerPermissionResponse,
          Seq[ListParticipantSynchronizerPermissionResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListParticipantSynchronizerPermissionRequest] =
        Right(
          new v30.ListParticipantSynchronizerPermissionRequest(
            baseQuery = Some(query.toProtoV1),
            filterUid = filterUid,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListParticipantSynchronizerPermissionRequest,
      ): Future[v30.ListParticipantSynchronizerPermissionResponse] =
        service.listParticipantSynchronizerPermission(request)

      override protected def handleResponse(
          response: v30.ListParticipantSynchronizerPermissionResponse
      ): Either[String, Seq[ListParticipantSynchronizerPermissionResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListParticipantSynchronizerPermissionResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListPartyHostingLimits(
        query: BaseQuery,
        filterUid: String,
    ) extends BaseCommand[
          v30.ListPartyHostingLimitsRequest,
          v30.ListPartyHostingLimitsResponse,
          Seq[ListPartyHostingLimitsResult],
        ] {

      override protected def createRequest(): Either[String, v30.ListPartyHostingLimitsRequest] =
        Right(
          new v30.ListPartyHostingLimitsRequest(
            baseQuery = Some(query.toProtoV1),
            filterUid = filterUid,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListPartyHostingLimitsRequest,
      ): Future[v30.ListPartyHostingLimitsResponse] =
        service.listPartyHostingLimits(request)

      override protected def handleResponse(
          response: v30.ListPartyHostingLimitsResponse
      ): Either[String, Seq[ListPartyHostingLimitsResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListPartyHostingLimitsResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListVettedPackages(
        query: BaseQuery,
        filterParticipant: String,
    ) extends BaseCommand[
          v30.ListVettedPackagesRequest,
          v30.ListVettedPackagesResponse,
          Seq[ListVettedPackagesResult],
        ] {

      override protected def createRequest(): Either[String, v30.ListVettedPackagesRequest] =
        Right(
          new v30.ListVettedPackagesRequest(
            baseQuery = Some(query.toProtoV1),
            filterParticipant = filterParticipant,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListVettedPackagesRequest,
      ): Future[v30.ListVettedPackagesResponse] =
        service.listVettedPackages(request)

      override protected def handleResponse(
          response: v30.ListVettedPackagesResponse
      ): Either[String, Seq[ListVettedPackagesResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListVettedPackagesResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListPartyToParticipant(
        query: BaseQuery,
        filterParty: String,
        filterParticipant: String,
    ) extends BaseCommand[
          v30.ListPartyToParticipantRequest,
          v30.ListPartyToParticipantResponse,
          Seq[ListPartyToParticipantResult],
        ] {

      override protected def createRequest(): Either[String, v30.ListPartyToParticipantRequest] =
        Right(
          new v30.ListPartyToParticipantRequest(
            baseQuery = Some(query.toProtoV1),
            filterParty = filterParty,
            filterParticipant = filterParticipant,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListPartyToParticipantRequest,
      ): Future[v30.ListPartyToParticipantResponse] =
        service.listPartyToParticipant(request)

      override protected def handleResponse(
          response: v30.ListPartyToParticipantResponse
      ): Either[String, Seq[ListPartyToParticipantResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListPartyToParticipantResult.fromProtoV30(result))
          .leftMap(_.toString)

    }

    final case class ListSynchronizerParametersState(
        query: BaseQuery,
        filterSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListSynchronizerParametersStateRequest,
          v30.ListSynchronizerParametersStateResponse,
          Seq[ListSynchronizerParametersStateResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListSynchronizerParametersStateRequest] =
        Right(
          v30.ListSynchronizerParametersStateRequest(
            baseQuery = Some(query.toProtoV1),
            filterSynchronizerId = filterSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListSynchronizerParametersStateRequest,
      ): Future[v30.ListSynchronizerParametersStateResponse] =
        service.listSynchronizerParametersState(request)

      override protected def handleResponse(
          response: v30.ListSynchronizerParametersStateResponse
      ): Either[String, Seq[ListSynchronizerParametersStateResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListSynchronizerParametersStateResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListSequencingParametersState(
        query: BaseQuery,
        filterSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListSequencingParametersStateRequest,
          v30.ListSequencingParametersStateResponse,
          Seq[ListSequencingParametersStateResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListSequencingParametersStateRequest] =
        Right(
          v30.ListSequencingParametersStateRequest(
            baseQuery = Some(query.toProtoV1),
            filterSynchronizerId = filterSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListSequencingParametersStateRequest,
      ): Future[v30.ListSequencingParametersStateResponse] =
        service.listSequencingParametersState(request)

      override protected def handleResponse(
          response: v30.ListSequencingParametersStateResponse
      ): Either[String, Seq[ListSequencingParametersStateResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListSequencingParametersStateResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListMediatorSynchronizerState(
        query: BaseQuery,
        filterSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListMediatorSynchronizerStateRequest,
          v30.ListMediatorSynchronizerStateResponse,
          Seq[ListMediatorSynchronizerStateResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListMediatorSynchronizerStateRequest] =
        Right(
          v30.ListMediatorSynchronizerStateRequest(
            baseQuery = Some(query.toProtoV1),
            filterSynchronizerId = filterSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListMediatorSynchronizerStateRequest,
      ): Future[v30.ListMediatorSynchronizerStateResponse] =
        service.listMediatorSynchronizerState(request)

      override protected def handleResponse(
          response: v30.ListMediatorSynchronizerStateResponse
      ): Either[String, Seq[ListMediatorSynchronizerStateResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListMediatorSynchronizerStateResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListSequencerSynchronizerState(
        query: BaseQuery,
        filterSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListSequencerSynchronizerStateRequest,
          v30.ListSequencerSynchronizerStateResponse,
          Seq[ListSequencerSynchronizerStateResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListSequencerSynchronizerStateRequest] =
        Right(
          new v30.ListSequencerSynchronizerStateRequest(
            baseQuery = Some(query.toProtoV1),
            filterSynchronizerId = filterSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListSequencerSynchronizerStateRequest,
      ): Future[v30.ListSequencerSynchronizerStateResponse] =
        service.listSequencerSynchronizerState(request)

      override protected def handleResponse(
          response: v30.ListSequencerSynchronizerStateResponse
      ): Either[String, Seq[ListSequencerSynchronizerStateResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListSequencerSynchronizerStateResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListLsuAnnouncement(
        query: BaseQuery,
        filterSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListLsuAnnouncementRequest,
          v30.ListLsuAnnouncementResponse,
          Seq[ListLsuAnnouncementResult],
        ] {

      override protected def createRequest(): Either[String, v30.ListLsuAnnouncementRequest] =
        Right(
          new ListLsuAnnouncementRequest(
            baseQuery = Some(query.toProtoV1),
            filterSynchronizerId = filterSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListLsuAnnouncementRequest,
      ): Future[v30.ListLsuAnnouncementResponse] =
        service.listLsuAnnouncement(request)

      override protected def handleResponse(
          response: v30.ListLsuAnnouncementResponse
      ): Either[String, Seq[ListLsuAnnouncementResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListLsuAnnouncementResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListLsuSequencerConnectionSuccessor(
        query: BaseQuery,
        filterSequencerId: String,
        filterSuccessorPhysicalSynchronizerId: String,
    ) extends BaseCommand[
          v30.ListLsuSequencerConnectionSuccessorRequest,
          v30.ListLsuSequencerConnectionSuccessorResponse,
          Seq[ListLsuSequencerConnectionSuccessorResult],
        ] {

      override protected def createRequest()
          : Either[String, v30.ListLsuSequencerConnectionSuccessorRequest] =
        Right(
          new ListLsuSequencerConnectionSuccessorRequest(
            baseQuery = Some(query.toProtoV1),
            filterSequencerId = filterSequencerId,
            filterSuccessorPhysicalSynchronizerId = filterSuccessorPhysicalSynchronizerId,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListLsuSequencerConnectionSuccessorRequest,
      ): Future[v30.ListLsuSequencerConnectionSuccessorResponse] =
        service.listLsuSequencerConnectionSuccessor(request)

      override protected def handleResponse(
          response: v30.ListLsuSequencerConnectionSuccessorResponse
      ): Either[String, Seq[ListLsuSequencerConnectionSuccessorResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListLsuSequencerConnectionSuccessorResult.fromProtoV30(result))
          .leftMap(_.toString)
    }

    final case class ListStores()
        extends BaseCommand[v30.ListAvailableStoresRequest, v30.ListAvailableStoresResponse, Seq[
          TopologyStoreId
        ]] {

      override protected def createRequest(): Either[String, v30.ListAvailableStoresRequest] =
        Right(v30.ListAvailableStoresRequest())

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListAvailableStoresRequest,
      ): Future[v30.ListAvailableStoresResponse] =
        service.listAvailableStores(request)

      override protected def handleResponse(
          response: v30.ListAvailableStoresResponse
      ): Either[String, Seq[TopologyStoreId]] =
        ProtoValidation
          .validateLengthThen(
            response.storeIds,
            "store_ids",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((storeId, field) => TopologyStoreId.fromProtoV30(storeId, field))
          .leftMap(_.message)
    }

    @deprecated("Use ListAllV2 instead", since = "3.5")
    final case class ListAll(
        query: BaseQuery,
        excludeMappings: Seq[String],
        filterNamespace: String,
    ) extends BaseCommand[
          v30.ListAllRequest,
          v30.ListAllResponse,
          GenericStoredTopologyTransactions,
        ] {
      override protected def createRequest(): Either[String, v30.ListAllRequest] =
        Right(
          new v30.ListAllRequest(
            baseQuery = Some(query.toProtoV1),
            excludeMappings = excludeMappings.map(_.toProtoUnvalidated),
            filterNamespace = filterNamespace,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListAllRequest,
      ): Future[v30.ListAllResponse] = service.listAll(request)

      override protected def handleResponse(
          response: v30.ListAllResponse
      ): Either[String, GenericStoredTopologyTransactions] =
        response.result
          .fold[Either[String, GenericStoredTopologyTransactions]](
            Right(StoredTopologyTransactions.empty)
          ) { collection =>
            StoredTopologyTransactions.fromProtoV30(collection).leftMap(_.toString)
          }
    }

    final case class ListAllV2(
        query: BaseQuery,
        includeMappings: Seq[String],
        filterNamespace: String,
    ) extends BaseCommand[
          v30.ListAllV2Request,
          v30.ListAllV2Response,
          GenericStoredTopologyTransactions,
        ] {
      override protected def createRequest(): Either[String, v30.ListAllV2Request] =
        Right(
          new v30.ListAllV2Request(
            baseQuery = Some(query.toProtoV1),
            includeMappings = includeMappings.map(_.toProtoUnvalidated),
            filterNamespace = filterNamespace,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ListAllV2Request,
      ): Future[v30.ListAllV2Response] = service.listAllV2(request)

      override protected def handleResponse(
          response: v30.ListAllV2Response
      ): Either[String, GenericStoredTopologyTransactions] =
        response.result
          .fold[Either[String, GenericStoredTopologyTransactions]](
            Right(StoredTopologyTransactions.empty)
          ) { collection =>
            StoredTopologyTransactions.fromProtoV30(collection).leftMap(_.toString)
          }
    }

    @deprecated(
      "Use ExportTopologySnapshotV2 instead",
      since = "3.5",
    )
    final case class ExportTopologySnapshot(
        observer: StreamObserver[ExportTopologySnapshotResponse],
        query: BaseQuery,
        excludeMappings: Seq[String],
        filterNamespace: String,
    ) extends BaseCommand[
          v30.ExportTopologySnapshotRequest,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest(): Either[String, v30.ExportTopologySnapshotRequest] =
        Right(
          new v30.ExportTopologySnapshotRequest(
            baseQuery = Some(query.toProtoV1),
            excludeMappings = excludeMappings.map(_.toProtoUnvalidated),
            filterNamespace = filterNamespace,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ExportTopologySnapshotRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.exportTopologySnapshot(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class ExportTopologySnapshotV2(
        observer: StreamObserver[ExportTopologySnapshotV2Response],
        query: BaseQuery,
        excludeMappings: Seq[String],
        filterNamespace: String,
    ) extends BaseCommand[
          v30.ExportTopologySnapshotV2Request,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest(): Either[String, v30.ExportTopologySnapshotV2Request] =
        Right(
          new v30.ExportTopologySnapshotV2Request(
            baseQuery = Some(query.toProtoV1),
            excludeMappings = excludeMappings.map(_.toProtoUnvalidated),
            filterNamespace = filterNamespace,
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.ExportTopologySnapshotV2Request,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.exportTopologySnapshotV2(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    @deprecated(
      "Use GenesisStateV2 instead",
      since = "3.5",
    )
    final case class GenesisState(
        observer: StreamObserver[GenesisStateResponse],
        synchronizerStore: Option[TopologyStoreId.Synchronizer],
        timestamp: Option[CantonTimestamp],
    ) extends BaseCommand[
          v30.GenesisStateRequest,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest(): Either[String, v30.GenesisStateRequest] =
        Right(
          v30.GenesisStateRequest(
            synchronizerStore.map(_.toProtoV30),
            timestamp.map(_.toProtoTimestamp),
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.GenesisStateRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.genesisState(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class SequencerLsuState(
        store: Option[TopologyStoreId],
        ts: Option[CantonTimestamp],
        observer: StreamObserver[SequencerLsuStateResponse],
    ) extends BaseCommand[
          v30.SequencerLsuStateRequest,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest(): Either[String, v30.SequencerLsuStateRequest] =
        Right(v30.SequencerLsuStateRequest(store.map(_.toProtoV30), ts.map(_.toProtoTimestamp)))

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.SequencerLsuStateRequest,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.sequencerLsuState(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class GenesisStateV2(
        observer: StreamObserver[GenesisStateV2Response],
        synchronizerStore: Option[TopologyStoreId.Synchronizer],
        timestamp: Option[CantonTimestamp],
    ) extends BaseCommand[
          v30.GenesisStateV2Request,
          CancellableContext,
          CancellableContext,
        ] {
      override protected def createRequest(): Either[String, v30.GenesisStateV2Request] =
        Right(
          v30.GenesisStateV2Request(
            synchronizerStore.map(_.toProtoV30),
            timestamp.map(_.toProtoTimestamp),
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.GenesisStateV2Request,
      ): Future[CancellableContext] = {
        val context = Context.current().withCancellation()
        context.run(() => service.genesisStateV2(request, observer))
        Future.successful(context)
      }

      override protected def handleResponse(
          response: CancellableContext
      ): Either[String, CancellableContext] =
        Right(response)

      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    final case class GenerateOnboardingTopologyTransactions(
        protocolVersion: ProtocolVersion,
        temporaryStore: Option[TopologyStoreId.Temporary] = None,
    ) extends BaseCommand[
          v30.GenerateOnboardingTopologyTransactionsRequest,
          v30.GenerateOnboardingTopologyTransactionsResponse,
          SignedTopologyTransactions[TopologyChangeOp, TopologyMapping],
        ] {
      override protected def createRequest()
          : Either[String, v30.GenerateOnboardingTopologyTransactionsRequest] =
        Right(
          v30.GenerateOnboardingTopologyTransactionsRequest(
            protocolVersion = protocolVersion.toProtoPrimitive,
            temporaryStore = temporaryStore.map(id => v30.StoreId.Temporary(id.name.unwrap)),
          )
        )

      override protected def submitRequest(
          service: TopologyManagerReadServiceStub,
          request: v30.GenerateOnboardingTopologyTransactionsRequest,
      ): Future[v30.GenerateOnboardingTopologyTransactionsResponse] =
        service.generateOnboardingTopologyTransactions(request)

      override protected def handleResponse(
          response: v30.GenerateOnboardingTopologyTransactionsResponse
      ) =
        ProtoConverter
          .parseRequired(
            SignedTopologyTransactions
              .fromProtoV30(
                AdminApiResponseValidation.Trusted,
                TopologyTransactionDeserializationContext(TopologyLimitsView.default),
                _,
              ),
            "result",
            response.result,
          )
          .leftMap(_.toString)
    }
  }

  object Aggregation {

    abstract class BaseCommand[Req, Res, Result] extends GrpcAdminCommand[Req, Res, Result] {
      override type Svc = TopologyAggregationServiceStub

      override def createService(channel: ManagedChannel): TopologyAggregationServiceStub =
        v30.TopologyAggregationServiceGrpc.stub(channel)
    }

    final case class ListParties(
        synchronizerIds: Set[SynchronizerId],
        filterParty: String,
        filterParticipant: String,
        asOf: Option[Instant],
        limit: PositiveInt,
    ) extends BaseCommand[v30.ListPartiesRequest, v30.ListPartiesResponse, Seq[
          ListPartiesResult
        ]] {

      override protected def createRequest(): Either[String, v30.ListPartiesRequest] =
        Right(
          v30.ListPartiesRequest(
            synchronizerIds = synchronizerIds.map(_.toProtoPrimitive.toProtoUnvalidated).toSeq,
            filterParty = filterParty,
            filterParticipant = filterParticipant,
            asOf = asOf.map(ts => Timestamp(ts.getEpochSecond)),
            limit = limit.value,
          )
        )

      override protected def submitRequest(
          service: TopologyAggregationServiceStub,
          request: v30.ListPartiesRequest,
      ): Future[v30.ListPartiesResponse] =
        service.listParties(request)

      override protected def handleResponse(
          response: v30.ListPartiesResponse
      ): Either[String, Seq[ListPartiesResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListPartiesResult.fromProtoV30(result))
          .leftMap(_.toString)

      //  command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }

    final case class ListKeyOwners(
        synchronizerIds: Set[SynchronizerId],
        filterKeyOwnerType: Option[MemberCode],
        filterKeyOwnerUid: String,
        asOf: Option[Instant],
        limit: PositiveInt,
        clientVersion: ReleaseVersion,
    ) extends BaseCommand[v30.ListKeyOwnersRequest, v30.ListKeyOwnersResponse, Seq[
          ListKeyOwnersResult
        ]] {

      override protected def createRequest(): Either[String, v30.ListKeyOwnersRequest] =
        Right(
          v30.ListKeyOwnersRequest(
            synchronizerIds = synchronizerIds.toSeq.map(_.toProtoPrimitive.toProtoUnvalidated),
            filterKeyOwnerType =
              filterKeyOwnerType.map(_.toProtoPrimitive).getOrElse("").toProtoUnvalidated,
            filterKeyOwnerUid = filterKeyOwnerUid,
            asOf = asOf.map(ts => Timestamp(ts.getEpochSecond)),
            limit = limit.value,
            baseAggregationRequest = v30.BaseAggregationRequest(clientVersion.toProtoPrimitive).some,
          )
        )

      override protected def submitRequest(
          service: TopologyAggregationServiceStub,
          request: v30.ListKeyOwnersRequest,
      ): Future[v30.ListKeyOwnersResponse] =
        service.listKeyOwners(request)

      override protected def handleResponse(
          response: v30.ListKeyOwnersResponse
      ): Either[String, Seq[ListKeyOwnersResult]] =
        ProtoValidation
          .validateLengthThen(
            response.results,
            "results",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((result, _) => ListKeyOwnersResult.fromProtoV30(result))
          .leftMap(_.toString)

      //  command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout

    }
  }

  object Write {
    abstract class BaseWriteCommand[Req, Res, Ret] extends GrpcAdminCommand[Req, Res, Ret] {
      override type Svc = TopologyManagerWriteServiceStub

      override def createService(channel: ManagedChannel): TopologyManagerWriteServiceStub =
        v30.TopologyManagerWriteServiceGrpc.stub(channel)

      //  command will potentially take a long time
      override def timeoutType: TimeoutType = DefaultUnboundedTimeout
    }

    /** Serializes a [[TopologyMapping]] into a versioned Protobuf request, prioritizing the highest
      * supported [[ProtoVersion]].
      *
      * To add a new version (e.g., v32):
      *   1. Add the type parameter (`ProtoV32`), conversion arg (`toProtoV32`), and wrapper arg
      *      (`wrapV32`).
      *   1. Add an `.attemptVersion` block below with the target version and its feature flag.
      */
    private def serializeTopologyMapping[T, ProtoV30, ProtoV31](
        mapping: TopologyMapping,
        serverVersion: Option[ReleaseVersion],
        toProtoV30: TopologyMapping => Either[String, ProtoV30],
        toProtoV31: TopologyMapping => Either[String, ProtoV31],
    )(
        wrapV30: ProtoV30 => T,
        wrapV31: ProtoV31 => T,
    ): Either[String, T] = {

      // Use v31 if v30 cannot express the mapping (e.g. a PartyToParticipant hosting state is Nominated
      // or Freezing), or if the server accepts v31: such a server rejects a v30 PartyToParticipant
      // mapping while the party has hosting states that v30 cannot express.
      val useV31 = mapping
        .canBeSerializedTo(ProtoVersion(30))
        .isLeft || ReleaseVersion.Feature.topologyMappingProtoV31.supported(serverVersion)

      ProposalMappingSerializer[T](mapping)
        .attemptVersion(
          version = ProtoVersion(31),
          isSupported = useV31,
          serializeAttempt = toProtoV31(_).map(wrapV31),
        )
        .attemptVersion(
          version = ProtoVersion(30),
          isSupported = true,
          serializeAttempt = toProtoV30(_).map(wrapV30),
        )
        .serialize
    }

    /** Builder to attempt serializing a TopologyMapping into a specific Protobuf wrapper type `T`.
      *
      * Ensures that serialization attempts are executed in descending order of the protocol version
      * (e.g., v32 -> v31 -> v30); higher versions are always prioritized regardless of the order in
      * which `.attemptVersion` is called.
      *
      * The highest version that is both supported by the server and successfully serializes will
      * short-circuit the remaining attempts.
      */
    private final class ProposalMappingSerializer[T] private (
        mapping: TopologyMapping,
        attempts: List[ProposalMappingSerializer.Attempt[T]],
    ) {
      def attemptVersion(
          version: ProtoVersion,
          isSupported: Boolean,
          serializeAttempt: TopologyMapping => Either[String, T],
      ): ProposalMappingSerializer[T] =
        new ProposalMappingSerializer(
          mapping,
          ProposalMappingSerializer.Attempt(version, isSupported, serializeAttempt) :: attempts,
        )

      def serialize: Either[String, T] = {
        // Sort so the highest version (e.g., 32, then 31, then 30) is always first
        val sortedAttempts = attempts.sortBy(_.version.v)(Ordering[Int].reverse)

        val executionResult = sortedAttempts.foldLeft[Either[List[String], T]](Left(Nil)) {
          // If an earlier (higher) version succeeded, do nothing
          case (success @ Right(_), _) => success

          // If the server doesn't support this version, keep existing errors and skip
          case (Left(errors), attempt) if !attempt.isSupported => Left(errors)

          // Try serializing, keeping the success or prepending the new error
          case (Left(errors), attempt) =>
            mapping
              .canBeSerializedTo(attempt.version)
              .flatMap(_ => attempt.serialize(mapping))
              .leftMap(err => s"v${attempt.version.v}=$err" :: errors)
        }

        // Reverse the accumulated errors once at the very end
        executionResult.leftMap(errors =>
          s"Cannot serialize mapping: ${errors.reverse.mkString(", ")}"
        )
      }
    }

    private object ProposalMappingSerializer {
      private final case class Attempt[T](
          version: ProtoVersion,
          isSupported: Boolean,
          serialize: TopologyMapping => Either[String, T],
      )

      def apply[T](mapping: TopologyMapping): ProposalMappingSerializer[T] =
        new ProposalMappingSerializer(mapping, Nil)
    }

    /** Adds signed topology transactions to a topology store.
      *
      * @param transactions
      *   The signed topology transactions to add.
      * @param store
      *   The topology store to add the transactions to.
      * @param forceChanges
      *   Force specific changes even if dangerous.
      * @param waitToBecomeEffective
      *   Timeout to wait for the transactions to become effective in the store.
      */
    final case class AddTransactions(
        transactions: Seq[GenericSignedTopologyTransaction],
        store: TopologyStoreId,
        forceChanges: ForceFlags,
        waitToBecomeEffective: Option[NonNegativeDuration],
    ) extends BaseWriteCommand[AddTransactionsRequest, AddTransactionsResponse, Unit] {
      override protected def createRequest(): Either[String, AddTransactionsRequest] =
        Right(
          AddTransactionsRequest(
            transactions.map(_.toProtoV30),
            forceChanges = forceChanges.toProtoV30,
            Some(store.toProtoV30),
            waitToBecomeEffective.map(_.asNonNegativeFiniteApproximation.toProtoPrimitive),
          )
        )
      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: AddTransactionsRequest,
      ): Future[AddTransactionsResponse] = service.addTransactions(request)
      override protected def handleResponse(
          response: AddTransactionsResponse
      ): Either[String, Unit] =
        Either.unit
    }
    @deprecated(
      "Use ImportTopologySnapshotV2 instead",
      since = "3.5",
    )
    final case class ImportTopologySnapshot(
        topologySnapshot: ByteString,
        store: TopologyStoreId,
        waitToBecomeEffective: Option[NonNegativeDuration],
    )(implicit ec: ExecutionContext, loggingContext: ErrorLoggingContext)
        extends BaseWriteCommand[
          ImportTopologySnapshotRequest,
          ImportTopologySnapshotResponse,
          Unit,
        ] {

      override def timeoutType: TimeoutType = ServerEnforcedTimeout

      override protected def createRequest(): Either[String, ImportTopologySnapshotRequest] =
        Right(
          ImportTopologySnapshotRequest(
            topologySnapshot,
            Some(store.toProtoV30),
            waitToBecomeEffective.map(_.asNonNegativeFiniteApproximation.toProtoPrimitive),
          )
        )
      @SuppressWarnings(Array("org.wartremover.warts.Null"))
      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: ImportTopologySnapshotRequest,
      ): Future[ImportTopologySnapshotResponse] =
        GrpcStreamingUtils.streamToServer(
          service.withDeadline(null).importTopologySnapshot,
          bytes =>
            ImportTopologySnapshotRequest(
              bytes,
              Some(store.toProtoV30),
              waitToBecomeEffective.map(_.toProtoPrimitive),
            ),
          new ByteArrayInputStream(topologySnapshot.toByteArray),
        )
      override protected def handleResponse(
          response: ImportTopologySnapshotResponse
      ): Either[String, Unit] = Either.unit
    }

    final case class ImportTopologySnapshotV2(
        topologySnapshotStream: InputStream,
        store: TopologyStoreId,
        waitToBecomeEffective: Option[NonNegativeDuration],
    )(implicit ec: ExecutionContext, loggingContext: ErrorLoggingContext)
        extends BaseWriteCommand[
          Unit,
          ImportTopologySnapshotV2Response,
          Unit,
        ] {
      override protected def createRequest(): Either[String, Unit] =
        Right(())

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: Unit,
      ): Future[ImportTopologySnapshotV2Response] =
        GrpcStreamingUtils.streamToServer(
          service.importTopologySnapshotV2,
          bytes =>
            ImportTopologySnapshotV2Request(
              bytes,
              Some(store.toProtoV30),
              waitToBecomeEffective.map(_.toProtoPrimitive),
            ),
          topologySnapshotStream,
        )

      override protected def handleResponse(
          response: ImportTopologySnapshotV2Response
      ): Either[String, Unit] = Either.unit
    }

    final case class SignTransactions(
        signedTransactions: Seq[GenericSignedTopologyTransaction],
        unsignedTransactions: Seq[TopologyTransaction[TopologyChangeOp, TopologyMapping]],
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint],
        forceFlags: ForceFlags,
    ) extends BaseWriteCommand[SignTransactionsRequest, SignTransactionsResponse, Seq[
          GenericSignedTopologyTransaction
        ]] {
      override protected def createRequest(): Either[String, SignTransactionsRequest] =
        Right(
          SignTransactionsRequest(
            signedTransactions.map(_.toProtoV30),
            signedBy.map(_.toProtoPrimitive.toProtoUnvalidated),
            Some(store.toProtoV30),
            forceFlags.toProtoV30,
            unsignedTransactions.map(_.toByteStringChecked),
          )
        )

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: SignTransactionsRequest,
      ): Future[SignTransactionsResponse] = service.signTransactions(request)

      override protected def handleResponse(
          response: SignTransactionsResponse
      ): Either[String, Seq[GenericSignedTopologyTransaction]] =
        ProtoValidation
          .validateLengthThen(
            response.transactions,
            "transactions",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((tx, _) =>
            SignedTopologyTransaction
              .fromProtoV30(
                AdminApiResponseValidation.Trusted,
                TopologyTransactionDeserializationContext(TopologyLimitsView.default),
                tx,
              )
          )
          .leftMap(_.message)
    }

    final case class GenerateAndSignTransactions(
        baseRequest: BaseWriteRequest,
        proposals: Seq[GenerateAndSignTransactions.Proposal],
        serverVersion: Option[ReleaseVersion],
        store: TopologyStoreId,
        signedBy: Seq[Fingerprint],
        forceFlags: ForceFlags,
    ) extends BaseWriteCommand[
          GenerateAndSignTransactionsRequest,
          GenerateAndSignTransactionsResponse,
          Seq[GenericSignedTopologyTransaction],
        ] {

      override protected def createRequest(): Either[String, GenerateAndSignTransactionsRequest] =
        proposals
          .traverse(_.toGenerateAndSignTransactionProposal(serverVersion))
          .map { proposalsP =>
            GenerateAndSignTransactionsRequest(
              proposalsP,
              Some(baseRequest.toProtoV30),
              signedBy.map(_.toProtoPrimitive.toProtoUnvalidated),
              Some(store.toProtoV30),
              forceFlags.toProtoV30,
            )
          }

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: GenerateAndSignTransactionsRequest,
      ): Future[GenerateAndSignTransactionsResponse] = service.generateAndSignTransactions(request)

      override protected def handleResponse(
          response: GenerateAndSignTransactionsResponse
      ): Either[String, Seq[GenericSignedTopologyTransaction]] =
        ProtoValidation
          .validateLengthThen(
            response.transactions,
            "transactions",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          )((tx, _) =>
            SignedTopologyTransaction
              .fromProtoV30(
                AdminApiResponseValidation.Trusted,
                TopologyTransactionDeserializationContext(TopologyLimitsView.default),
                tx,
              )
          )
          .leftMap(_.message)
    }

    object GenerateAndSignTransactions {
      final case class Proposal(
          mapping: TopologyMapping,
          change: TopologyChangeOp = TopologyChangeOp.Replace,
          serial: Option[PositiveInt] = None,
      ) {
        def toGenerateAndSignTransactionProposal(
            serverVersion: Option[ReleaseVersion]
        ): Either[String, GenerateAndSignTransactionsRequest.Proposal] =
          serializeTopologyMapping(
            mapping,
            serverVersion,
            _.toProtoV30,
            _.toProtoV31,
          )(
            GenerateAndSignTransactionsRequest.Proposal.Mapping.V30(_),
            GenerateAndSignTransactionsRequest.Proposal.Mapping.V31(_),
          ).map(protoMapping =>
            GenerateAndSignTransactionsRequest.Proposal(
              change.toProto,
              serial.map(_.value).getOrElse(0),
              protoMapping,
            )
          )
      }
    }

    final case class GenerateTransactions(
        baseRequest: BaseWriteRequest,
        proposals: Seq[GenerateTransactions.Proposal],
        serverVersion: Option[ReleaseVersion],
        store: Option[TopologyStoreId] = None,
    ) extends BaseWriteCommand[
          GenerateTransactionsRequest,
          GenerateTransactionsResponse,
          Seq[TopologyTransaction[TopologyChangeOp, TopologyMapping]],
        ] {

      override protected def createRequest(): Either[String, GenerateTransactionsRequest] =
        proposals
          .traverse(_.toGenerateTransactionProposal(serverVersion))
          .map(
            GenerateTransactionsRequest(_, Some(baseRequest.toProtoV30), store.map(_.toProtoV30))
          )

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: GenerateTransactionsRequest,
      ): Future[GenerateTransactionsResponse] = service.generateTransactions(request)

      override protected def handleResponse(
          response: GenerateTransactionsResponse
      ): Either[String, Seq[TopologyTransaction[TopologyChangeOp, TopologyMapping]]] =
        ProtoValidation
          .validateLengthThen(
            response.generatedTransactions,
            "generated_transactions",
            AdminApiResponseValidation.Trusted,
            AdminApiResponseValidation.NoLengthLimit,
          ) { case (generatedTransaction, _) =>
            val serializedTransaction = generatedTransaction.serializedTransaction
            val serializedHash = generatedTransaction.transactionHash
            for {
              parsedTopologyTransaction <-
                TopologyTransaction.fromByteString(
                  AdminApiResponseValidation.Trusted,
                  TopologyTransactionDeserializationContext(TopologyLimitsView.default),
                  serializedTransaction,
                )
              // We don't really need the hash from the response here because we can re-build it from the deserialized
              // topology transaction. But users of the API without access to this code wouldn't be able to do that,
              // which is why the hash is returned by the API. Let's still verify that they match here.
              parsedHash <- Hash
                .fromByteString(serializedHash)
                .leftMap(err =>
                  ProtoDeserializationError
                    .ValueDeserializationError(err.toString, "transaction_hash")
                )
              _ = Either.cond(
                parsedTopologyTransaction.hash.hash.compare(parsedHash) == 0,
                (),
                ProtoDeserializationError
                  .InvariantViolation(None, "Response hash did not match transaction hash"),
              )
            } yield parsedTopologyTransaction
          }
          .leftMap(_.message)
    }

    object GenerateTransactions {
      final case class Proposal(
          mapping: TopologyMapping,
          store: TopologyStoreId,
          change: TopologyChangeOp = TopologyChangeOp.Replace,
          serial: Option[PositiveInt] = None,
      ) {
        def toGenerateTransactionProposal(
            serverVersion: Option[ReleaseVersion]
        ): Either[String, GenerateTransactionsRequest.Proposal] =
          serializeTopologyMapping(
            mapping,
            serverVersion,
            _.toProtoV30,
            _.toProtoV31,
          )(
            GenerateTransactionsRequest.Proposal.Mapping.V30(_),
            GenerateTransactionsRequest.Proposal.Mapping.V31(_),
          ).map(protoMapping =>
            GenerateTransactionsRequest.Proposal(
              change.toProto,
              serial.map(_.value).getOrElse(0),
              protoMapping,
              Some(store.toProtoV30),
            )
          )
      }
    }

    final case class Propose[M <: TopologyMapping: ClassTag](
        baseRequest: BaseWriteRequest,
        mapping: Either[String, M],
        signedBy: Seq[Fingerprint],
        change: TopologyChangeOp,
        serial: Option[PositiveInt],
        mustFullyAuthorize: Boolean,
        forceChanges: ForceFlags,
        store: TopologyStoreId,
        waitToBecomeEffective: Option[NonNegativeDuration],
        serverVersion: Option[ReleaseVersion],
        protocolVersion: Option[ProtocolVersion],
    ) extends BaseWriteCommand[
          AuthorizeRequest,
          AuthorizeResponse,
          SignedTopologyTransaction[TopologyChangeOp, M],
        ] {

      override protected def createRequest(): Either[String, AuthorizeRequest] = mapping.flatMap {
        m =>
          serializeTopologyMapping(
            m,
            serverVersion,
            _.toProtoV30,
            _.toProtoV31,
          )(
            AuthorizeRequest.Proposal.Mapping.V30(_),
            AuthorizeRequest.Proposal.Mapping.V31(_),
          ).map(protoMapping =>
            AuthorizeRequest(
              Proposal(
                AuthorizeRequest.Proposal(
                  change.toProto,
                  serial.map(_.value).getOrElse(0),
                  protoMapping,
                  protocolVersion.map(_.toProtoPrimitive),
                )
              ),
              mustFullyAuthorize = mustFullyAuthorize,
              forceChanges = forceChanges.toProtoV30,
              signedBy = signedBy.map(_.toProtoPrimitive.toProtoUnvalidated),
              store = Some(store.toProtoV30),
              waitToBecomeEffective =
                waitToBecomeEffective.map(_.asNonNegativeFiniteApproximation.toProtoPrimitive),
            )
          )
      }

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: AuthorizeRequest,
      ): Future[AuthorizeResponse] = service.authorize(request)

      override protected def handleResponse(
          response: AuthorizeResponse
      ): Either[String, SignedTopologyTransaction[TopologyChangeOp, M]] = response.transaction
        .toRight("no transaction in response")
        .flatMap(
          SignedTopologyTransaction
            .fromProtoV30(
              AdminApiResponseValidation.Trusted,
              TopologyTransactionDeserializationContext(TopologyLimitsView.default),
              _,
            )
            .leftMap(_.message)
            .flatMap(tx =>
              tx.selectMapping[M]
                .toRight(
                  s"Expected mapping ${ClassTag[M].getClass.getSimpleName}, but received: ${tx.mapping.getClass.getSimpleName}"
                )
            )
        )
    }
    object Propose {
      def apply[M <: TopologyMapping: ClassTag](
          baseRequest: BaseWriteRequest,
          mapping: M,
          signedBy: Seq[Fingerprint],
          store: TopologyStoreId,
          serial: Option[PositiveInt] = None,
          change: TopologyChangeOp = TopologyChangeOp.Replace,
          mustFullyAuthorize: Boolean = false,
          forceChanges: ForceFlags = ForceFlags.none,
          waitToBecomeEffective: Option[NonNegativeDuration],
          serverVersion: Option[ReleaseVersion],
      ): Propose[M] =
        Propose(
          baseRequest,
          Right(mapping),
          signedBy,
          change,
          serial,
          mustFullyAuthorize,
          forceChanges,
          store,
          waitToBecomeEffective,
          serverVersion,
          protocolVersion = None,
        )

    }

    final case class Authorize[M <: TopologyMapping: ClassTag](
        transactionHash: String,
        mustFullyAuthorize: Boolean,
        signedBy: Seq[Fingerprint],
        store: TopologyStoreId,
        waitToBecomeEffective: Option[NonNegativeDuration] = None,
    ) extends BaseWriteCommand[
          AuthorizeRequest,
          AuthorizeResponse,
          SignedTopologyTransaction[TopologyChangeOp, M],
        ] {

      override protected def createRequest(): Either[String, AuthorizeRequest] = Right(
        AuthorizeRequest(
          TransactionHash(transactionHash),
          mustFullyAuthorize = mustFullyAuthorize,
          forceChanges = Seq.empty[v30.ForceFlag],
          signedBy = signedBy.map(_.toProtoPrimitive.toProtoUnvalidated),
          store = Some(store.toProtoV30),
          waitToBecomeEffective.map(_.asNonNegativeFiniteApproximation.toProtoPrimitive),
        )
      )

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: AuthorizeRequest,
      ): Future[AuthorizeResponse] = service.authorize(request)

      override protected def handleResponse(
          response: AuthorizeResponse
      ): Either[String, SignedTopologyTransaction[TopologyChangeOp, M]] = response.transaction
        .toRight("no transaction in response")
        .flatMap(
          SignedTopologyTransaction
            .fromProtoV30(
              AdminApiResponseValidation.Trusted,
              TopologyTransactionDeserializationContext(TopologyLimitsView.default),
              _,
            )
            .leftMap(_.message)
            .flatMap(tx =>
              tx.selectMapping[M]
                .toRight(
                  s"Expected mapping ${ClassTag[M].getClass.getSimpleName}, but received: ${tx.mapping.getClass.getSimpleName}"
                )
            )
        )
    }

    final case class CreateTemporaryStore(name: String, protocolVersion: ProtocolVersion)
        extends BaseWriteCommand[
          v30.CreateTemporaryTopologyStoreRequest,
          v30.CreateTemporaryTopologyStoreResponse,
          TopologyStoreId.Temporary,
        ] {
      override protected def createRequest()
          : Either[String, v30.CreateTemporaryTopologyStoreRequest] = Right(
        v30.CreateTemporaryTopologyStoreRequest(name, protocolVersion.toProtoPrimitive)
      )

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: CreateTemporaryTopologyStoreRequest,
      ): Future[CreateTemporaryTopologyStoreResponse] =
        service.createTemporaryTopologyStore(request)

      override protected def handleResponse(
          response: CreateTemporaryTopologyStoreResponse
      ): Either[String, TopologyStoreId.Temporary] =
        ProtoConverter
          .parseRequired(
            TopologyStoreId.Temporary.fromProtoV30,
            "store_id",
            response.storeId,
          )
          .leftMap(_.toString)
    }

    final case class DropTemporaryStore(temporaryStoreId: TopologyStoreId.Temporary)
        extends BaseWriteCommand[
          v30.DropTemporaryTopologyStoreRequest,
          v30.DropTemporaryTopologyStoreResponse,
          Unit,
        ] {
      override protected def createRequest()
          : Either[String, v30.DropTemporaryTopologyStoreRequest] = Right(
        v30.DropTemporaryTopologyStoreRequest(Some(temporaryStoreId.toProtoV30.getTemporary))
      )

      override protected def submitRequest(
          service: TopologyManagerWriteServiceStub,
          request: DropTemporaryTopologyStoreRequest,
      ): Future[DropTemporaryTopologyStoreResponse] =
        service.dropTemporaryTopologyStore(request)

      override protected def handleResponse(
          response: DropTemporaryTopologyStoreResponse
      ): Either[String, Unit] =
        Right(())
    }

  }

  object Init {

    abstract class BaseInitializationService[Req, Resp, Res]
        extends GrpcAdminCommand[Req, Resp, Res] {
      override type Svc = IdentityInitializationServiceStub
      override def createService(channel: ManagedChannel): IdentityInitializationServiceStub =
        v30.IdentityInitializationServiceGrpc.stub(channel)
    }

    final case class InitId(
        identifier: String,
        namespace: String,
        delegations: Seq[GenericSignedTopologyTransaction],
    ) extends BaseInitializationService[v30.InitIdRequest, v30.InitIdResponse, Unit] {

      override protected def createRequest(): Either[String, v30.InitIdRequest] =
        Right(v30.InitIdRequest(identifier, namespace, delegations.map(_.toProtoV30)))

      override protected def submitRequest(
          service: IdentityInitializationServiceStub,
          request: v30.InitIdRequest,
      ): Future[v30.InitIdResponse] =
        service.initId(request)

      override protected def handleResponse(response: v30.InitIdResponse): Either[String, Unit] =
        Either.unit
    }

    final case class GetId()
        extends BaseInitializationService[v30.GetIdRequest, v30.GetIdResponse, UniqueIdentifier] {
      override protected def createRequest(): Either[String, v30.GetIdRequest] =
        Right(v30.GetIdRequest())

      override protected def submitRequest(
          service: IdentityInitializationServiceStub,
          request: v30.GetIdRequest,
      ): Future[v30.GetIdResponse] =
        service.getId(request)

      override protected def handleResponse(
          response: v30.GetIdResponse
      ): Either[String, UniqueIdentifier] =
        ProtoValidation
          .validate(
            response.uniqueIdentifier,
            "unique_identifier",
            AdminApiResponseValidation.Trusted,
          )
          .leftMap(_.message)
          .flatMap { uniqueIdentifier =>
            if (uniqueIdentifier.nonEmpty)
              UniqueIdentifier.fromProtoPrimitive_(uniqueIdentifier).leftMap(_.message)
            else
              Left(
                s"Node is not initialized and therefore does not have an Id assigned yet."
              )
          }
    }
  }
}
