// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.commands

import cats.implicits.toTraverseOps
import cats.syntax.either.*
import com.digitalasset.canton.admin.api.client.AdminApiResponseValidation
import com.digitalasset.canton.sequencer.admin.v30.SequencerBftAdministrationServiceGrpc.SequencerBftAdministrationServiceStub
import com.digitalasset.canton.sequencer.admin.v30.{
  AddPeerEndpointRequest,
  AddPeerEndpointResponse,
  GetOrderingTopologyRequest,
  GetOrderingTopologyResponse,
  GetPeerNetworkStatusRequest,
  GetPeerNetworkStatusResponse,
  GetWriteReadinessRequest,
  GetWriteReadinessResponse,
  ListConfiguredEndpointsRequest,
  ListConfiguredEndpointsResponse,
  RemovePeerEndpointRequest,
  RemovePeerEndpointResponse,
  SequencerBftAdministrationServiceGrpc,
  SetPerformanceMetricsEnabledRequest,
  SetPerformanceMetricsEnabledResponse,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.admin.SequencerBftAdminData.{
  OrderingTopology,
  PeerNetworkStatus,
  WriteReadiness,
  endpointFromProto,
  endpointIdToProto,
  endpointToProto,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.P2PEndpoint
import com.digitalasset.canton.topology.SequencerId
import io.grpc.ManagedChannel

import scala.concurrent.Future

object SequencerBftAdminCommands {

  abstract class BaseSequencerBftAdministrationCommand[Req, Rep, Res]
      extends GrpcAdminCommand[Req, Rep, Res] {

    override type Svc =
      SequencerBftAdministrationServiceStub

    override def createService(
        channel: ManagedChannel
    ): SequencerBftAdministrationServiceStub =
      SequencerBftAdministrationServiceGrpc.stub(channel)
  }

  final case class AddPeerEndpoint(endpoint: P2PEndpoint)
      extends BaseSequencerBftAdministrationCommand[
        AddPeerEndpointRequest,
        AddPeerEndpointResponse,
        Unit,
      ] {

    override protected def createRequest(): Either[String, AddPeerEndpointRequest] = Right(
      AddPeerEndpointRequest(Some(endpointToProto(endpoint)))
    )

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: AddPeerEndpointRequest,
    ): Future[AddPeerEndpointResponse] =
      service.addPeerEndpoint(request)

    override protected def handleResponse(
        response: AddPeerEndpointResponse
    ): Either[String, Unit] =
      Either.unit
  }

  final case class RemovePeerEndpoint(endpointId: P2PEndpoint.Id)
      extends BaseSequencerBftAdministrationCommand[
        RemovePeerEndpointRequest,
        RemovePeerEndpointResponse,
        Unit,
      ] {

    override protected def createRequest(): Either[String, RemovePeerEndpointRequest] = Right(
      RemovePeerEndpointRequest(Some(endpointIdToProto(endpointId)))
    )

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: RemovePeerEndpointRequest,
    ): Future[RemovePeerEndpointResponse] =
      service.removePeerEndpoint(request)

    override protected def handleResponse(
        response: RemovePeerEndpointResponse
    ): Either[String, Unit] =
      Either.unit
  }

  final case object ListConfiguredEndpoints
      extends BaseSequencerBftAdministrationCommand[
        ListConfiguredEndpointsRequest,
        ListConfiguredEndpointsResponse,
        Seq[(P2PEndpoint, Option[SequencerId])],
      ] {

    override protected def createRequest(): Either[String, ListConfiguredEndpointsRequest] = Right(
      ListConfiguredEndpointsRequest()
    )

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: ListConfiguredEndpointsRequest,
    ): Future[ListConfiguredEndpointsResponse] =
      service.listConfiguredEndpoints(request)

    override protected def handleResponse(
        response: ListConfiguredEndpointsResponse
    ): Either[String, Seq[(P2PEndpoint, Option[SequencerId])]] =
      response.endpoints
        .map { peerEndpointAndSequencerId =>
          for {
            endpoint <- endpointFromProto(peerEndpointAndSequencerId)
            sequencerIdO <- peerEndpointAndSequencerId.sequencerId
              .map(
                SequencerId
                  .fromProtoPrimitive(_, "sequencerId")
                  .leftMap(err => s"Failed to parse sequencerId: $err")
              )
              .sequence
          } yield (endpoint, sequencerIdO)
        }
        .sequence
        .leftMap(err => s"Failed to parse response: $err")
  }

  final case class GetPeerNetworkStatus(endpoints: Option[Iterable[P2PEndpoint.Id]])
      extends BaseSequencerBftAdministrationCommand[
        GetPeerNetworkStatusRequest,
        GetPeerNetworkStatusResponse,
        PeerNetworkStatus,
      ] {

    override protected def createRequest(): Either[String, GetPeerNetworkStatusRequest] = Right(
      GetPeerNetworkStatusRequest(
        endpoints.getOrElse(Iterable.empty).map(endpointIdToProto).toSeq
      )
    )

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: GetPeerNetworkStatusRequest,
    ): Future[GetPeerNetworkStatusResponse] =
      service.getPeerNetworkStatus(request)

    override protected def handleResponse(
        response: GetPeerNetworkStatusResponse
    ): Either[String, PeerNetworkStatus] =
      PeerNetworkStatus.fromProto(response)
  }

  final case object GetWriteReadiness
      extends BaseSequencerBftAdministrationCommand[
        GetWriteReadinessRequest,
        GetWriteReadinessResponse,
        WriteReadiness,
      ] {

    override protected def createRequest(): Either[String, GetWriteReadinessRequest] =
      Right(GetWriteReadinessRequest())

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: GetWriteReadinessRequest,
    ): Future[GetWriteReadinessResponse] =
      service.getWriteReadiness(request)

    override protected def handleResponse(
        response: GetWriteReadinessResponse
    ): Either[String, WriteReadiness] =
      WriteReadiness.fromProto(response)
  }

  final case class GetOrderingTopology()
      extends BaseSequencerBftAdministrationCommand[
        GetOrderingTopologyRequest,
        GetOrderingTopologyResponse,
        OrderingTopology,
      ] {

    override protected def createRequest(): Either[String, GetOrderingTopologyRequest] = Right(
      GetOrderingTopologyRequest()
    )

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: GetOrderingTopologyRequest,
    ): Future[GetOrderingTopologyResponse] =
      service.getOrderingTopology(request)

    override protected def handleResponse(
        response: GetOrderingTopologyResponse
    ): Either[String, OrderingTopology] =
      OrderingTopology.fromProto(AdminApiResponseValidation.Trusted, response)
  }

  final case class SetPerformanceMetricsEnabled(enabled: Boolean)
      extends BaseSequencerBftAdministrationCommand[
        SetPerformanceMetricsEnabledRequest,
        SetPerformanceMetricsEnabledResponse,
        Unit,
      ] {

    override protected def createRequest(): Either[String, SetPerformanceMetricsEnabledRequest] =
      Right(SetPerformanceMetricsEnabledRequest(enabled))

    override protected def submitRequest(
        service: SequencerBftAdministrationServiceStub,
        request: SetPerformanceMetricsEnabledRequest,
    ): Future[SetPerformanceMetricsEnabledResponse] =
      service.setPerformanceMetricsEnabled(request)

    override protected def handleResponse(
        response: SetPerformanceMetricsEnabledResponse
    ): Either[String, Unit] =
      Either.unit
  }
}
