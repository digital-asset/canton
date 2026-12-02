// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.http.json.v2

import com.daml.grpc.adapter.ExecutionSequencerFactory
import com.daml.ledger.api.v2.{reassignment, state_service}
import com.digitalasset.canton.auth.AuthInterceptor
import com.digitalasset.canton.http.json.v2.CirceRelaxedCodec.deriveRelaxedCodec
import com.digitalasset.canton.http.json.v2.Endpoints.{CallerContext, TracedInput}
import com.digitalasset.canton.http.json.v2.JsContractEntry.{
  JsActiveContract,
  JsContractEntry,
  JsIncompleteAssigned,
  JsIncompleteUnassigned,
}
import com.digitalasset.canton.http.json.v2.JsSchema.DirectScalaPbRwImplicits.*
import com.digitalasset.canton.http.json.v2.JsSchema.{JsCantonError, JsEvent}
import com.digitalasset.canton.http.{ServerRequestTimeout, WebsocketConfig}
import com.digitalasset.canton.ledger.client.LedgerClient
import com.digitalasset.canton.logging.audit.ApiRequestLogger
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext
import com.google.protobuf.ByteString
import com.google.protobuf.timestamp.Timestamp
import io.circe.generic.extras.semiauto.deriveConfiguredCodec
import io.circe.{Codec, Decoder, Encoder}
import io.grpc.stub.StreamObserver
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.Materializer
import org.apache.pekko.stream.scaladsl.Flow
import sttp.capabilities.pekko.PekkoStreams
import sttp.tapir.generic.auto.*
import sttp.tapir.json.circe.*
import sttp.tapir.{AnyEndpoint, CodecFormat, Schema, query, webSocketBody}

import scala.concurrent.{ExecutionContext, Future}

@SuppressWarnings(Array("com.digitalasset.canton.DirectGrpcServiceInvocation"))
class JsStateService(
    ledgerClient: LedgerClient,
    protocolConverters: ProtocolConverters,
    override protected val requestLogger: ApiRequestLogger,
    val loggerFactory: NamedLoggerFactory,
)(implicit
    val executionContext: ExecutionContext,
    val esf: ExecutionSequencerFactory,
    materializer: Materializer,
    wsConfig: WebsocketConfig,
    serverRequestTimeout: ServerRequestTimeout,
    val authInterceptor: AuthInterceptor,
) extends Endpoints
    with NamedLogging {

  import JsStateService.*

  private def stateServiceClient(token: Option[String])(implicit
      traceContext: TraceContext
  ): state_service.StateServiceGrpc.StateServiceStub =
    ledgerClient.serviceClient(state_service.StateServiceGrpc.stub, token)

  def endpoints() = List(
    websocket(
      activeContractsEndpoint,
      getActiveContractsStream,
    ),
    asList(
      activeContractsListEndpoint,
      getActiveContractsStream,
    ),
    withServerLogic(JsStateService.activeContractsPageEndpoint, getActiveContractsPage),
    withServerLogic(JsStateService.queryActiveContractsPageEndpoint, getActiveContractsPage),
    withServerLogic(JsStateService.getConnectedSynchronizersEndpoint, getConnectedSynchronizers),
    withServerLogic(
      JsStateService.getLedgerEndEndpoint,
      getLedgerEnd,
    ),
    withServerLogic(
      JsStateService.getLastPrunedOffsetsEndpoint,
      getLatestPrunedOffsets,
    ),
    withServerLogic(
      JsStateService.convertRecordTimeToOffset,
      convertRecordTimeToOffset,
    ),
    websocket(hostedPartiesEndpoint, getHostedPartiesStream),
    asList(hostedPartiesListEndpoint, getHostedPartiesStream),
    withServerLogic(JsStateService.hostedPartiesPageEndpoint, getHostedPartiesPage),
  )

  private def getHostedPartiesStream(
      caller: CallerContext
  ): TracedInput[Unit] => Flow[
    state_service.GetHostedPartiesRequest,
    state_service.GetHostedPartiesResponse,
    NotUsed,
  ] =
    _ => {
      implicit val tc: TraceContext = caller.traceContext()
      prepareSingleWsStream(
        (
            req: state_service.GetHostedPartiesRequest,
            obs: StreamObserver[state_service.GetHostedPartiesResponse],
        ) => stateServiceClient(caller.token()).getHostedParties(req, obs),
        Future.successful(_: state_service.GetHostedPartiesResponse),
      )
    }

  private def getHostedPartiesPage(
      callerContext: CallerContext
  ): TracedInput[state_service.GetHostedPartiesPageRequest] => Future[
    Either[JsCantonError, state_service.GetHostedPartiesPageResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    req =>
      stateServiceClient(callerContext.token())
        .getHostedPartiesPage(req.in)
        .resultToRight
  }

  private def getConnectedSynchronizers(
      callerContext: CallerContext
  ): TracedInput[(Option[String], Option[String], Option[String])] => Future[
    Either[JsCantonError, state_service.GetConnectedSynchronizersResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    req =>
      stateServiceClient(callerContext.token())
        .getConnectedSynchronizers(
          state_service
            .GetConnectedSynchronizersRequest(
              party = req.in._1.getOrElse(""),
              participantId = req.in._2.getOrElse(""),
              identityProviderId = req.in._3.getOrElse(""),
            )
        )
        .resultToRight
  }

  private def getLedgerEnd(
      callerContext: CallerContext
  ): TracedInput[List[String]] => Future[
    Either[JsCantonError, state_service.GetLedgerEndResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    req =>
      stateServiceClient(callerContext.token())
        .getLedgerEnd(state_service.GetLedgerEndRequest(req.in))
        .resultToRight
  }

  private def getLatestPrunedOffsets(
      callerContext: CallerContext
  ): TracedInput[Unit] => Future[
    Either[JsCantonError, state_service.GetLatestPrunedOffsetsResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    _ =>
      stateServiceClient(callerContext.token())
        .getLatestPrunedOffsets(state_service.GetLatestPrunedOffsetsRequest())
        .resultToRight
  }

  private def convertRecordTimeToOffset(
      callerContext: CallerContext
  ): TracedInput[(Timestamp, Option[String])] => Future[
    Either[JsCantonError, state_service.ConvertRecordTimeToOffsetResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    req =>
      stateServiceClient(callerContext.token())
        .convertRecordTimeToOffset(
          state_service.ConvertRecordTimeToOffsetRequest(
            Some(req.in._1),
            req.in._2.getOrElse(""),
          )
        )
        .resultToRight
  }

  private def getActiveContractsStream(
      caller: CallerContext
  ): TracedInput[Unit] => Flow[
    state_service.GetActiveContractsRequest,
    JsGetActiveContractsResponse,
    NotUsed,
  ] =
    _ => {
      implicit val tc: TraceContext = caller.traceContext()
      prepareSingleWsStream(
        (
            req: state_service.GetActiveContractsRequest,
            obs: StreamObserver[state_service.GetActiveContractsResponse],
        ) => stateServiceClient(caller.token()).getActiveContracts(req, obs),
        (r: state_service.GetActiveContractsResponse) =>
          protocolConverters.GetActiveContractsResponse.toJson(r),
      )
    }

  private def getActiveContractsPage(
      callerContext: CallerContext
  ): TracedInput[state_service.GetActiveContractsPageRequest] => Future[
    Either[JsCantonError, JsGetActiveContractsPageResponse]
  ] = {
    implicit val traceContext: TraceContext = callerContext.traceContext()

    request =>
      stateServiceClient(callerContext.token())
        .getActiveContractsPage(request.in)
        .flatMap(protocolConverters.GetActiveContractsPageResponse.toJson)
        .resultToRight
  }
}

object JsStateService extends DocumentationEndpoints {
  import Endpoints.*
  import JsSchema.JsServicesCommonCodecs.*
  import JsStateServiceCodecs.*

  private lazy val state = v2Endpoint.in(sttp.tapir.stringToPath("state"))
  private lazy val stateWebsocket = v2WebsocketEndpoint.in(sttp.tapir.stringToPath("state"))

  val activeContractsEndpoint = stateWebsocket.get
    .in(sttp.tapir.stringToPath("active-contracts"))
    .out(
      webSocketBody[
        state_service.GetActiveContractsRequest,
        CodecFormat.Json,
        Either[JsCantonError, JsGetActiveContractsResponse],
        CodecFormat.Json,
      ](PekkoStreams)
    )
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_ACTIVE_CONTRACTS)

  val activeContractsListEndpoint = state.post
    .in(sttp.tapir.stringToPath("active-contracts"))
    .in(jsonBody[state_service.GetActiveContractsRequest])
    .out(jsonBody[Seq[JsGetActiveContractsResponse]])
    .description(
      s"""Query active contracts list (blocking call).
        |Querying active contracts is an expensive operation and if possible should not be repeated often.
        |Consider querying active contracts initially (for a given offset)
        |and then repeatedly call one of `/v2/updates/...`endpoints  to get subsequent modifications.
        |You can also use websockets to get updates with better performance.
        |
        |${createProtoRef(state_service.StateServiceGrpc.METHOD_GET_ACTIVE_CONTRACTS)}
        |""".stripMargin
    )
    .inStreamListParamsAndDescription()

  // GET with body: kept for backwards compatibility; do not add new endpoints with this pattern
  @SuppressWarnings(Array("com.digitalasset.canton.GetEndpointWithBody"))
  val activeContractsPageEndpoint = state.get
    .in(sttp.tapir.stringToPath("active-contracts-page"))
    .in(jsonBody[state_service.GetActiveContractsPageRequest])
    .out(jsonBody[JsGetActiveContractsPageResponse])
    .deprecated()
    .description(s"""|
           |Deprecated
           |
           |Use POST version of this endpoint
       """.stripMargin.trim)

  val queryActiveContractsPageEndpoint = state.post
    .in(sttp.tapir.stringToPath("active-contracts-page"))
    .in(jsonBody[state_service.GetActiveContractsPageRequest])
    .out(jsonBody[JsGetActiveContractsPageResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_ACTIVE_CONTRACTS_PAGE)

  val getConnectedSynchronizersEndpoint = state.get
    .in(sttp.tapir.stringToPath("connected-synchronizers"))
    .in(query[Option[String]]("party"))
    .in(query[Option[String]]("participantId"))
    .in(query[Option[String]]("identityProviderId"))
    .out(jsonBody[state_service.GetConnectedSynchronizersResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_CONNECTED_SYNCHRONIZERS)

  val getLedgerEndEndpoint = state.get
    .in(sttp.tapir.stringToPath("ledger-end"))
    .in(query[List[String]]("synchronizer_id"))
    .out(jsonBody[state_service.GetLedgerEndResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_LEDGER_END)

  val getLastPrunedOffsetsEndpoint = state.get
    .in(sttp.tapir.stringToPath("latest-pruned-offsets"))
    .out(jsonBody[state_service.GetLatestPrunedOffsetsResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_LATEST_PRUNED_OFFSETS)

  val convertRecordTimeToOffset = state.get
    .in(sttp.tapir.stringToPath("convert-record-time-to-offset"))
    .in(query[Timestamp]("record-time"))
    .in(query[Option[String]]("synchronizer-id"))
    .out(jsonBody[state_service.ConvertRecordTimeToOffsetResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_CONVERT_RECORD_TIME_TO_OFFSET)

  val hostedPartiesPageEndpoint = state.post
    .in(sttp.tapir.stringToPath("hosted-parties-page"))
    .in(jsonBody[state_service.GetHostedPartiesPageRequest])
    .out(jsonBody[state_service.GetHostedPartiesPageResponse])
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_HOSTED_PARTIES_PAGE)

  val hostedPartiesEndpoint = stateWebsocket.get
    .in(sttp.tapir.stringToPath("hosted-parties"))
    .out(
      webSocketBody[
        state_service.GetHostedPartiesRequest,
        CodecFormat.Json,
        Either[JsCantonError, state_service.GetHostedPartiesResponse],
        CodecFormat.Json,
      ](PekkoStreams)
    )
    .protoRef(state_service.StateServiceGrpc.METHOD_GET_HOSTED_PARTIES)

  val hostedPartiesListEndpoint = state.post
    .in(sttp.tapir.stringToPath("hosted-parties"))
    .in(jsonBody[state_service.GetHostedPartiesRequest])
    .out(jsonBody[Seq[state_service.GetHostedPartiesResponse]])
    .description(
      s"""Query a hosted parties snapshot (blocking call).
         |Use the paged endpoint or websockets for large snapshots.
         |After the snapshot, stream topology updates from `/v2/updates`
         |starting at the `hostedAtOffset` of the responses.
         |
         |${createProtoRef(state_service.StateServiceGrpc.METHOD_GET_HOSTED_PARTIES)}
         |""".stripMargin
    )
    .inStreamListParamsAndDescription()

  override def documentation: Seq[AnyEndpoint] = Seq(
    activeContractsEndpoint,
    activeContractsListEndpoint,
    activeContractsPageEndpoint,
    queryActiveContractsPageEndpoint,
    getConnectedSynchronizersEndpoint,
    getLedgerEndEndpoint,
    getLastPrunedOffsetsEndpoint,
    convertRecordTimeToOffset,
    hostedPartiesEndpoint,
    hostedPartiesListEndpoint,
    hostedPartiesPageEndpoint,
  )
}

object JsContractEntry {
  sealed trait JsContractEntry

  case object JsEmpty extends JsContractEntry
  final case class JsIncompleteAssigned(
      assignedEvent: JsAssignedEvent,
      synchronizerId: String,
      recordTime: Option[com.google.protobuf.timestamp.Timestamp],
  ) extends JsContractEntry
  final case class JsIncompleteUnassigned(
      createdEvent: JsEvent.CreatedEvent,
      unassignedEvent: reassignment.UnassignedEvent,
      synchronizerId: String,
      recordTime: Option[com.google.protobuf.timestamp.Timestamp],
  ) extends JsContractEntry

  final case class JsActiveContract(
      createdEvent: JsEvent.CreatedEvent,
      synchronizerId: String,
      reassignmentCounter: Long,
      recordTime: Option[com.google.protobuf.timestamp.Timestamp],
  ) extends JsContractEntry
}

final case class JsAssignedEvent(
    source: String,
    target: String,
    reassignmentId: String,
    submitter: String,
    reassignmentCounter: Long,
    createdEvent: JsEvent.CreatedEvent,
)

final case class JsGetActiveContractsResponse(
    workflowId: String,
    contractEntry: JsContractEntry,
    streamContinuationToken: ByteString,
)

final case class JsGetActiveContractsPageResponse(
    activeContracts: Seq[JsGetActiveContractsResponse],
    activeAtOffset: Long,
    nextPageToken: Option[ByteString],
)

object JsStateServiceCodecs {

  import JsSchema.*
  import JsSchema.JsServicesCommonCodecs.*

  implicit val getActiveContractsRequestRW: Codec[state_service.GetActiveContractsRequest] =
    deriveRelaxedCodec

  implicit val jsGetActiveContractsResponseRW: Codec[JsGetActiveContractsResponse] =
    deriveConfiguredCodec

  implicit val jsGetActiveContractsPageRequestRW
      : Codec[state_service.GetActiveContractsPageRequest] =
    deriveRelaxedCodec

  implicit val jsGetActiveContractsPageResponseRW: Codec[JsGetActiveContractsPageResponse] =
    deriveConfiguredCodec

  implicit val jsContractEntryRW: Codec[JsContractEntry] = deriveConfiguredCodec

  implicit val jsIncompleteUnassignedRW: Codec[JsIncompleteUnassigned] = deriveConfiguredCodec
  implicit val jsIncompleteAssignedRW: Codec[JsIncompleteAssigned] = deriveConfiguredCodec
  implicit val jsActiveContractRW: Codec[JsActiveContract] = deriveConfiguredCodec
  implicit val jsAssignedEventRW: Codec[JsAssignedEvent] = deriveConfiguredCodec

  implicit val getConnectedSynchronizersRequestRW
      : Codec[state_service.GetConnectedSynchronizersRequest] =
    deriveRelaxedCodec
  implicit val getConnectedSynchronizersResponseRW
      : Codec[state_service.GetConnectedSynchronizersResponse] =
    deriveRelaxedCodec

  implicit val connectedSynchronizerRW
      : Codec[state_service.GetConnectedSynchronizersResponse.ConnectedSynchronizer] =
    deriveRelaxedCodec

  implicit val getLedgerEndRequestRW: Codec[state_service.GetLedgerEndRequest] = deriveRelaxedCodec

  implicit val getLedgerEndResponseRW: Codec[state_service.GetLedgerEndResponse] =
    deriveRelaxedCodec
  implicit val getLatestPrunedOffsetsResponseRW
      : Codec[state_service.GetLatestPrunedOffsetsResponse] =
    deriveRelaxedCodec
  implicit val convertRecordTimeToOffsetResponseRW
      : Codec[state_service.ConvertRecordTimeToOffsetResponse] =
    deriveRelaxedCodec

  implicit val hostedPartiesFilterRW: Codec[state_service.HostedPartiesFilter] =
    deriveRelaxedCodec
  implicit val getHostedPartiesRequestRW: Codec[state_service.GetHostedPartiesRequest] =
    deriveRelaxedCodec
  implicit val getHostedPartiesPageRequestRW: Codec[state_service.GetHostedPartiesPageRequest] =
    deriveRelaxedCodec
  implicit val hostingParticipantRW: Codec[state_service.HostingParticipant] =
    deriveRelaxedCodec
  implicit val hostedPartyRW: Codec[state_service.HostedParty] =
    deriveRelaxedCodec
  implicit val getHostedPartiesResponseRW: Codec[state_service.GetHostedPartiesResponse] =
    deriveRelaxedCodec
  implicit val getHostedPartiesPageResponseRW: Codec[state_service.GetHostedPartiesPageResponse] =
    deriveRelaxedCodec

  // Normally tapir first decodes right value if that fails then left
  // As long as we do not use strict decoding it can happen that JsCantonError is
  // interpreted as an empty GetHostedPartiesResponse
  // to prevent that we switch decoding logic for that case
  // It is possible that same trick should be applied for other WS endpoints
  // TODO (i30190) generalize or remove this fix when possible
  implicit val hostedPartiesStreamWSFrameCodec
      : Codec[Either[JsCantonError, state_service.GetHostedPartiesResponse]] =
    Codec.from(
      Decoder[JsCantonError].either(Decoder[state_service.GetHostedPartiesResponse]),
      Encoder.instance {
        case Left(error) => Encoder[JsCantonError].apply(error)
        case Right(response) => Encoder[state_service.GetHostedPartiesResponse].apply(response)
      },
    )
  // Schema mappings are added to align generated tapir docs with a circe mapping of ADTs

  @SuppressWarnings(Array("org.wartremover.warts.Product", "org.wartremover.warts.Serializable"))
  implicit val jsContractEntrySchema: Schema[JsContractEntry] =
    Schema.oneOfWrapped[JsContractEntry].oneOfExtension()

  implicit val connectedSynchronizerSchema
      : Schema[state_service.GetConnectedSynchronizersResponse.ConnectedSynchronizer] =
    Schema.derived

  implicit val getConnectedSynchronizersRequestSchema
      : Schema[state_service.GetConnectedSynchronizersRequest] = Schema.derived

  implicit val hostingParticipantSchema: Schema[state_service.HostingParticipant] =
    Schema.derived
}
