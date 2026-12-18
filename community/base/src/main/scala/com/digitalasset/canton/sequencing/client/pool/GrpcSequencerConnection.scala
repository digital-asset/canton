// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing.client.pool

import cats.data.EitherT
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.{FutureUnlessShutdown, LifeCycle}
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.networking.grpc.GrpcError.{
  GrpcClientError,
  GrpcRequestRefusedByServer,
  GrpcServiceUnavailable,
}
import com.digitalasset.canton.networking.grpc.{CantonGrpcUtil, GrpcError}
import com.digitalasset.canton.sequencing.MaybeCompressedSequencedEventHandler
import com.digitalasset.canton.sequencing.client.SendAsyncClientError.SendAsyncClientResponseError
import com.digitalasset.canton.sequencing.client.pool.Connection.{ConnectionConfig, ConnectionError}
import com.digitalasset.canton.sequencing.client.pool.SequencerPenalties.PenaltyKind
import com.digitalasset.canton.sequencing.client.transports.{
  GrpcClientTransportHelpers,
  GrpcSequencerClientAuth,
  GrpcSubscriptionErrorRetryPolicy,
}
import com.digitalasset.canton.sequencing.client.{
  SendAsyncClientError,
  SequencerSubscription,
  SubscriptionErrorRetryPolicy,
}
import com.digitalasset.canton.sequencing.protocol.SendAsyncError.SendAsyncErrorGrpc
import com.digitalasset.canton.sequencing.protocol.{
  AcknowledgeRequest,
  GetTrafficStateForMemberRequest,
  GetTrafficStateForMemberResponse,
  MessageId,
  SequencerErrors,
  SignedContent,
  SubmissionRequest,
  SubscriptionRequest,
  TopologyStateForInitHashResponse,
  TopologyStateForInitRequest,
  TopologyStateForInitResponse,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.EqInstances.eqGrpcStatusCode
import io.grpc.Status
import org.apache.pekko.NotUsed
import org.apache.pekko.stream.scaladsl.Source

import scala.concurrent.ExecutionContextExecutor
import scala.concurrent.duration.Duration

import InternalSequencerConnection.{ConnectionAttributes, SequencerConnectionHealth}
import SequencerConnectionStub.SequencerConnectionStubError

/** Sequencer connection specialized for gRPC transport.
  */

class GrpcSequencerConnection(
    private val underlying: GrpcInternalSequencerConnection,
    override val name: String,
    stub: UserSequencerConnectionStub,
    clientAuth: GrpcSequencerClientAuth,
    penaltyModifier: SequencerPenaltyModifier,
    override val timeouts: ProcessingTimeout,
    protected override val loggerFactory: NamedLoggerFactory,
)(implicit ec: ExecutionContextExecutor)
    extends SequencerConnection
    with PrettyPrintingFromCompanion
    with GrpcClientTransportHelpers {

  override val health: SequencerConnectionHealth = underlying.health

  override val config: ConnectionConfig = underlying.config

  override val attributes: ConnectionAttributes = underlying.tryAttributes

  override def fail(reason: String)(implicit traceContext: TraceContext): Unit =
    underlying.fail(reason)

  override def fatal(reason: String)(implicit traceContext: TraceContext): Unit =
    underlying.fatal(reason)

  override def increasePenalty(kind: PenaltyKind, reason: String)(implicit
      traceContext: TraceContext
  ): Unit =
    penaltyModifier.increase(kind, reason)

  override def onClosed(): Unit =
    LifeCycle.close(clientAuth)(logger)

  override def sendAsync(
      request: SignedContent[SubmissionRequest],
      timeout: Duration,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, SendAsyncClientResponseError, Unit] = {
    val messageId = request.content.messageId

    // sends are at-most-once so we cannot retry when unavailable as we don't know if the request has been accepted
    val sendAtMostOnce = retryPolicy(retryOnUnavailable = false)

    stub
      .sendAsync(
        request,
        timeout,
        retryPolicy = sendAtMostOnce,
        // Log at info level, as it is not known at this layer whether errors are to be expected.
        // Callers should log at higher levels, if necessary.
        logPolicy = CantonGrpcUtil.InfoLogPolicy,
      )
      .leftFlatMap { connectionError =>
        maybeFailConnection(connectionError.error)
        fromConnectionError(connectionError.error, messageId).toEitherT
      }
  }

  /** Fail the connection if the gRPC error indicates a likely network issue.
    *
    * This will prevent other clients requesting a connection to receive it until service is
    * restored. The connection pool will take care of periodically restarting the connection and
    * attempting validation.
    */
  private def maybeFailConnection(
      error: ConnectionError
  )(implicit traceContext: TraceContext): Unit =
    // gRPC status codes are reported for various reasons, which don't always allow to clearly pinpoint an issue as
    // coming from a faulty connection. For example, `DEADLINE_EXCEEDED` or `CANCELLED` can be due to a faulty
    // connection, but also to a client giving up according to this particular request's parameters.
    // We consider the cost of failing connections in cases where other client requests would proceed unimpeded to
    // be higher than doing nothing, and therefore prefer to err on the side of caution and fail the connection only
    // for cases where we are reasonably confident that another client obtaining the connection would encounter the
    // same issue with its request.
    // We will adapt this code after observing how it behaves in the wild.
    error match {
      // This is mapped from `UNAVAILABLE` or `UNIMPLEMENTED` which, outside blatant errors due to a bad URL or TLS
      // (which should have been caught during connection validation), are likely to be due to a faulty connection or
      // a server not yet fully initialized.
      case ConnectionError.TransportError(grpcError: GrpcServiceUnavailable) =>
        fail(reason = grpcError.toString)
      case _ =>
    }

  /** Convert the connection error to a send async client response error
    *
    * We do have retry strategies and amplification policies in place, and we try to aim for an
    * at-most once semantics for efficiency (as stricter in older times). Therefore, we generally
    * still bubble up errors to the caller so that they can decide how to handle them. For some
    * errors, we cannot decide whether the request was accepted or not, so we generally swallow the
    * error and assume that a higher level retry strategy will be in place.
    */
  private def fromConnectionError(error: ConnectionError, messageId: MessageId)(implicit
      traceContext: TraceContext
  ): Either[SendAsyncClientResponseError, Unit] =
    // TODO(#12377) Do not trust the sequencer but monitor and stop using the given sequencer if it is denying service
    error match {
      case ConnectionError.InvalidStateError(_) =>
        Left(SendAsyncClientError.RequestFailed(s"Failed to make request to the server: $error"))
      case ConnectionError.TransportError(grpcError) =>
        grpcError match {
          // sequencer is overloaded, so let's retry
          case SequencerErrors.Overloaded(_) =>
            Left(SendAsyncClientError.RequestRefused(SendAsyncErrorGrpc(grpcError)))
          // the request was rejected by the server as it wasn't in a state to accept it
          case _: GrpcRequestRefusedByServer =>
            Left(SendAsyncClientError.RequestRefused(SendAsyncErrorGrpc(grpcError)))
          // the request was rejected by the server because it already exists, so we don't need to bubble up
          case _: GrpcError.GrpcRequestRefusedAlreadyExists =>
            grpcError.decodedCantonError match {
              case Some(value) =>
                // already logged as an info in GrpcConnection
                logger.debug(s"Dropping send request as it already exists: $value")
                Left(SendAsyncClientError.RequestAlreadyExists(value.cause))
              case None =>
                // this would be an unexpected non canton error
                logger.warn(
                  s"Send [$messageId] returned an unexpected already exists error which we ignore",
                  error,
                )
                Left(SendAsyncClientError.RequestAlreadyExists(grpcError.status.getDescription))
            }
          // bad request refused by server
          case _: GrpcClientError =>
            Left(
              SendAsyncClientError.RequestFailed(s"Failed to make request to the server: $error")
            )
          // an internal error happened at the server, this could have been when constructing or sending the response
          // after accepting the request so we cannot safely bubble the error
          case _: GrpcError.GrpcServerError
              // the service is unavailable, but this could have been returned after a request was received
              | _: GrpcError.GrpcServiceUnavailable
              // there was a timeout meaning we don't know what happened with the request
              | _: GrpcError.GrpcClientGaveUp =>
            // log that we're swallowing the error
            logger.info(
              s"Send [$messageId] returned an error however may still be possibly sequenced so we are ignoring the error: $error"
            )
            Right(())
        }
    }

  override def acknowledgeSigned(
      signedRequest: SignedContent[AcknowledgeRequest],
      timeout: Duration,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Boolean] = {
    val timestamp = signedRequest.content.timestamp
    stub
      .acknowledgeSigned(
        signedRequest,
        timeout,
        retryPolicy = retryPolicy(retryOnUnavailable = false),
      )
      .map { _ =>
        logger.debug(s"Acknowledged timestamp: $timestamp")
        true
      }
      .recover {
        // if sequencer is not available, we'll return false
        case SequencerConnectionStubError.ConnectionError(ConnectionError.TransportError(x))
            if x.status.getCode === io.grpc.Status.Code.UNAVAILABLE =>
          false
      }
      .leftMap(_.toString)
  }

  override def getTrafficStateForMember(
      request: GetTrafficStateForMemberRequest,
      timeout: Duration,
      logPolicy: CantonGrpcUtil.GrpcLogPolicy,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, GetTrafficStateForMemberResponse] =
    stub
      .getTrafficStateForMember(
        request,
        timeout,
        retryPolicy = retryPolicy(retryOnUnavailable = true),
        logPolicy = logPolicy,
      )
      .map { res =>
        logger.debug(s"Got traffic state ${res.trafficState}")
        res
      }
      .leftMap(_.toString)

  override def logout()(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, Status, Unit] =
    clientAuth.logout()

  override def getTime(timeout: Duration)(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, Option[CantonTimestamp]] =
    stub.getTime(timeout, retryPolicy = retryPolicy(retryOnUnavailable = false)).leftMap(_.toString)

  override def streamTopologyStateForInit(request: TopologyStateForInitRequest, timeout: Duration)(
      implicit traceContext: TraceContext
  ): Either[String, Source[TopologyStateForInitResponse, NotUsed]] =
    stub.streamTopologyStateForInit(request, timeout).leftMap(_.toString)

  override def subscribe[E](
      request: SubscriptionRequest,
      handler: MaybeCompressedSequencedEventHandler[E],
      timeout: Duration,
  )(implicit
      traceContext: TraceContext
  ): Either[String, SequencerSubscription[E]] =
    stub.subscribe(request, handler, timeout).leftMap(_.toString)

  override def prettyCompanion: PrettyPrintingCompanion[GrpcSequencerConnection] =
    GrpcSequencerConnection

  override val subscriptionRetryPolicy: SubscriptionErrorRetryPolicy =
    new GrpcSubscriptionErrorRetryPolicy(loggerFactory)

  override def downloadTopologyStateForInitHash(
      request: TopologyStateForInitRequest,
      timeout: Duration,
  )(implicit
      traceContext: TraceContext
  ): EitherT[FutureUnlessShutdown, String, TopologyStateForInitHashResponse] = {
    logger.debug("Downloading topology state for initialization, fetching hash")
    for {
      result <- stub.downloadTopologyStateForInitHash(request, timeout).leftMap(_.toString)
      _ = logger.debug(
        s"Downloaded topology state for initialization hash ${result.topologyStateHash}"
      )
    } yield result
  }
}

object GrpcSequencerConnection extends PrettyPrintingCompanion[GrpcSequencerConnection] {
  override protected val pretty: Pretty[GrpcSequencerConnection] =
    prettyOfClass(
      param("name", _.name.singleQuoted),
      param("underlying", _.underlying),
    )
}
