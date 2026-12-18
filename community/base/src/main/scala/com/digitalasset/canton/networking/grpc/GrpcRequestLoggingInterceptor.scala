// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.networking.grpc

import cats.syntax.eq.*
import com.digitalasset.canton.config.ApiLoggingConfig
import com.digitalasset.canton.logging.audit.ResponseKind.SevereError
import com.digitalasset.canton.logging.audit.{ApiRequestLogger, ResponseKind, TransportType}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.tracing.{SerializableTraceContext, TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.EqInstances.eqGrpcStatusCode
import com.digitalasset.canton.util.ShowUtil.*
import com.google.common.annotations.VisibleForTesting
import com.google.common.net.InetAddresses
import io.grpc.*
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener
import io.grpc.Status.Code.*
import io.grpc.inprocess.InProcessSocketAddress

import java.net.{InetSocketAddress, SocketAddress}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Try

/** Server side interceptor that logs incoming and outgoing traffic.
  *
  * @param config
  *   Configuration to tailor the output
  */
class GrpcRequestLoggingInterceptor(
    override protected val loggerFactory: NamedLoggerFactory,
    config: ApiLoggingConfig,
) extends ApiRequestLoggerBase(loggerFactory, config)
    with ServerInterceptor
    with NamedLogging {

  @VisibleForTesting
  private[networking] val cancelled: AtomicBoolean = new AtomicBoolean(false)

  override def interceptCall[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT],
  ): ServerCall.Listener[ReqT] = {
    val requestTraceContext: TraceContext = TraceContextGrpc.fromGrpcContextOrNew("logger")
    val method = call.getMethodDescriptor.getFullMethodName

    val (transport, clientAddr) = GrpcAddressHelper.extractTransportFromHeaders(call, headers)
    val callMetadata = CallMetadata(
      apiEndpoint = show"${method.readableQualifiedName(config.maxMethodLength)}",
      transport = transport,
      remoteAddress = clientAddr,
    )

    auditLogger.traceMessage(callMetadata, s"received headers ${stringOfMetadata(headers)}")(
      requestTraceContext
    )

    val loggingServerCall =
      new LoggingServerCall(call, callMetadata, requestTraceContext)
    val serverCallListener = next.startCall(loggingServerCall, headers)
    new LoggingServerCallListener(
      serverCallListener,
      callMetadata,
      requestTraceContext,
    )
  }

  /** Intercepts events sent by the client.
    */
  class LoggingServerCallListener[ReqT, RespT](
      delegate: ServerCall.Listener[ReqT],
      callMetadata: CallMetadata,
      requestTraceContext: TraceContext,
  ) extends SimpleForwardingServerCallListener[ReqT](delegate) {

    /** Called when the server receives the request. */
    override def onMessage(message: ReqT): Unit = {
      val traceContext = traceContextOfMessage(message).getOrElse(requestTraceContext)
      auditLogger.logIncomingRequest(
        callMetadata,
        message,
      )(
        traceContext
      )
      logThrowable(delegate.onMessage(message))(callMetadata, traceContext)
    }

    /** Called when the client completed all message sending (except for cancellation). */
    override def onHalfClose(): Unit = {
      auditLogger.traceMessage(
        callMetadata,
        "finished receiving messages",
      )(requestTraceContext)
      logThrowable(delegate.onHalfClose())(callMetadata, requestTraceContext)
    }

    /** Called when the client cancels the call. */
    override def onCancel(): Unit = {
      auditLogger.logResponseStatus(
        callMetadata,
        ResponseKind.MinorError,
        "cancelled",
        None,
      )(requestTraceContext)
      logThrowable(delegate.onCancel())(callMetadata, requestTraceContext)
      cancelled.set(true)
    }

    /** Called when the server considers the call completed. */
    override def onComplete(): Unit = {
      auditLogger.debugMessage(
        callMetadata,
        "completed",
      )(requestTraceContext)
      logThrowable(delegate.onComplete())(callMetadata, requestTraceContext)
    }

    override def onReady(): Unit =
      // This call is "just a suggestion" according to the docs and turns out to be quite flaky, even in simple scenarios.
      // Not logging therefore.
      logThrowable(delegate.onReady())(callMetadata, requestTraceContext)
  }

  /** Intercepts events sent by the server.
    */
  class LoggingServerCall[ReqT, RespT](
      delegate: ServerCall[ReqT, RespT],
      callMetadata: CallMetadata,
      requestTraceContext: TraceContext,
  ) extends SimpleForwardingServerCall[ReqT, RespT](delegate) {

    /** Called when the server sends the response headers. */
    override def sendHeaders(headers: Metadata): Unit = {
      auditLogger.traceMessage(
        callMetadata,
        s"sending response headers",
        Some(headers.toString),
      )(requestTraceContext)
      delegate.sendHeaders(headers)
    }

    /** Called when the server sends a response. */
    override def sendMessage(message: RespT): Unit = {
      val traceContext = traceContextOfMessage(message).getOrElse(requestTraceContext)
      auditLogger.debugMessage(
        callMetadata,
        s"sending response",
        Some(message),
      )(traceContext)
      delegate.sendMessage(message)
    }

    /** Called when the server closes the call. */
    override def close(status: Status, trailers: Metadata): Unit = {

      val enhancedStatus = logStatusOnClose(
        status,
        trailers,
        callMetadata,
      )(requestTraceContext)
      delegate.close(enhancedStatus, trailers)
    }
  }
}

/** Base class for building gRPC API request loggers. Used in Canton network to build a client-side
  * gRPC API request logger in addition to the server-side one.
  *
  * See
  * https://github.com/DACH-NY/the-real-canton-coin/blob/bea9ccff84e72957aa7ac57ae3d1a00bc6d368d0/canton/community/common/src/main/scala/com/digitalasset/canton/networking/grpc/ApiClientRequestLogger.scala#L16
  *
  * @param config
  *   Configuration to tailor the output
  */
@SuppressWarnings(Array("org.wartremover.warts.Null"))
class ApiRequestLoggerBase(
    override protected val loggerFactory: NamedLoggerFactory,
    config: ApiLoggingConfig,
) extends NamedLogging {

  protected val auditLogger = new ApiRequestLogger(config, loggerFactory)

  protected def logThrowable(
      within: => Unit
  )(callMetadata: CallMetadata, traceContext: TraceContext): Unit =
    try {
      within
    } catch {
      // If the server implementation fails, the server method must return a failed future or call StreamObserver.onError.
      // This handler is invoked, when an internal GRPC error occurs or the server implementation throws.
      case t: Throwable =>
        auditLogger
          .logResponseStatus(
            callMetadata,
            SevereError,
            s"failed with an unexpected throwable",
            Some(t),
          )(traceContext)

        t match {
          case _: RuntimeException =>
            throw t
          case _: Exception =>
            // Convert to a RuntimeException, because GRPC is unable to handle undeclared checked exceptions.
            throw new RuntimeException(t)
          case _: Throwable =>
            throw t
        }
    }

  protected def logStatusOnClose(
      status: Status,
      trailers: Metadata,
      call: CallMetadata,
  )(implicit requestTraceContext: TraceContext): Status = {
    val enhancedStatus = enhance(status)

    val statusString = Option(enhancedStatus.getDescription).filterNot(_.isEmpty) match {
      case Some(d) => s"${enhancedStatus.getCode}/$d"
      case None => enhancedStatus.getCode.toString
    }

    val trailersString = stringOfTrailers(trailers)
    val statusMessage = s"succeeded($statusString)$trailersString"

    if (enhancedStatus.getCode === Status.OK.getCode) {
      auditLogger.logResponseStatus(
        call,
        ResponseKind.OK,
        statusMessage,
        None,
      )(requestTraceContext)
    } else {
      val message = s"failed with $statusString$trailersString"
      if (
        enhancedStatus.getCode === UNKNOWN
        || enhancedStatus.getCode === DATA_LOSS
        || enhancedStatus.getCode === INTERNAL
      ) {
        auditLogger.logResponseStatus(
          call,
          ResponseKind.SevereError,
          message,
          Some(enhancedStatus.getCause),
        )(requestTraceContext)
      } else if (
        enhancedStatus.getCode === UNAUTHENTICATED || enhancedStatus.getCode === PERMISSION_DENIED
      ) {
        auditLogger.logResponseStatus(
          call,
          ResponseKind.Security,
          message,
          Some(enhancedStatus.getCause),
        )(requestTraceContext)
      } else {
        auditLogger.logResponseStatus(
          call,
          ResponseKind.MinorError,
          message,
          Some(enhancedStatus.getCause),
        )(requestTraceContext)
      }
    }
    enhancedStatus
  }

  protected def stringOfTrailers(trailers: Metadata): String =
    if (!config.messagePayloads || Option(trailers).isEmpty || trailers.keys().isEmpty) {
      ""
    } else {
      s"\n  Trailers: ${stringOfMetadata(trailers)}"
    }

  protected def stringOfMetadata(metadata: Metadata): String =
    if (!config.messagePayloads || Option(metadata).isEmpty) {
      ""
    } else {
      metadata.toString.limit(config.maxMetadataSize).toString
    }

  protected def enhance(status: Status): Status =
    if (Option(status.getDescription).isEmpty && Option(status.getCause).isDefined) {
      // Copy the exception message to the status in order to transmit it to the client.
      // If you consider this a security risk:
      // - Exceptions are logged. Therefore, exception messages must not contain confidential data anyway.
      // - Note that scalapb.grpc.Grpc.completeObserver also copies exception messages into the status description.
      //   So removing this method would not mitigate the risk.
      status.withDescription(status.getCause.getLocalizedMessage)
    } else {
      status
    }

  @SuppressWarnings(Array("org.wartremover.warts.AsInstanceOf"))
  protected def traceContextOfMessage[A](message: Any): Option[TraceContext] = {
    import scala.language.reflectiveCalls
    for {
      maybeTraceContextP <- Try(
        message
          .asInstanceOf[{ def traceContext: Option[com.digitalasset.canton.v30.TraceContext] }]
          .traceContext
      ).toOption
      tc <- ProtoConverter.required("traceContextOfMessage", maybeTraceContextP).toOption
      traceContext <- SerializableTraceContext.fromProtoV30(tc).toOption
    } yield traceContext.unwrap
  }
}
object GrpcAddressHelper {

  // Standard header set by reverse proxies and load balancers to convey the original client IP.
  // Contains a comma-separated list of IPs when multiple proxies are involved; the first entry
  // is the original client IP. See https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/X-Forwarded-For
  private val X_FORWARDED_FOR_KEY: Metadata.Key[String] =
    Metadata.Key.of("x-forwarded-for", Metadata.ASCII_STRING_MARSHALLER)

  // Set by Envoy proxy to a single trusted client IP, derived from x-forwarded-for after
  // stripping untrusted hops based on Envoy's trusted-hop configuration.
  // Preferred over x-forwarded-for when present as it is already sanitised by Envoy.
  // See https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_conn_man/headers#x-envoy-external-address
  private val X_ENVOY_EXTERNAL_ADDRESS_KEY: Metadata.Key[String] =
    Metadata.Key.of("x-envoy-external-address", Metadata.ASCII_STRING_MARSHALLER)

  def extractClientIP[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
  ): String =
    extractProxyAddress(headers)
      .getOrElse {
        val remoteAddr = call.getAttributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR)
        if (Option(remoteAddr).isDefined) remoteAddr.toString else "unknown"
      }

  /** The IP of the TCP connection the call came in on, as a plain IP (no port, no leading `/`, no
    * brackets) that can be parsed as an
    * [[com.digitalasset.canton.networking.grpc.ratelimiting.IpCidr]], or `None` if the call did not
    * come over TCP, for example an in-process call.
    *
    * Unlike [[extractClientIP]] this ignores all headers on purpose, so that the result is an IP
    * the client cannot make up.
    */
  def extractSocketIpLiteral[ReqT, RespT](call: ServerCall[ReqT, RespT]): Option[String] =
    call.getAttributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR) match {
      case inet: InetSocketAddress => Option(inet.getAddress).map(_.getHostAddress)
      case _ => None
    }

  /** Reads a client IP from the headers, using the first of `headerKeys` that is present and holds
    * a valid IP. Of a comma separated value, such as `X-Forwarded-For` carries, the leftmost entry
    * is used.
    *
    * Leftmost is the correct entry under the trust assumption this is built on: the operator runs a
    * proxy in front of the node and configures it in overwrite mode, so that the proxy replaces the
    * header with the single IP it saw the client connect from. The header then holds one entry
    * which should be the correct client IP. If a list of IP addresses is received, the leftmost of
    * them is taken to be the correct client IP. This is assumed to be ensured by the operators of
    * the proxies through an appropriate configuration.
    */
  def extractHeaderIpLiteral(
      headers: Metadata,
      headerKeys: Seq[Metadata.Key[String]],
  ): Option[String] =
    headerKeys.view
      .flatMap(key => Option(headers.get(key)))
      .flatMap(_.split(",").headOption.map(_.trim))
      .find(isIpLiteral)

  // An IPv6 scope id, the part after a %, names a local network interface and must not become a
  // rate limit key, a client could otherwise name a different interface per request and get a key
  // of its own. It is rejected here rather than by InetAddresses.forString, which accepts a scope
  // id when an interface of that name exists on the host and hence decides validity by what the
  // host looks like. Parsing with isInetAddress also keeps a malformed header off the exception
  // path, which costs far more than the check itself.
  private def isIpLiteral(value: String): Boolean =
    !value.contains('%') && InetAddresses.isInetAddress(value)

  def extractTransportFromHeaders[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
  ): (TransportType, Either[String, InetSocketAddress]) = {
    val proxyClientAddr: Option[String] = extractProxyAddress(headers)
    proxyClientAddr match {
      case Some(addr) =>
        (TransportType.Grpc, Left(addr))
      case None =>
        val remoteAddr = call.getAttributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR)
        extractTransport(remoteAddr)
    }
  }

  private def extractProxyAddress(headers: Metadata) = {
    val envoyAddr = Option(headers.get(X_ENVOY_EXTERNAL_ADDRESS_KEY))
    val forwardedFor = Option(headers.get(X_FORWARDED_FOR_KEY)).map(_.split(",").head.trim)
    val proxyClientAddr = envoyAddr.orElse(forwardedFor)
    proxyClientAddr
  }

  private def extractTransport(
      remoteAddr: SocketAddress
  ): (TransportType, Either[String, InetSocketAddress]) =
    remoteAddr match {
      case inet: InetSocketAddress =>
        (TransportType.Grpc, Right(inet))
      case internal: InProcessSocketAddress =>
        (TransportType.InProcessGrpc, Left(internal.toString()))
      case other =>
        (TransportType.Grpc, Left(s"unknown: $other"))
    }

}

/** Metadata collected about an Api call for logging purposes. apiEndpoint: The API endpoint being
  * called, e.g., "com.daml.ledger.api.v1.CommandService/SubmitAndWait" transport: The transport
  * type used for the call, e.g., gRPC or HTTP remoteAddress: The remote address of the caller,
  * InetSocketAddress, if not possible to retrieve a string error/identifier
  */

final case class CallMetadata(
    apiEndpoint: String,
    transport: TransportType,
    remoteAddress: Either[String, InetSocketAddress],
)
