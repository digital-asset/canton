// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.authentication.grpc

import com.digitalasset.canton.auth.AsyncForwardingListener
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.sequencing.authentication.MemberAuthentication.TokenVerificationException
import com.digitalasset.canton.sequencing.authentication.grpc.Constant
import com.digitalasset.canton.synchronizer.sequencing.authentication.MemberAuthenticationService
import com.digitalasset.canton.synchronizer.sequencing.authentication.MemberAuthenticator.{
  AuthenticationCredentials,
  authenticate,
  extractAuthenticationCredentials,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.SequencerAuthenticationServerInterceptor.{
  InterceptorListener,
  failVerification,
}
import com.digitalasset.canton.tracing.TraceContext
import io.grpc.*

import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.atomic.AtomicBoolean

class SequencerAuthenticationServerInterceptor(
    tokenValidator: MemberAuthenticationService,
    override val loggerFactory: NamedLoggerFactory,
) extends ServerInterceptor
    with NamedLogging {

  override def interceptCall[ReqT, RespT](
      serverCall: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT],
  ): ServerCall.Listener[ReqT] = {
    import com.digitalasset.canton.tracing.TraceContext.Implicits.Empty.*
    extractAuthenticationCredentials(headers)
      .fold[ServerCall.Listener[ReqT]] {
        logger.debug("Authentication headers are missing for member or synchronizer id")
        failVerification("Authentication headers are not set", serverCall, headers)
      } {
        new InterceptorListener(
          tokenValidator,
          serverCall,
          headers,
          next,
          _,
          loggerFactory,
        )
      }
  }
}

object SequencerAuthenticationServerInterceptor {

  private class InterceptorListener[ReqT, ResT](
      tokenValidator: MemberAuthenticationService,
      serverCall: ServerCall[ReqT, ResT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, ResT],
      authenticationCredentials: AuthenticationCredentials,
      override val loggerFactory: NamedLoggerFactory,
  )(implicit traceContext: TraceContext)
      extends AsyncForwardingListener[ReqT]
      with NamedLogging {

    // taking the context before an async callback happening (likely on another thread) is critical for maintaining
    // any original context values
    private val originalContext = Context.current()

    private val memberId = authenticationCredentials.member

    // The call handler may close the call before it throws, e.g. a service that completes the
    // response stream because it is shutting down. gRPC does not allow closing a call twice.
    private val closeTrackingServerCall = new CloseTrackingServerCall(serverCall)

    try {
      val listenerE =
        authenticate(tokenValidator, authenticationCredentials).map { token =>
          val contextWithAuthorizedMember = originalContext
            .withValue(
              IdentityContextHelper.storedAuthenticationTokenContextKey,
              Some(token),
            )
            .withValue(IdentityContextHelper.storedMemberContextKey, Some(token.member))
          Contexts.interceptCall(
            contextWithAuthorizedMember,
            closeTrackingServerCall,
            headers,
            next,
          )
        }

      listenerE match {
        case Right(listener) =>
          setNextListener(listener)
        case Left(err) =>
          logger.debug(s"Authentication token verification failed: $err")
          setNextListener(
            failVerification(
              s"Verification failed for member $memberId: ${err.message}",
              serverCall,
              headers,
              err.errorCode,
            )
          )
      }
    } catch {
      // To be on the safe side, in case `verifyToken` or starting the call throws an exception
      case ex: RejectedExecutionException =>
        // The gRPC transport rejects new work once the server is shutting down. The token is not
        // at fault then, so this is not worth a warning.
        logger.info(
          "Starting the authenticated call was rejected, most likely because the server is shutting down",
          ex,
        )
        failWithInternalError()
      case ex: Throwable =>
        logger.warn("Authentication token verification caused an unexpected exception", ex)
        failWithInternalError()
    }

    private def failWithInternalError(): Unit =
      if (closeTrackingServerCall.isClosed) {
        logger.debug("Not failing the call, as it has already been closed")
        setNextListener(new ServerCall.Listener[ReqT]() {})
      } else
        setNextListener(
          failVerification(
            s"Verification failed for participant $memberId with an internal error",
            closeTrackingServerCall,
            headers,
            Some(TokenVerificationException(memberId).code),
          )
        )
  }

  /** Remembers whether `close` has been called. */
  private final class CloseTrackingServerCall[ReqT, RespT](delegate: ServerCall[ReqT, RespT])
      extends ForwardingServerCall.SimpleForwardingServerCall[ReqT, RespT](delegate) {
    private val closed = new AtomicBoolean(false)

    def isClosed: Boolean = closed.get()

    override def close(status: Status, trailers: Metadata): Unit = {
      closed.set(true)
      super.close(status, trailers)
    }
  }

  private def failVerification[ReqT, RespT](
      msg: String,
      serverCall: ServerCall[ReqT, RespT],
      headers: Metadata,
      authErrorCode: Option[String] = None,
      status: Status = Status.UNAUTHENTICATED,
  ): ServerCall.Listener[ReqT] = {
    authErrorCode.foreach(code => headers.put(Constant.AUTHENTICATION_ERROR_CODE, code))
    serverCall.close(status.withDescription(msg), headers)
    new ServerCall.Listener[ReqT]() {}
  }
}
