// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.authentication.grpc

import cats.data.EitherT
import com.digitalasset.canton.config.DefaultProcessingTimeouts
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.protobuf.{Hello, HelloServiceGrpc}
import com.digitalasset.canton.sequencing.authentication.MemberAuthentication.{
  AuthenticationError,
  TokenVerificationException,
}
import com.digitalasset.canton.sequencing.authentication.grpc.{
  AuthenticationTokenManagerTest,
  AuthenticationTokenWithExpiry,
  Constant,
  SequencerClientTokenAuthentication,
}
import com.digitalasset.canton.sequencing.authentication.{
  AuthenticationToken,
  AuthenticationTokenManagerConfig,
}
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth.TokenFetcher
import com.digitalasset.canton.synchronizer.sequencer.config.SequencerBatchingConfig
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationService,
  MemberAuthenticationStore,
  StoredAuthenticationToken,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.{
  Member,
  ParticipantId,
  PhysicalSynchronizerId,
  SynchronizerId,
  UniqueIdentifier,
}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.version.HasTestCloseContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import io.grpc.stub.StreamObserver
import io.grpc.{
  ManagedChannel,
  Metadata,
  ServerCall,
  ServerCallHandler,
  ServerInterceptor,
  ServerInterceptors,
  ServerServiceDefinition,
  Status,
  StatusRuntimeException,
}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.wordspec.AnyWordSpec

import java.time.Duration as JDuration
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{RejectedExecutionException, TimeUnit}
import scala.concurrent.Future
import scala.util.control.NonFatal

@SuppressWarnings(Array("org.wartremover.warts.Null", "org.wartremover.warts.Var"))
class SequencerAuthenticationServerInterceptorTest
    extends AnyWordSpec
    with BaseTest
    with BeforeAndAfterEach
    with HasExecutionContext
    with HasTestCloseContext {

  trait GrpcContext {
    class GrpcHelloService extends HelloServiceGrpc.HelloService {
      val helloCalls = new AtomicInteger(0)

      override def hello(request: Hello.Request): Future[Hello.Response] = {
        helloCalls.incrementAndGet().discard
        Future.successful(Hello.Response("hello back"))
      }

      override def helloStreamed(
          request: Hello.Request,
          responseObserver: StreamObserver[Hello.Response],
      ): Unit = ???
    }

    lazy val service = new GrpcHelloService()

    // If set, token validation throws it instead of validating
    protected def tokenValidationFailure: Option[Throwable] = None

    lazy val store: MemberAuthenticationStore =
      new MemberAuthenticationStore(
        PositiveInt.tryCreate(10),
        loggerFactory,
      )
    lazy val synchronizerId = SynchronizerId(
      UniqueIdentifier.tryFromProtoPrimitive("popo::pipi")
    ).toPhysical

    lazy val authService = new MemberAuthenticationService(
      synchronizerId,
      null,
      store,
      new SimClock(loggerFactory = loggerFactory),
      JDuration.ofMinutes(1),
      JDuration.ofHours(1),
      useExponentialRandomTokenExpiration = false,
      _ => (),
      FutureUnlessShutdown.unit,
      DefaultProcessingTimeouts.testing,
      SequencerBatchingConfig(),
      loggerFactory,
    ) {
      override protected def isParticipantActive(participant: ParticipantId)(implicit
          traceContext: TraceContext
      ): FutureUnlessShutdown[Boolean] = FutureUnlessShutdown.pure(true)

      override def validateToken(
          intendedSynchronizerId: PhysicalSynchronizerId,
          member: Member,
          token: AuthenticationToken,
      ): Either[AuthenticationError, StoredAuthenticationToken] =
        tokenValidationFailure.fold(super.validateToken(intendedSynchronizerId, member, token))(
          throw _
        )
    }
    lazy val serverInterceptor =
      new SequencerAuthenticationServerInterceptor(authService, loggerFactory)

    protected def serviceDefinition: ServerServiceDefinition =
      HelloServiceGrpc.bindService(service, parallelExecutionContext)

    // Wraps the service after the authentication interceptor
    protected def wrapService(intercepted: ServerServiceDefinition): ServerServiceDefinition =
      intercepted

    val channelName = InProcessServerBuilder.generateName()
    val server = InProcessServerBuilder
      .forName(channelName)
      .addService(wrapService(ServerInterceptors.intercept(serviceDefinition, serverInterceptor)))
      .build()
      .start()

    val participantId =
      UniqueIdentifier.fromProtoPrimitive_("p1::default").map(new ParticipantId(_)).value
    val neverExpire = CantonTimestamp.MaxValue
    val crypto = new SymbolicPureCrypto
    val token = AuthenticationTokenWithExpiry(AuthenticationToken.generate(crypto), neverExpire)
    val incorrectToken =
      AuthenticationTokenWithExpiry(AuthenticationToken.generate(crypto), neverExpire)

    require(token != incorrectToken, "The generated tokens must be different")
  }

  var channel: ManagedChannel = _
  override def afterEach(): Unit = {
    channel.shutdown()
    channel.awaitTermination(2, TimeUnit.SECONDS)
    channel.shutdownNow()
  }

  "Authentication interceptors" should {
    "fail request if client does not use interceptor to add auth metadata" in
      loggerFactory.suppressWarningsAndErrors(new GrpcContext {
        store
          .saveToken(
            StoredAuthenticationToken(
              participantId,
              neverExpire,
              token.token,
              Fingerprint.tryFromString("test-static-token-key-fingerprint"),
            )
          )

        channel = InProcessChannelBuilder.forName(channelName).build()
        val client = HelloServiceGrpc.stub(channel)

        inside(client.hello(Hello.Request("hi")).failed.futureValue) {
          case status: io.grpc.StatusRuntimeException =>
            status.getStatus.getCode shouldBe io.grpc.Status.UNAUTHENTICATED.getCode
        }
      })

    "succeed request if participant use interceptor with correct token information" in new GrpcContext {
      store
        .saveToken(
          StoredAuthenticationToken(
            participantId,
            neverExpire,
            token.token,
            Fingerprint.tryFromString("test-static-token-key-fingerprint"),
          )
        )

      val tokenFetcher =
        ((_: TraceContext) => EitherT.pure[FutureUnlessShutdown, Status](token)): TokenFetcher

      val clientAuthentication =
        SequencerClientTokenAuthentication(
          synchronizerId,
          participantId,
          tokenFetcher,
          testCloseContext,
          AuthenticationTokenManagerConfig(),
          AuthenticationTokenManagerTest.mockClock,
          loggerFactory,
        )
      channel = InProcessChannelBuilder
        .forName(channelName)
        .build()
      val client = clientAuthentication(HelloServiceGrpc.stub(channel))
      client.hello(Hello.Request("hi")).futureValue.msg shouldBe "hello back"
    }

    "fail request if participant use interceptor with incorrect token information" in new GrpcContext {
      store
        .saveToken(
          StoredAuthenticationToken(
            participantId,
            neverExpire,
            token.token,
            Fingerprint.tryFromString("test-static-token-key-fingerprint"),
          )
        )

      val tokenFetcher = (
          (_: TraceContext) => EitherT.pure[FutureUnlessShutdown, Status](incorrectToken)
      ): TokenFetcher

      val clientAuthentication =
        SequencerClientTokenAuthentication(
          synchronizerId,
          participantId,
          tokenFetcher,
          testCloseContext,
          AuthenticationTokenManagerConfig(),
          AuthenticationTokenManagerTest.mockClock,
          loggerFactory,
        )
      channel = InProcessChannelBuilder
        .forName(channelName)
        .build()
      val client = clientAuthentication(HelloServiceGrpc.stub(channel))

      inside(client.hello(Hello.Request("hi")).failed.futureValue) {
        case status: io.grpc.StatusRuntimeException =>
          status.getStatus.getCode shouldBe io.grpc.Status.UNAUTHENTICATED.getCode
      }
    }

    "fail request and not start the call if token validation throws" in new GrpcContext {
      override protected def tokenValidationFailure: Option[Throwable] =
        Some(new IllegalStateException("token store failure"))

      // A valid token, so only the exception can make authentication fail
      store
        .saveToken(
          StoredAuthenticationToken(
            participantId,
            neverExpire,
            token.token,
            Fingerprint.tryFromString("test-static-token-key-fingerprint"),
          )
        )

      val tokenFetcher =
        ((_: TraceContext) => EitherT.pure[FutureUnlessShutdown, Status](token)): TokenFetcher

      val clientAuthentication =
        SequencerClientTokenAuthentication(
          synchronizerId,
          participantId,
          tokenFetcher,
          testCloseContext,
          AuthenticationTokenManagerConfig(),
          AuthenticationTokenManagerTest.mockClock,
          loggerFactory,
        )
      channel = InProcessChannelBuilder
        .forName(channelName)
        .build()
      val client = clientAuthentication(HelloServiceGrpc.stub(channel))

      loggerFactory.assertLogs(
        inside(client.hello(Hello.Request("hi")).failed.futureValue) {
          case status: StatusRuntimeException =>
            status.getStatus.getCode shouldBe Status.UNAUTHENTICATED.getCode
            Status.trailersFromThrowable(status).get(Constant.AUTHENTICATION_ERROR_CODE) shouldBe
              TokenVerificationException(participantId.toProtoPrimitive).code
        },
        _.warningMessage should include(
          "Authentication token verification caused an unexpected exception"
        ),
      )
      service.helloCalls.get() shouldBe 0
    }

    "not warn if the server rejects the call after authentication because it is shutting down" in new GrpcContext {
      // The transport throws this once its executor has been terminated by a shutdown.
      // A def, because the server is built before the vals of this class are initialized.
      def rejectingHandler = new ServerCallHandler[Hello.Request, Hello.Response] {
        override def startCall(
            call: ServerCall[Hello.Request, Hello.Response],
            headers: Metadata,
        ): ServerCall.Listener[Hello.Request] =
          throw new RejectedExecutionException("event executor terminated")
      }
      override protected def serviceDefinition: ServerServiceDefinition =
        ServerServiceDefinition
          .builder(HelloServiceGrpc.SERVICE)
          .addMethod(HelloServiceGrpc.METHOD_HELLO, rejectingHandler)
          .addMethod(HelloServiceGrpc.METHOD_HELLO_STREAMED, rejectingHandler)
          .build()

      store
        .saveToken(
          StoredAuthenticationToken(
            participantId,
            neverExpire,
            token.token,
            Fingerprint.tryFromString("test-static-token-key-fingerprint"),
          )
        )

      val tokenFetcher =
        ((_: TraceContext) => EitherT.pure[FutureUnlessShutdown, Status](token)): TokenFetcher

      val clientAuthentication =
        SequencerClientTokenAuthentication(
          synchronizerId,
          participantId,
          tokenFetcher,
          testCloseContext,
          AuthenticationTokenManagerConfig(),
          AuthenticationTokenManagerTest.mockClock,
          loggerFactory,
        )
      channel = InProcessChannelBuilder
        .forName(channelName)
        .build()
      val client = clientAuthentication(HelloServiceGrpc.stub(channel))

      // No warning or error may be logged
      loggerFactory.assertLogs(
        inside(client.hello(Hello.Request("hi")).failed.futureValue) {
          case status: StatusRuntimeException =>
            status.getStatus.getCode shouldBe Status.UNAUTHENTICATED.getCode
        }
      )
    }

    "not close the call twice if the handler closed it before the server rejected it" in new GrpcContext {
      // When shutting down, `P2PGrpcBftOrderingService` completes the response stream, which closes
      // the call. gRPC then requests the first message, which the transport rejects once its
      // executor has been terminated.
      def closingThenRejectingHandler = new ServerCallHandler[Hello.Request, Hello.Response] {
        override def startCall(
            call: ServerCall[Hello.Request, Hello.Response],
            headers: Metadata,
        ): ServerCall.Listener[Hello.Request] = {
          call.close(Status.UNAVAILABLE.withDescription("shutting down"), new Metadata())
          throw new RejectedExecutionException("event executor terminated")
        }
      }
      override protected def serviceDefinition: ServerServiceDefinition =
        ServerServiceDefinition
          .builder(HelloServiceGrpc.SERVICE)
          .addMethod(HelloServiceGrpc.METHOD_HELLO, closingThenRejectingHandler)
          .addMethod(HelloServiceGrpc.METHOD_HELLO_STREAMED, closingThenRejectingHandler)
          .build()

      // What the authentication interceptor lets escape, which gRPC logs at ERROR.
      // Lazy, because the server is built before the vals of this class are initialized.
      lazy val escaped = new AtomicReference[Option[Throwable]](None)
      override protected def wrapService(
          intercepted: ServerServiceDefinition
      ): ServerServiceDefinition =
        ServerInterceptors.intercept(
          intercepted,
          new ServerInterceptor {
            override def interceptCall[ReqT, RespT](
                call: ServerCall[ReqT, RespT],
                headers: Metadata,
                next: ServerCallHandler[ReqT, RespT],
            ): ServerCall.Listener[ReqT] =
              try next.startCall(call, headers)
              catch {
                case NonFatal(e) =>
                  escaped.set(Some(e))
                  throw e
              }
          },
        )

      store
        .saveToken(
          StoredAuthenticationToken(
            participantId,
            neverExpire,
            token.token,
            Fingerprint.tryFromString("test-static-token-key-fingerprint"),
          )
        )

      val tokenFetcher =
        ((_: TraceContext) => EitherT.pure[FutureUnlessShutdown, Status](token)): TokenFetcher

      val clientAuthentication =
        SequencerClientTokenAuthentication(
          synchronizerId,
          participantId,
          tokenFetcher,
          testCloseContext,
          AuthenticationTokenManagerConfig(),
          AuthenticationTokenManagerTest.mockClock,
          loggerFactory,
        )
      channel = InProcessChannelBuilder
        .forName(channelName)
        .build()
      val client = clientAuthentication(HelloServiceGrpc.stub(channel))

      // No warning or error may be logged
      loggerFactory.assertLogs(
        inside(client.hello(Hello.Request("hi")).failed.futureValue) {
          // The status of the handler's close, not one from a second close
          case status: StatusRuntimeException =>
            status.getStatus.getCode shouldBe Status.UNAVAILABLE.getCode
        }
      )
      escaped.get() shouldBe None
    }
  }
}
