// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveInt}
import com.digitalasset.canton.config.{DefaultProcessingTimeouts, PositiveFiniteDuration}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicCrypto
import com.digitalasset.canton.crypto.{
  Fingerprint,
  Nonce,
  SigningKeyUsage,
  SynchronizerCrypto,
  SynchronizerCryptoClient,
}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.UnlessShutdown
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.sequencer.api.v30.SequencerAuthentication.{
  AuthenticateRequest,
  AuthenticateResponse,
  ChallengeRequest,
  ChallengeResponse,
  LogoutRequest,
  LogoutResponse,
}
import com.digitalasset.canton.sequencer.api.v30.SequencerAuthenticationServiceGrpc as SequencerAuthenticationServiceGrpc30
import com.digitalasset.canton.sequencer.api.v31.{
  SequencerAuthenticateRequest,
  SequencerAuthenticateResponse,
  SequencerAuthenticationServiceGrpc,
  SequencerChallengeRequest,
  SequencerChallengeResponse,
}
import com.digitalasset.canton.sequencing.authentication.grpc.{
  Constant,
  SequencerClientTokenAuthentication,
}
import com.digitalasset.canton.sequencing.authentication.{
  AuthenticationToken,
  AuthenticationTokenManagerConfig,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.AuthenticationServices
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.SequencerNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  AuthenticationInitialState,
  P2PEndpoint,
  PlainTextP2PEndpoint,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.{
  P2PGrpcBftOrderingService,
  P2PGrpcConnectionManager,
  P2PGrpcConnectionState,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  P2PAuthenticationCallbackConfig,
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.memory.InMemoryP2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PConnectionEventListener,
  P2PConnectionSetupId,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.{
  IdentityContextHelper,
  SequencerAuthenticationServerInterceptor,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationService,
  StoredAuthenticationToken,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.{
  BftOrderingMessage,
  BftOrderingMessageBody,
  BftOrderingServiceGrpc,
  ConnectionOpened,
}
import com.digitalasset.canton.synchronizer.sequencing.service.GrpcSequencerAuthenticationService
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.{DefaultTestIdentities, Member}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.validation.{ProtoUnvalidatedSeq, ProtoUnvalidatedString}
import com.digitalasset.canton.version.ProtocolVersion
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.google.protobuf.ByteString
import io.grpc.netty.shaded.io.grpc.netty.{NettyChannelBuilder, NettyServerBuilder}
import io.grpc.stub.{CallStreamObserver, MetadataUtils, ServerCalls, StreamObserver}
import io.grpc.{
  Context,
  Contexts,
  Metadata,
  MethodDescriptor,
  ServerCall,
  ServerCallHandler,
  ServerInterceptor,
  Status,
}
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.MockitoSugar
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}

class P2PAddAuthTokenHeaderGrpcServerInterceptorTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext
    with MockitoSugar {

  private def withInterceptor(
      test: P2PAddAuthTokenHeaderGrpcServerInterceptor => Unit
  ): Unit = withInterceptorAt(testedProtocolVersion)(test)

  private def withInterceptorAt(
      version: ProtocolVersion,
      requireTls: Boolean = false,
      setupCrypto: SymbolicCrypto => Unit = _ => (),
      callbackConfig: P2PAuthenticationCallbackConfig = P2PAuthenticationCallbackConfig(),
      endpointConfigurationGeneration: P2PEndpoint.Id => Option[UUID] = _ => None,
  )(
      test: P2PAddAuthTokenHeaderGrpcServerInterceptor => Unit
  ): Unit = {
    val crypto =
      SymbolicCrypto.create(testedReleaseProtocolVersion, timeouts, loggerFactory)
    setupCrypto(crypto)
    val interceptor = new P2PAddAuthTokenHeaderGrpcServerInterceptor(
      DefaultTestIdentities.physicalSynchronizerId.copy(protocolVersion = version),
      DefaultTestIdentities.sequencerId,
      SynchronizerCrypto(crypto, defaultStaticSynchronizerParameters),
      Seq(version),
      AuthenticationTokenManagerConfig(),
      callbackConfig,
      requireTls,
      endpointConfigurationGeneration,
      DefaultProcessingTimeouts.testing,
      loggerFactory,
    )
    try test(interceptor)
    finally {
      interceptor.close()
      crypto.close()
    }
  }

  private def withMember[A](member: Option[Member])(test: => A): A =
    Context
      .current()
      .withValue(IdentityContextHelper.storedMemberContextKey, member)
      .call(() => test)

  private def malformedEndpointHeaders(): Metadata = {
    val headers = new Metadata()
    // Decoding this header would fail, so rejection also proves the endpoint was never parsed.
    headers.put(
      Metadata.Key.of(
        P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY.name(),
        Metadata.BINARY_BYTE_MARSHALLER,
      ),
      Array[Byte](0),
    )
    headers
  }

  "P2P reverse authentication" should {
    // Exercise admission and cancellation with both the default and custom callback bounds.
    Seq(
      P2PAuthenticationCallbackConfig(),
      P2PAuthenticationCallbackConfig(
        schedulerThreads = PositiveInt.tryCreate(2),
        completionThreads = PositiveInt.one,
        completionQueueSize = PositiveInt.tryCreate(5),
        maxPendingCallbacks = PositiveInt.tryCreate(3),
      ),
    ).foreach { callbackConfig =>
      s"bound pending callbacks to ${callbackConfig.maxPendingCallbacks} globally and one per peer, releasing them on cancellation" in {
        val requests = new AtomicInteger()
        val cancellations = new AtomicInteger()
        // Never answer challenges, keeping admission slots occupied until the client cancels.
        val service = new SequencerAuthenticationServiceGrpc.SequencerAuthenticationService {
          override def sequencerChallenge(
              request: SequencerChallengeRequest
          ): Future[SequencerChallengeResponse] = {
            requests.incrementAndGet().discard
            Context
              .current()
              .addListener(_ => cancellations.incrementAndGet().discard, (r: Runnable) => r.run())
            Promise[SequencerChallengeResponse]().future
          }
          override def sequencerAuthenticate(
              request: SequencerAuthenticateRequest
          ): Future[SequencerAuthenticateResponse] =
            fail("A stalled challenge must never be redeemed")
        }
        val server = NettyServerBuilder
          .forPort(0)
          .addService(
            SequencerAuthenticationServiceGrpc.bindService(service, parallelExecutionContext)
          )
          .build()
          .start()
        try {
          // The stalled server above implements v31 authentication, selected from PV38 onward.
          withInterceptorAt(
            ProtocolVersion.parseUnchecked(38),
            // Keep the configured admission and executor limits, but extend the deadline:
            //  expiry before the admission checks would release slots and invalidate the test.
            callbackConfig = callbackConfig.copy(timeout = PositiveFiniteDuration.ofSeconds(120)),
          ) { interceptor =>
            val headers = new Metadata()
            headers.put(
              P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
              PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(server.getPort)),
            )
            val next = mock[ServerCallHandler[String, String]]
            // Admit one peer, then test its per-peer limit while global capacity remains.
            val calls = (0 until callbackConfig.maxPendingCallbacks.value).map { index =>
              val peer = com.digitalasset.canton.topology.SequencerId(
                com.digitalasset.canton.topology.UniqueIdentifier
                  .tryCreate(s"peer$index", DefaultTestIdentities.namespace)
              )
              val call = mock[ServerCall[String, String]]
              // The interceptor asynchronously calls the stalled authentication server.
              val listener = withMember(Some(peer)) {
                interceptor.interceptCall(call, headers, next)
              }
              if (index == 0) {
                val duplicate = mock[ServerCall[String, String]]
                withMember(Some(peer)) {
                  interceptor.interceptCall(duplicate, headers, next)
                }
                verify(duplicate).close(
                  argThat[Status](_.getCode == Status.Code.RESOURCE_EXHAUSTED),
                  any[Metadata],
                )
              }
              (peer, call, listener)
            }
            // Distinct peers fill the remaining slots; another peer must hit the global limit.
            val excess = mock[ServerCall[String, String]]
            withMember(Some(DefaultTestIdentities.sequencerId)) {
              interceptor.interceptCall(excess, headers, next)
            }
            verify(excess).close(
              argThat[Status](_.getCode == Status.Code.RESOURCE_EXHAUSTED),
              any[Metadata],
            )
            // Every distinct peer reached the callback server despite the rejected duplicate.
            eventually()(requests.get() shouldBe callbackConfig.maxPendingCallbacks.value)
            // Cancellation must reach every stalled RPC and free admission for a replacement.
            calls.foreach(_._3.onCancel())
            eventually()(cancellations.get() shouldBe callbackConfig.maxPendingCallbacks.value)
            val replacement = mock[ServerCall[String, String]]
            withMember(Some(calls.head._1)) {
              interceptor.interceptCall(replacement, headers, next)
            }
            eventually()(requests.get() shouldBe callbackConfig.maxPendingCallbacks.value + 1)
            verifyNoInteractions(next)
          }
        } finally server.shutdownNow().discard
      }
    }

    def withSuccessfulCallback(
        test: (
            P2PAddAuthTokenHeaderGrpcServerInterceptor,
            P2PEndpoint,
            Metadata,
            ByteString,
        ) => Unit
    ): Unit = withControlledCallback(Future.successful(()), Promise[Unit]())(test)

    def withControlledCallback(
        releaseChallenge: Future[Unit],
        challengeReceived: Promise[Unit],
        callbackConfig: P2PAuthenticationCallbackConfig = P2PAuthenticationCallbackConfig(),
        endpointConfigurationGeneration: P2PEndpoint.Id => Option[UUID] = _ => None,
        version: ProtocolVersion = ProtocolVersion.parseUnchecked(38),
    )(
        test: (
            P2PAddAuthTokenHeaderGrpcServerInterceptor,
            P2PEndpoint,
            Metadata,
            ByteString,
        ) => Unit
    ): Unit = {
      var signingKey = Option.empty[Fingerprint]
      // The callback server returns a challenge usable by this symbolic signing key and a token.
      withInterceptorAt(
        version,
        setupCrypto = crypto =>
          signingKey =
            Some(crypto.generateSymbolicSigningKey(usage = SigningKeyUsage.All).fingerprint),
        callbackConfig = callbackConfig,
        endpointConfigurationGeneration = endpointConfigurationGeneration,
      ) { interceptor =>
        val token = ByteString.copyFrom(new Array[Byte](AuthenticationToken.length))
        val service = new SequencerAuthenticationServiceGrpc.SequencerAuthenticationService {
          override def sequencerChallenge(
              request: SequencerChallengeRequest
          ): Future[SequencerChallengeResponse] = {
            challengeReceived.trySuccess(()).discard
            releaseChallenge.map(_ =>
              SequencerChallengeResponse(
                challenge = Some(
                  ChallengeResponse(
                    nonce = ByteString.copyFrom(new Array[Byte](Nonce.length)),
                    fingerprints = ProtoUnvalidatedSeq(
                      Seq(ProtoUnvalidatedString(signingKey.value.toProtoPrimitive))
                    ),
                  )
                ),
                verifier = DefaultTestIdentities.daSequencerId.toProtoPrimitive,
              )
            )
          }
          override def sequencerAuthenticate(
              request: SequencerAuthenticateRequest
          ): Future[SequencerAuthenticateResponse] =
            Future.successful(
              SequencerAuthenticateResponse(
                token = token,
                expiresAt = Some(CantonTimestamp.MaxValue.toProtoTimestamp),
              )
            )
        }
        val legacyService =
          new SequencerAuthenticationServiceGrpc30.SequencerAuthenticationService {
            override def challenge(request: ChallengeRequest): Future[ChallengeResponse] = {
              challengeReceived.trySuccess(()).discard
              releaseChallenge.map(_ =>
                ChallengeResponse(
                  nonce = ByteString.copyFrom(new Array[Byte](Nonce.length)),
                  fingerprints = ProtoUnvalidatedSeq(
                    Seq(ProtoUnvalidatedString(signingKey.value.toProtoPrimitive))
                  ),
                )
              )
            }
            override def authenticate(request: AuthenticateRequest): Future[AuthenticateResponse] =
              Future.successful(
                AuthenticateResponse(
                  token = token,
                  expiresAt = Some(CantonTimestamp.MaxValue.toProtoTimestamp),
                )
              )
            override def logout(request: LogoutRequest): Future[LogoutResponse] =
              fail("The callback must not log out")
          }
        val server = NettyServerBuilder
          .forPort(0)
          .addService(
            SequencerAuthenticationServiceGrpc.bindService(service, parallelExecutionContext)
          )
          .addService(
            SequencerAuthenticationServiceGrpc30
              .bindService(legacyService, parallelExecutionContext)
          )
          .build()
          .start()
        try {
          val headers = new Metadata()
          val endpoint = PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(server.getPort))
          headers.put(P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY, endpoint)
          test(interceptor, endpoint, headers, token)
        } finally server.shutdownNow().discard
      }
    }

    Seq((36, false), (36, true), (37, false), (37, true), (38, false)).foreach {
      case (pv, disconnectBeforeAssociation) =>
        s"route an incoming endpoint only after verifier-bound authentication at PV$pv (disconnect first: $disconnectBeforeAssociation)" in {
          implicit val metricsContext: MetricsContext = MetricsContext.Empty
          withControlledCallback(
            Future.successful(()),
            Promise[Unit](),
            version = ProtocolVersion.parseUnchecked(pv),
          ) { (interceptor, endpoint, headers, _) =>
            val self = DefaultTestIdentities.sequencerId
            val peer = DefaultTestIdentities.daSequencerId
            val peerNode = SequencerNodeId.toBftNodeId(peer)
            val selfNode = SequencerNodeId.toBftNodeId(self)
            val honestNode = BftNodeId("honest")
            val state = new P2PGrpcConnectionState(selfNode, loggerFactory)
            val store = new InMemoryP2PEndpointsStore(Set(endpoint))
            val executor = Executors.newSingleThreadExecutor()
            val input = mock[ModuleRef[BftOrderingMessage]]
            val events = mock[P2PConnectionEventListener]
            val clock = new SimClock(loggerFactory = loggerFactory)
            val manager = new P2PGrpcConnectionManager(
              testedProtocolVersionValidation,
              selfNode,
              P2PConnectionManagementConfig(),
              state,
              store,
              Some(
                AuthenticationInitialState(
                  DefaultTestIdentities.physicalSynchronizerId.copy(
                    protocolVersion = ProtocolVersion.parseUnchecked(pv)
                  ),
                  self,
                  AuthenticationServices(
                    mock[SynchronizerCryptoClient],
                    mock[MemberAuthenticationService],
                    mock[GrpcSequencerAuthenticationService],
                    mock[SequencerAuthenticationServerInterceptor],
                  ),
                  AuthenticationTokenManagerConfig(),
                  None,
                  clock,
                )
              ),
              None,
              events,
              input,
              SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
              clock,
              P2PTransportMetricsConfig(enabled = false),
              executor,
              timeouts,
              loggerFactory,
            )
            try {
              val receiver = Promise[StreamObserver[BftOrderingMessage]]()
              val next: ServerCallHandler[String, String] = (_, _) => {
                manager
                  .createServerSidePeerReceiver(input, mock[CallStreamObserver[BftOrderingMessage]])
                  .value match {
                  case UnlessShutdown.Outcome(value) => receiver.success(value).discard
                  case UnlessShutdown.AbortedDueToShutdown => fail("Receiver setup aborted")
                }
                new ServerCall.Listener[String] {}
              }
              withMember(Some(peer)) {
                interceptor.interceptCall(mock[ServerCall[String, String]], headers, next)
              }
              val incoming = receiver.future.futureValue
              eventually(retryOnTestFailuresOnly = false) {
                state.getSender(Right(peerNode)) should not be empty
                state.getBftNodeId(endpoint.id) shouldBe Option.when(pv >= 38)(peerNode)
                verify(events).onNodeId(
                  eqTo(peerNode),
                  eqTo(Option.when(pv >= 38)(endpoint)),
                )(any[TraceContext])
              }
              verify(events).onConnect(
                any[P2PConnectionSetupId],
                eqTo(Option.when(pv >= 38)(endpoint.id)),
              )(any[TraceContext])
              eventually(retryOnTestFailuresOnly = false) {
                store.listEndpoints().futureUnlessShutdown().futureValueUS shouldBe Seq(
                  endpoint -> Option.when(pv >= 38)(peerNode)
                )
              }
              if (pv < 38) {
                // An unrelated identity can authenticate to the advertised endpoint both while
                //  the incoming peer is connected and after that peer has disconnected.
                if (disconnectBeforeAssociation) {
                  incoming.onCompleted()
                  eventually()(state.getSender(Right(peerNode)) shouldBe None)
                  state.getBftNodeId(endpoint.id) shouldBe None
                }
                state.associateP2PEndpointIdToBftNodeId(endpoint.id, honestNode) shouldBe Right(())
                if (!disconnectBeforeAssociation) {
                  incoming.onCompleted()
                  eventually()(state.getSender(Right(peerNode)) shouldBe None)
                }
                state.getBftNodeId(endpoint.id) shouldBe Some(honestNode)
              } else {
                incoming.onCompleted()
                eventually()(state.getSender(Right(peerNode)) shouldBe None)
                state.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
              }
            } finally {
              manager.close()
              store.close()
              executor.shutdown()
            }
          }
        }
    }

    "retain the incoming configuration generation while reverse authentication is pending" in {
      // Also cover an initially unconfigured endpoint: its captured None must not fall back to
      //  the generation installed while authentication is pending.
      Seq(Some(UUID.randomUUID()), None).foreach { initialGeneration =>
        implicit val metricsContext: MetricsContext = MetricsContext.Empty
        val generation = new AtomicReference(initialGeneration)
        val replacementGeneration = UUID.randomUUID()
        val releaseChallenge = Promise[Unit]()
        val challengeReceived = Promise[Unit]()
        val events = mock[P2PConnectionEventListener]
        when(events.getEndpointConfigurationGeneration(any[P2PEndpoint.Id]))
          .thenAnswer((_: org.mockito.invocation.InvocationOnMock) => generation.get())
        try
          withControlledCallback(
            releaseChallenge.future,
            challengeReceived,
            P2PAuthenticationCallbackConfig(timeout = PositiveFiniteDuration.ofSeconds(120)),
            endpointConfigurationGeneration = events.getEndpointConfigurationGeneration,
          ) { (interceptor, endpoint, headers, _) =>
            // The authenticated peer is this node, so receiver setup reports a self-connection.
            val self = DefaultTestIdentities.daSequencerId
            val state = new P2PGrpcConnectionState(SequencerNodeId.toBftNodeId(self), loggerFactory)
            val store = new InMemoryP2PEndpointsStore(Set(endpoint))
            val executor = Executors.newSingleThreadExecutor()
            val input = mock[ModuleRef[BftOrderingMessage]]
            val clock = new SimClock(loggerFactory = loggerFactory)
            val manager = new P2PGrpcConnectionManager(
              testedProtocolVersionValidation,
              SequencerNodeId.toBftNodeId(self),
              P2PConnectionManagementConfig(),
              state,
              store,
              Some(
                AuthenticationInitialState(
                  DefaultTestIdentities.physicalSynchronizerId,
                  self,
                  AuthenticationServices(
                    mock[SynchronizerCryptoClient],
                    mock[MemberAuthenticationService],
                    mock[GrpcSequencerAuthenticationService],
                    mock[SequencerAuthenticationServerInterceptor],
                  ),
                  AuthenticationTokenManagerConfig(),
                  None,
                  clock,
                )
              ),
              None,
              events,
              input,
              SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
              clock,
              P2PTransportMetricsConfig(enabled = false),
              executor,
              timeouts,
              loggerFactory,
            )
            try {
              val observer = mock[CallStreamObserver[BftOrderingMessage]]
              val handlerStarted = Promise[Unit]()
              val next: ServerCallHandler[String, String] = (_, _) => {
                manager.createServerSidePeerReceiver(input, observer)
                handlerStarted.success(()).discard
                new ServerCall.Listener[String] {}
              }
              val call = mock[ServerCall[String, String]]
              loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.WARN))(
                {
                  withMember(Some(self)) {
                    interceptor.interceptCall(call, headers, next)
                  }
                  // `withControlledCallback` above holds the challenge response on
                  //  `releaseChallenge`. Once the challenge request arrives, changing the mocked
                  //  generation simulates removal and re-addition before allowing
                  //  reverse authentication to finish.
                  challengeReceived.future.futureValue
                  generation.set(None)
                  generation.set(Some(replacementGeneration))
                  releaseChallenge.success(()).discard
                  handlerStarted.future.futureValue
                  // Receiver setup must report the original snapshot, not the replacement.
                  eventually(retryOnTestFailuresOnly = false) {
                    verify(events).onSelfConnection(eqTo(endpoint.id), eqTo(initialGeneration))(
                      any[TraceContext]
                    )
                  }
                },
                _.exists(
                  _.warningMessage.contains("the endpoint resolves to this node")
                ) shouldBe true,
              )
              verify(events, never).onSelfConnection(
                eqTo(endpoint.id),
                eqTo(Some(replacementGeneration)),
              )(any[TraceContext])
            } finally {
              manager.close()
              store.close()
              executor.shutdown()
            }
          }
        finally releaseChallenge.trySuccess(()).discard
      }
    }

    "deliver an immediately sent opener only after a stalled callback succeeds" in {
      // The callback server signals when it receives the challenge request and waits for release.
      val releaseChallenge = Promise[Unit]()
      val challengeReceived = Promise[Unit]()
      try
        withControlledCallback(
          releaseChallenge.future,
          challengeReceived,
          P2PAuthenticationCallbackConfig(timeout = PositiveFiniteDuration.ofSeconds(120)),
        ) { (interceptor, _, headers, _) =>
          // Record handler startup and messages received by the server, in order.
          val handlerStarted = Promise[Unit]()
          val receivedOpener = Promise[BftOrderingMessage]()
          val receivedFollowUp = Promise[BftOrderingMessage]()
          // Record the corresponding echoes received by the client.
          val responseOpener = Promise[BftOrderingMessage]()
          val responseFollowUp = Promise[BftOrderingMessage]()
          // Observe completion of both directions of the stream.
          val requestCompleted = Promise[Unit]()
          val responseCompleted = Promise[Unit]()
          val opener = BftOrderingMessage(
            traceContext = "",
            body = Some(
              BftOrderingMessageBody(
                BftOrderingMessageBody.Message.ConnectionOpened(ConnectionOpened())
              )
            ),
            sentBy = DefaultTestIdentities.daSequencerId.toProtoPrimitive,
            sentAt = Some(CantonTimestamp.MinValue.toProtoTimestamp),
          )
          val followUp = BftOrderingMessage.defaultInstance
          val serverExecutor = Executors.newSingleThreadExecutor()
          // The server receiver records each message and echoes it to the client.
          val service = new P2PGrpcBftOrderingService(
            (out, _) => {
              handlerStarted.trySuccess(()).discard
              Some(UnlessShutdown.Outcome(new StreamObserver[BftOrderingMessage] {
                override def onNext(value: BftOrderingMessage): Unit = {
                  if (!receivedOpener.trySuccess(value)) receivedFollowUp.trySuccess(value).discard
                  out.onNext(value)
                }
                override def onError(error: Throwable): Unit = {
                  receivedOpener.tryFailure(error).discard
                  receivedFollowUp.tryFailure(error).discard
                  requestCompleted.tryFailure(error).discard
                }
                override def onCompleted(): Unit = {
                  out.onCompleted()
                  requestCompleted.trySuccess(()).discard
                }
              }))
            },
            loggerFactory,
          )
          // Supply the authenticated peer identity before the callback interceptor runs.
          val identityInterceptor = new ServerInterceptor {
            override def interceptCall[ReqT, RespT](
                call: ServerCall[ReqT, RespT],
                metadata: Metadata,
                next: ServerCallHandler[ReqT, RespT],
            ): ServerCall.Listener[ReqT] =
              Contexts.interceptCall(
                Context
                  .current()
                  .withValue(
                    IdentityContextHelper.storedMemberContextKey,
                    Some(DefaultTestIdentities.daSequencerId),
                  ),
                call,
                metadata,
                next,
              )
          }
          val server = NettyServerBuilder
            .forPort(0)
            .executor(serverExecutor)
            .addService(BftOrderingServiceGrpc.bindService(service, parallelExecutionContext))
            .intercept(interceptor)
            .intercept(identityInterceptor)
            .build()
            .start()
          val client = NettyChannelBuilder
            .forAddress("127.0.0.1", server.getPort)
            .usePlaintext()
            .build()
          try {
            val response = new StreamObserver[BftOrderingMessage] {
              override def onNext(value: BftOrderingMessage): Unit =
                if (!responseOpener.trySuccess(value)) responseFollowUp.trySuccess(value).discard
              override def onError(error: Throwable): Unit = {
                handlerStarted.tryFailure(error).discard
                receivedOpener.tryFailure(error).discard
                receivedFollowUp.tryFailure(error).discard
                responseOpener.tryFailure(error).discard
                responseFollowUp.tryFailure(error).discard
                requestCompleted.tryFailure(error).discard
                responseCompleted.tryFailure(error).discard
              }
              override def onCompleted(): Unit = responseCompleted.trySuccess(()).discard
            }
            // Start a real bidirectional RPC using the callback endpoint in the request headers.
            val request = BftOrderingServiceGrpc
              .stub(client)
              .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
              .receive(response)
            // Submit the opener immediately, before the callback challenge is released.
            request.onNext(opener)
            // Give the submitted opener time to reach the server while the callback is pending.
            // This does not prove that the opener has reached the server's transport.
            challengeReceived.future.futureValue
            always(500.millis) {
              handlerStarted.isCompleted shouldBe false
              receivedOpener.isCompleted shouldBe false
            }

            // Authentication can now complete; the previously sent message must reach the handler.
            releaseChallenge.success(()).discard
            handlerStarted.future.futureValue
            receivedOpener.future.futureValue shouldBe opener
            responseOpener.future.futureValue shouldBe opener
            // A second round trip and clean completion show that the stream remains usable.
            request.onNext(followUp)
            request.onCompleted()
            receivedFollowUp.future.futureValue shouldBe followUp
            responseFollowUp.future.futureValue shouldBe followUp
            requestCompleted.future.futureValue
            responseCompleted.future.futureValue
          } finally {
            // Unblock a pending callback even on failure, then shut down the transport.
            releaseChallenge.trySuccess(()).discard
            client.shutdownNow().discard
            server.shutdownNow().discard
            server.awaitTermination(10, TimeUnit.SECONDS) shouldBe true
            serverExecutor.shutdown().discard
          }
        }
      finally releaseChallenge.trySuccess(()).discard
    }

    "send authentication headers only after a successful callback and preserve the stream context" in {
      withSuccessfulCallback { (interceptor, endpoint, headers, token) =>
        val call = mock[ServerCall[String, String]]
        val setupPromise = Promise[(Context, Metadata, Metadata)]()
        val delegate = mock[ServerCall.Listener[String]]
        // Check that handler setup sees the authenticated peer and its advertised endpoint.
        val next: ServerCallHandler[String, String] = (wrapped, requestHeaders) => {
          P2PAddAuthTokenHeaderGrpcServerInterceptor.peerEndpointContextKey.get() shouldBe Some(
            endpoint
          )
          IdentityContextHelper.getCurrentStoredMember shouldBe Some(
            DefaultTestIdentities.daSequencerId
          )
          val responseHeaders = new Metadata()
          wrapped.sendHeaders(responseHeaders)
          setupPromise.success((Context.current(), requestHeaders, responseHeaders)).discard
          delegate
        }
        // Start the callback: the interceptor contacts the authentication server at endpoint,
        //  then invokes next only after the challenge and token RPCs succeed.
        val listener = withMember(Some(DefaultTestIdentities.daSequencerId)) {
          interceptor.interceptCall(call, headers, next)
        }
        val (establishedContext, requestHeaders, responseHeaders) = setupPromise.future.futureValue
        requestHeaders should be theSameInstanceAs headers
        responseHeaders.get(Constant.AUTH_TOKEN_METADATA_KEY) shouldBe
          AuthenticationToken.tryFromProtoPrimitive(token)
        responseHeaders.get(Constant.MEMBER_ID_METADATA_KEY) shouldBe
          DefaultTestIdentities.sequencerId.toProtoPrimitive
        responseHeaders.get(Constant.SYNCHRONIZER_ID_METADATA_KEY) shouldBe
          DefaultTestIdentities.physicalSynchronizerId
            .copy(protocolVersion = ProtocolVersion.parseUnchecked(38))
            .toProtoPrimitive
        verify(call).sendHeaders(responseHeaders)
        // Once setup completes, inbound messages must reach the installed listener.
        listener.onMessage("message")
        verify(delegate).onMessage("message")
        interceptor.close()
        establishedContext.isCancelled shouldBe false
        verify(call, never).close(any[Status], any[Metadata])
      }
    }

    Seq(
      Status.PERMISSION_DENIED.withDescription("handler private detail").asRuntimeException() ->
        Status.Code.PERMISSION_DENIED,
      new IllegalStateException("handler private detail") -> Status.Code.UNKNOWN,
    ).foreach { case (error, expectedCode) =>
      s"hide handler setup error details for $expectedCode" in {
        withSuccessfulCallback { (interceptor, _, headers, _) =>
          val call = mock[ServerCall[String, String]]
          val next: ServerCallHandler[String, String] = (_, _) => throw error
          withMember(Some(DefaultTestIdentities.daSequencerId)) {
            interceptor.interceptCall(call, headers, next)
          }
          eventually(retryOnTestFailuresOnly = false) {
            verify(call).close(
              argThat[Status](status =>
                status.getCode == expectedCode &&
                  status.getDescription == "P2P streaming handler setup failed" &&
                  Option(status.getCause).isEmpty
              ),
              any[Metadata],
            )
          }
        }
      }
    }

    "keep a P2P stream active after callback resources shut down" in {
      withSuccessfulCallback { (interceptor, _, headers, _) =>
        // Verify transport delivery: the opener arrives and the established stream still
        //  echoes a message after the interceptor shuts down its callback resources.
        val serverExecutor = Executors.newSingleThreadExecutor()
        val serverStreamCompleted = Promise[Unit]()
        val service = new P2PGrpcBftOrderingService(
          (out, _) => {
            // Simulate the connection opener, then echo each message received from the client.
            out.onNext(BftOrderingMessage.defaultInstance)
            Some(UnlessShutdown.Outcome(new StreamObserver[BftOrderingMessage] {
              override def onNext(value: BftOrderingMessage): Unit = out.onNext(value)
              override def onError(error: Throwable): Unit =
                serverStreamCompleted.tryFailure(error).discard
              override def onCompleted(): Unit = {
                out.onCompleted()
                serverStreamCompleted.trySuccess(()).discard
              }
            }))
          },
          loggerFactory,
        )
        val identityInterceptor = new ServerInterceptor {
          override def interceptCall[ReqT, RespT](
              call: ServerCall[ReqT, RespT],
              metadata: Metadata,
              next: ServerCallHandler[ReqT, RespT],
          ): ServerCall.Listener[ReqT] =
            Contexts.interceptCall(
              Context
                .current()
                .withValue(
                  IdentityContextHelper.storedMemberContextKey,
                  Some(DefaultTestIdentities.daSequencerId),
                ),
              call,
              metadata,
              next,
            )
        }
        val streamingServer = NettyServerBuilder
          .forPort(0)
          .executor(serverExecutor)
          .addService(BftOrderingServiceGrpc.bindService(service, parallelExecutionContext))
          .intercept(interceptor)
          .intercept(identityInterceptor)
          .build()
          .start()
        val client = NettyChannelBuilder
          .forAddress("127.0.0.1", streamingServer.getPort)
          .usePlaintext()
          .build()
        try {
          val opened = Promise[Unit]()
          val echoed = Promise[Unit]()
          val response = new StreamObserver[BftOrderingMessage] {
            override def onNext(value: BftOrderingMessage): Unit =
              if (!opened.trySuccess(())) echoed.trySuccess(()).discard
            override def onError(error: Throwable): Unit = {
              opened.tryFailure(error).discard
              echoed.tryFailure(error).discard
            }
            override def onCompleted(): Unit = ()
          }
          // Start the real streaming RPC; its interceptor performs a callback to endpoint.
          val request = BftOrderingServiceGrpc
            .stub(client)
            .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers))
            .receive(response)
          opened.future.futureValue
          // Closing the interceptor after setup must not cancel the established stream.
          interceptor.close()
          // The second response is this client message echoed back, not the server's opener.
          request.onNext(BftOrderingMessage.defaultInstance)
          echoed.future.futureValue
          request.onCompleted()
          // Surface errors from the server-side request observer on the test thread.
          serverStreamCompleted.future.futureValue
        } finally {
          client.shutdownNow().discard
          streamingServer.shutdownNow().discard
          streamingServer.awaitTermination(10, TimeUnit.SECONDS) shouldBe true
          serverExecutor.shutdown().discard
        }
      }
    }

    "expire a stalled callback without starting the handler" in {
      // Leave the challenge unanswered and check that the incoming call times out without
      //  starting the handler. The one-second deadline starts when the callback is admitted:
      //  under load, it may expire before the callback server receives the challenge.
      //  Therefore, this test does not require the server to observe RPC cancellation.
      //  An explicit cancellation test below first waits for the server to receive the challenge,
      //  then checks that cancelling the incoming call also cancels the outgoing RPC.
      val service = new SequencerAuthenticationServiceGrpc.SequencerAuthenticationService {
        override def sequencerChallenge(
            request: SequencerChallengeRequest
        ): Future[SequencerChallengeResponse] =
          Promise[SequencerChallengeResponse]().future
        override def sequencerAuthenticate(
            request: SequencerAuthenticateRequest
        ): Future[SequencerAuthenticateResponse] =
          fail("A stalled challenge must never be redeemed")
      }
      val server = NettyServerBuilder
        .forPort(0)
        .addService(
          SequencerAuthenticationServiceGrpc.bindService(service, parallelExecutionContext)
        )
        .build()
        .start()
      try {
        // The stalled server above implements v31 authentication, selected from PV38 onward.
        withInterceptorAt(
          ProtocolVersion.parseUnchecked(38),
          callbackConfig = P2PAuthenticationCallbackConfig(
            timeout = PositiveFiniteDuration.ofSeconds(1)
          ),
        ) { interceptor =>
          val headers = new Metadata()
          headers.put(
            P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
            PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(server.getPort)),
          )
          val call = mock[ServerCall[String, String]]
          val next = mock[ServerCallHandler[String, String]]
          // Start the asynchronous callback to the server whose challenge never completes.
          withMember(Some(DefaultTestIdentities.sequencerId)) {
            interceptor.interceptCall(call, headers, next)
          }
          // Wait for the deadline even if the scheduler runs late under load.
          eventually(maxPollInterval = 100.millis, retryOnTestFailuresOnly = false) {
            verify(call).close(
              argThat[Status](_.getCode == Status.Code.DEADLINE_EXCEEDED),
              any[Metadata],
            )
          }
          verifyNoInteractions(next)
        }
      } finally server.shutdownNow().discard
    }

    "reject plaintext callbacks on a TLS node before starting the handler" in
      withInterceptorAt(testedProtocolVersion, requireTls = true) { interceptor =>
        val headers = new Metadata()
        headers.put(
          P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
          PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(1)),
        )
        val call = mock[ServerCall[String, String]]
        val next = mock[ServerCallHandler[String, String]]
        withMember(Some(DefaultTestIdentities.sequencerId)) {
          interceptor.interceptCall(call, headers, next)
        }
        verify(call).close(
          argThat[Status](_.getCode == Status.Code.PERMISSION_DENIED),
          any[Metadata],
        )
        verifyNoInteractions(next)
      }

    Seq(
      ("the callback verifier differs", 38, Status.UNAUTHENTICATED, false),
      ("the callback RPC fails", 38, Status.PERMISSION_DENIED, false),
      ("reverse authentication shuts down on PV37", 37, Status.UNAVAILABLE, true),
      ("reverse authentication shuts down on PV38", 38, Status.UNAVAILABLE, true),
    ).foreach { case (failure, pv, expectedStatus, shutdownBeforeOpener) =>
      s"abort receiver setup without poisoning an honest endpoint when $failure" in {
        implicit val metricsContext: MetricsContext = MetricsContext.Empty
        val version = ProtocolVersion.parseUnchecked(pv)
        val psid = DefaultTestIdentities.physicalSynchronizerId.copy(protocolVersion = version)
        val sequencer1 = DefaultTestIdentities.sequencerId
        val honestSequencer2 = DefaultTestIdentities.daSequencerId
        val maliciousSequencerM = com.digitalasset.canton.topology.SequencerId(
          com.digitalasset.canton.topology.UniqueIdentifier
            .tryCreate("M", DefaultTestIdentities.namespace)
        )
        val authenticateCalls = new java.util.concurrent.atomic.AtomicInteger()
        val challengeReceived = Promise[Unit]()
        // The sequencer's endpoint is advertised as another sequencer's.
        //  For shutdown, leave the challenge unanswered so the callback is still pending when
        //  the interceptor closes, rather than racing an RPC failure.
        //  Otherwise, return the honest verifier identity for the mismatch case,
        //  or fail the challenge for the RPC failure case.
        val honestAuthenticationService =
          new SequencerAuthenticationServiceGrpc.SequencerAuthenticationService {
            override def sequencerChallenge(
                request: SequencerChallengeRequest
            ): Future[SequencerChallengeResponse] =
              if (shutdownBeforeOpener) {
                challengeReceived.trySuccess(()).discard
                Promise[SequencerChallengeResponse]().future
              } else if (expectedStatus.getCode == Status.Code.UNAUTHENTICATED)
                Future.successful(
                  SequencerChallengeResponse(
                    challenge = Some(ChallengeResponse.defaultInstance),
                    verifier = honestSequencer2.toProtoPrimitive,
                  )
                )
              else
                Future.failed(
                  expectedStatus.withDescription("callback private detail").asRuntimeException()
                )

            override def sequencerAuthenticate(
                request: SequencerAuthenticateRequest
            ): Future[SequencerAuthenticateResponse] = {
              authenticateCalls.incrementAndGet().discard
              Future.failed(Status.INTERNAL.asRuntimeException())
            }
          }
        // PV37 uses the v30 challenge; leaving it unimplemented would race shutdown with an
        //  immediate UNIMPLEMENTED response instead of exercising cancellation of a pending RPC.
        val legacyAuthenticationService =
          new SequencerAuthenticationServiceGrpc30.SequencerAuthenticationService {
            override def challenge(request: ChallengeRequest): Future[ChallengeResponse] = {
              challengeReceived.trySuccess(()).discard
              Promise[ChallengeResponse]().future
            }
            override def authenticate(request: AuthenticateRequest): Future[AuthenticateResponse] =
              fail("A stalled challenge must never be redeemed")
            override def logout(request: LogoutRequest): Future[LogoutResponse] =
              fail("A stalled challenge must never log out")
          }
        val callbackServer = NettyServerBuilder
          .forPort(0)
          .addService(
            SequencerAuthenticationServiceGrpc.bindService(
              honestAuthenticationService,
              parallelExecutionContext,
            )
          )
          .addService(
            SequencerAuthenticationServiceGrpc30.bindService(
              legacyAuthenticationService,
              parallelExecutionContext,
            )
          )
          .build()
          .start()
        val honestEndpoint =
          PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(callbackServer.getPort))
        val thisNode = SequencerNodeId.toBftNodeId(sequencer1)
        val honestNode = SequencerNodeId.toBftNodeId(honestSequencer2)
        val attackerNode = SequencerNodeId.toBftNodeId(maliciousSequencerM)
        val state = new P2PGrpcConnectionState(thisNode, loggerFactory)
        val store = new InMemoryP2PEndpointsStore(Set(honestEndpoint))
        val executor = Executors.newSingleThreadExecutor()
        val inputModule = mock[ModuleRef[BftOrderingMessage]]
        val events = mock[P2PConnectionEventListener]
        val clock = new SimClock(loggerFactory = loggerFactory)
        val manager = new P2PGrpcConnectionManager(
          testedProtocolVersionValidation,
          thisNode,
          P2PConnectionManagementConfig(),
          state,
          store,
          Some(
            AuthenticationInitialState(
              psid,
              sequencer1,
              AuthenticationServices(
                mock[SynchronizerCryptoClient],
                mock[MemberAuthenticationService],
                mock[GrpcSequencerAuthenticationService],
                mock[SequencerAuthenticationServerInterceptor],
              ),
              AuthenticationTokenManagerConfig(),
              None,
              clock,
            )
          ),
          None,
          events,
          inputModule,
          SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
          clock,
          P2PTransportMetricsConfig(enabled = false),
          executor,
          timeouts,
          loggerFactory,
        )
        try {
          // Seed both connection state and the in-memory endpoint store with the honest association.
          state.associateP2PEndpointIdToBftNodeId(honestEndpoint.id, honestNode) shouldBe Right(())
          store
            .associate(honestEndpoint, honestNode)
            .futureUnlessShutdown()
            .futureValueUS shouldBe true
          val call = mock[ServerCall[BftOrderingMessage, BftOrderingMessage]]
          val marshaller = mock[MethodDescriptor.Marshaller[BftOrderingMessage]]
          when(call.getMethodDescriptor).thenReturn(
            MethodDescriptor
              .newBuilder[BftOrderingMessage, BftOrderingMessage]()
              .setType(MethodDescriptor.MethodType.BIDI_STREAMING)
              .setFullMethodName("test/receive")
              .setRequestMarshaller(marshaller)
              .setResponseMarshaller(marshaller)
              .build()
          )
          val service = new P2PGrpcBftOrderingService(
            (observer, tc) =>
              manager.createServerSidePeerReceiver(inputModule, observer)(metricsContext, tc),
            loggerFactory,
          )
          // Use gRPC's real response observer: sending the manager's opener invokes sendHeaders.
          val next =
            ServerCalls.asyncBidiStreamingCall((observer: StreamObserver[BftOrderingMessage]) =>
              service.receive(observer)
            )
          val token = AuthenticationToken.tryFromProtoPrimitive(
            ByteString.copyFrom(new Array[Byte](AuthenticationToken.length))
          )
          val tokenValidator = mock[MemberAuthenticationService]
          when(tokenValidator.validateToken(psid, maliciousSequencerM, token)).thenReturn(
            Right(
              StoredAuthenticationToken(
                maliciousSequencerM,
                CantonTimestamp.MaxValue,
                token,
                Fingerprint.tryFromString("test-key"),
              )
            )
          )
          val incomingAuth =
            new SequencerAuthenticationServerInterceptor(tokenValidator, loggerFactory)
          // Authenticate as the attacker while advertising the honest sequencer's endpoint.
          val headers =
            SequencerClientTokenAuthentication.authenticationMetadata(
              psid,
              maliciousSequencerM,
              token,
            )
          headers.put(
            P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
            honestEndpoint,
          )
          withInterceptorAt(
            version,
            // Keep shutdown from racing the callback deadline while waiting for the challenge.
            callbackConfig = P2PAuthenticationCallbackConfig(
              timeout = PositiveFiniteDuration.ofSeconds(120)
            ),
          ) { interceptor =>
            def startCall(): Unit =
              incomingAuth
                .interceptCall[BftOrderingMessage, BftOrderingMessage](
                  call,
                  headers,
                  (authenticatedCall, requestHeaders) =>
                    interceptor
                      .interceptCall(authenticatedCall, requestHeaders, next),
                )
                .discard

            // Incoming authentication invokes the callback interceptor, which contacts honestEndpoint.
            startCall()
            // For either protocol, shut down only after the callback RPC is known to be pending.
            if (shutdownBeforeOpener) {
              challengeReceived.future.futureValue
              interceptor.close()
            }
            eventually(retryOnTestFailuresOnly = false) {
              verify(call).close(
                argThat[Status](status =>
                  status.getCode == expectedStatus.getCode &&
                    (shutdownBeforeOpener ||
                      status.getDescription == "P2P callback authentication failed") &&
                    Option(status.getCause).isEmpty
                ),
                any[Metadata],
              )
            }
          }
          verify(call).close(
            argThat[Status](_.getCode == expectedStatus.getCode),
            any[Metadata],
          )
          verify(call, times(1)).close(any[Status], any[Metadata])
          verify(call, never).sendHeaders(any[Metadata])
          verify(call, never).sendMessage(any[BftOrderingMessage])
          // No token redemption, receiver, or attacker association may result from the failed setup.
          authenticateCalls.get() shouldBe 0
          state.getBftNodeId(honestEndpoint.id) shouldBe Some(honestNode)
          state.hasSender(Right(attackerNode)) shouldBe false
          state.connections should contain only (Some(honestEndpoint.id) -> Some(honestNode))
          store.listEndpoints().futureUnlessShutdown().futureValueUS should contain only (
            honestEndpoint -> Some(honestNode)
          )
          verify(events, never).onNodeId(any[BftNodeId], any[Option[P2PEndpoint]])(
            any[TraceContext]
          )
          verifyNoInteractions(inputModule)
        } finally {
          manager.close()
          store.close()
          executor.shutdown()
          callbackServer.shutdownNow().discard
        }
      }
    }

    "reject receiver setup when the interceptor is shutting down" in withInterceptor {
      interceptor =>
        interceptor.close()
        val call = mock[ServerCall[String, String]]
        val next = mock[ServerCallHandler[String, String]]
        val headers = new Metadata()
        headers.put(
          P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
          PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(1)),
        )
        withMember(Some(DefaultTestIdentities.sequencerId)) {
          interceptor.interceptCall(call, headers, next)
        }
        verify(call).close(
          argThat[Status](_.getCode == Status.Code.UNAVAILABLE),
          any[Metadata],
        )
        verifyNoInteractions(next)
    }

    Seq(
      "participant" -> DefaultTestIdentities.participant1,
      "mediator" -> DefaultTestIdentities.mediatorId,
    ).foreach { case (role, member) =>
      s"reject an authenticated $role before accessing the callback endpoint" in withInterceptor {
        interceptor =>
          val call = mock[ServerCall[String, String]]
          val next = mock[ServerCallHandler[String, String]]
          val headers = malformedEndpointHeaders()

          withMember(Some(member)) {
            interceptor.interceptCall(call, headers, next)
          }

          verify(call).close(
            argThat[Status](_.getCode == Status.Code.PERMISSION_DENIED),
            argThat[Metadata](_.keys().isEmpty),
          )
          verifyNoInteractions(next)
      }
    }

    "reject a missing authenticated identity before accessing the callback endpoint" in withInterceptor {
      interceptor =>
        val call = mock[ServerCall[String, String]]
        val next = mock[ServerCallHandler[String, String]]
        val headers = malformedEndpointHeaders()

        withMember(None) {
          interceptor.interceptCall(call, headers, next)
        }

        verify(call).close(
          argThat[Status](_.getCode == Status.Code.UNAUTHENTICATED),
          argThat[Metadata](_.keys().isEmpty),
        )
        verifyNoInteractions(next)
    }

    "reject an already cancelled incoming stream without starting the handler" in withInterceptor {
      interceptor =>
        val call = mock[ServerCall[String, String]]
        val headers = new Metadata()
        headers.put(
          P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY,
          PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(1)),
        )
        val next = mock[ServerCallHandler[String, String]]
        val streamContext = Context.current().withCancellation()
        // Cancel before admission, so no connection failure can win the cancellation race.
        streamContext.cancel(Status.CANCELLED.asRuntimeException()).discard
        streamContext.run(() =>
          withMember(Some(DefaultTestIdentities.sequencerId)) {
            interceptor.interceptCall(call, headers, next).onCancel()
          }
        )
        verify(call).close(argThat[Status](_.getCode == Status.Code.CANCELLED), any[Metadata])
        verifyNoInteractions(next)
    }

    "cancel an authenticated callback without starting the handler" in {
      val challengeReceived = Promise[Unit]()
      val cancelled = Promise[Unit]()
      // Keep the challenge RPC pending, and signal only after registering a listener that
      //  observes its cancellation on the callback server.
      val service = new SequencerAuthenticationServiceGrpc.SequencerAuthenticationService {
        override def sequencerChallenge(
            request: SequencerChallengeRequest
        ): Future[SequencerChallengeResponse] = {
          Context
            .current()
            .addListener(_ => cancelled.trySuccess(()).discard, (r: Runnable) => r.run())
          challengeReceived.trySuccess(()).discard
          Promise[SequencerChallengeResponse]().future
        }
        override def sequencerAuthenticate(
            request: SequencerAuthenticateRequest
        ): Future[SequencerAuthenticateResponse] =
          fail("A stalled challenge must never be redeemed")
      }
      val server = NettyServerBuilder
        .forPort(0)
        .addService(
          SequencerAuthenticationServiceGrpc.bindService(service, parallelExecutionContext)
        )
        .build()
        .start()
      try
        withInterceptorAt(
          // The stalled server above implements v31 authentication, selected from PV38 onward.
          //  Allow enough time for the server to receive the challenge before explicitly
          //  cancelling the stream.
          ProtocolVersion.parseUnchecked(38),
          callbackConfig = P2PAuthenticationCallbackConfig(
            timeout = PositiveFiniteDuration.ofSeconds(120)
          ),
        ) { interceptor =>
          val call = mock[ServerCall[String, String]]
          val endpoint = PlainTextP2PEndpoint("127.0.0.1", Port.tryCreate(server.getPort))
          val headers = new Metadata()
          headers.put(P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY, endpoint)
          val next = mock[ServerCallHandler[String, String]]
          // Start the callback RPC; the server will leave its challenge unanswered.
          val listener = withMember(Some(DefaultTestIdentities.sequencerId)) {
            interceptor.interceptCall(call, headers, next)
          }
          // Wait until the callback server receives the challenge and registers its cancellation
          //  listener. CI load can delay challenge delivery: cancelling before receipt would
          //  leave no server-side RPC on which to observe cancellation.
          challengeReceived.future.futureValue
          listener.onCancel()
          verify(call).close(argThat[Status](_.getCode == Status.Code.CANCELLED), any[Metadata])
          cancelled.future.futureValue
          verifyNoInteractions(next)
        }
      finally server.shutdownNow().discard
    }
  }
}
