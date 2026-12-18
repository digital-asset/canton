// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication

import com.daml.metrics.api.MetricsContext
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.config.{NonNegativeDuration, ProcessingTimeout}
import com.digitalasset.canton.crypto.SynchronizerCrypto
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.OnShutdownRunner.PureOnShutdownRunner
import com.digitalasset.canton.lifecycle.{
  AsyncOrSyncCloseable,
  FlagCloseableAsync,
  SyncCloseable,
  UnlessShutdown,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.networking.Endpoint
import com.digitalasset.canton.networking.grpc.{ClientChannelBuilder, GrpcManagedChannel}
import com.digitalasset.canton.sequencing.authentication.grpc.{
  AuthenticationTokenWithExpiry,
  SequencerClientTokenAuthentication,
}
import com.digitalasset.canton.sequencing.authentication.{
  AuthenticationTokenManagerConfig,
  AuthenticationTokenProvider,
  MemberAuthentication,
}
import com.digitalasset.canton.sequencing.client.transports.GrpcSequencerClientAuth.ChannelTokenFetcher
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  P2PEndpoint,
  createNettyClientChannelBuilder,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.P2PAuthenticationCallbackConfig
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.IdentityContextHelper
import com.digitalasset.canton.topology.{Member, PhysicalSynchronizerId, SequencerId}
import com.digitalasset.canton.tracing.{TraceContext, TraceContextGrpc}
import com.digitalasset.canton.util.Mutex
import com.digitalasset.canton.version.ProtocolVersion
import io.grpc.*
import io.grpc.ForwardingServerCall.SimpleForwardingServerCall

import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{
  ArrayBlockingQueue,
  RejectedExecutionException,
  ScheduledThreadPoolExecutor,
  ThreadPoolExecutor,
  TimeUnit,
}
import scala.collection.mutable
import scala.concurrent.ExecutionContextExecutor
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

/** Authenticates this server back to an authenticated peer by fetching a token from its advertised
  * endpoint (the callback). Since starting the streaming handler can immediately send a connection
  * opener, whose response headers must contain that token, this interceptor fetches the token
  * asynchronously before starting the handler, rather than blocking a shared P2P server worker in
  * sendHeaders. Otherwise, slow callbacks could exhaust those workers and prevent processing of
  * consensus traffic.
  *
  * @param member
  *   This server's identity, used to obtain a token from the peer.
  * @param config
  *   Token provider configuration; retries are disabled for the callback.
  * @param callbackConfig
  *   Bounds the callback deadline, concurrency, and queue capacity.
  * @param requireTls
  *   Whether to reject advertised callback endpoints without transport security.
  * @param getEndpointConfigurationGeneration
  *   Looks up the local configuration generation of an advertised endpoint, or returns `None` if it
  *   is not configured. The interceptor captures it before asynchronous reverse authentication and
  *   passes it locally to receiver setup, so a late self-connection result cannot affect an
  *   endpoint removed and re-added while authentication was pending.
  */
private[bftordering] class P2PAddAuthTokenHeaderGrpcServerInterceptor(
    synchronizerId: PhysicalSynchronizerId,
    member: Member,
    crypto: SynchronizerCrypto,
    supportedProtocolVersions: Seq[ProtocolVersion],
    config: AuthenticationTokenManagerConfig,
    callbackConfig: P2PAuthenticationCallbackConfig,
    requireTls: Boolean,
    getEndpointConfigurationGeneration: P2PEndpoint.Id => Option[UUID],
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
)(implicit executionContextExecutor: ExecutionContextExecutor)
    extends ServerInterceptor
    with NamedLogging
    with FlagCloseableAsync {

  private val tokenProvider = AuthenticationTokenProvider(
    synchronizerId,
    member,
    crypto,
    supportedProtocolVersions,
    config.copy(retries = NonNegativeInt.zero),
    metricsO = None,
    metricsContext = MetricsContext.Empty,
    timeouts.copy(network = NonNegativeDuration.tryFromDuration(callbackConfig.timeout.duration)),
    loggerFactory,
  )

  private val clientChannelBuilder = ClientChannelBuilder(loggerFactory)

  // Schedules the total callback deadline, including time queued before channel creation.
  private val callbackDeadlineScheduler =
    new ScheduledThreadPoolExecutor(callbackConfig.schedulerThreads.value)
  callbackDeadlineScheduler.setRemoveOnCancelPolicy(true)

  // Runs callback channel creation and the handoff to the authenticated streaming handler.
  //  Token RPCs and their future continuations use the supplied execution context without waiting.
  //  Equal core and maximum sizes keep the worker count fixed; keep-alive (third argument)
  //  is unused because core threads do not time out.
  //  The bounded queue rejects overload instead of accumulating work.
  private val callbackExecutor = new ThreadPoolExecutor(
    callbackConfig.completionThreads.value,
    callbackConfig.completionThreads.value,
    0L,
    TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](callbackConfig.completionQueueSize.value),
  )

  // Tracks admitted callbacks, including queued work, until failure or handler setup.
  //  A mutex keeps admission checks and updates atomic without CAS retry complexity.
  //  No network operations or authentication waits run under this registry lock.
  private val pendingCallbacksLock = new Mutex
  private val pendingCallbacksByPeer = mutable.Map.empty[SequencerId, Context.CancellableContext]

  // Sequential callback counter for logging.
  private val callbackIdCounter = new AtomicLong()

  override def interceptCall[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT],
  ): ServerCall.Listener[ReqT] = {
    implicit val traceContext: TraceContext = TraceContextGrpc.fromGrpcContext
    def reject(
        status: Status,
        peerDescription: String = "unknown peer",
    ): ServerCall.Listener[ReqT] = {
      logger.info(
        s"Rejecting incoming P2P call from $peerDescription: " +
          s"${status.getCode}: ${status.getDescription}"
      )
      call.close(status, new Metadata())
      new ServerCall.Listener[ReqT] {}
    }
    // The token authentication interceptor must run before this interceptor.
    //  Never call back an endpoint supplied by a member that has not been authenticated
    //  as a sequencer.
    //  The token authentication interceptor's `InterceptorListener` calls `Contexts.interceptCall`
    //  after validating the token; that invokes this interceptor synchronously with the
    //  authenticated context attached.
    //  The following identity lookup precedes our callback listener's asynchronous work.
    //  Capture the context below so callback setup and the eventual streaming handler preserve
    //  the authenticated identity.
    IdentityContextHelper.getCurrentStoredMember match {
      case Some(peer: SequencerId) =>
        Option(headers.get(P2PAddEndpointHeaderGrpcClientInterceptor.ENDPOINT_METADATA_KEY)) match {
          case None =>
            reject(Status.INVALID_ARGUMENT.withDescription("Missing P2P endpoint header"), s"$peer")
          case Some(endpoint) if requireTls && !endpoint.transportSecurity =>
            reject(
              Status.PERMISSION_DENIED.withDescription("P2P callbacks require TLS"),
              s"$peer advertising ${endpoint.id}",
            )
          case Some(endpoint) =>
            // Capture before the asynchronous callback, including an absent configuration. A
            //  removal and re-add during authentication must not give this call the new generation.
            val generation = getEndpointConfigurationGeneration(endpoint.id)
            // Parent context of the incoming stream: carries the authenticated identity and the
            //  client's cancellation/deadline. It remains in use after callback setup finishes.
            val streamContext = Context.current()
            // Reserve admission before submitting work so queued and running callbacks share the
            //  same per-peer and global limits. The deadline starts at admission, not execution.
            val admission =
              pendingCallbacksLock.exclusive {
                if (isClosing)
                  Left(Status.UNAVAILABLE.withDescription("P2P authentication is shutting down"))
                else if (pendingCallbacksByPeer.contains(peer))
                  Left(
                    Status.RESOURCE_EXHAUSTED.withDescription(
                      "A P2P callback is already pending for this peer"
                    )
                  )
                else if (pendingCallbacksByPeer.sizeIs >= callbackConfig.maxPendingCallbacks.value)
                  Left(Status.RESOURCE_EXHAUSTED.withDescription("Too many pending P2P callbacks"))
                else {
                  // Child context for the callback only. Parent cancellation propagates to this
                  //  child, but cancelling the child must not (and will not) cancel the established
                  //  parent stream.
                  val callbackContext = streamContext.withDeadlineAfter(
                    callbackConfig.timeout.underlying.toNanos,
                    TimeUnit.NANOSECONDS,
                    callbackDeadlineScheduler,
                  )
                  pendingCallbacksByPeer.put(peer, callbackContext).discard
                  Right(callbackContext)
                }
              }
            admission match {
              case Left(status) =>
                reject(
                  status,
                  s"$peer advertising ${endpoint.id} " +
                    s"(pending=${pendingCallbacksLock.exclusive(pendingCallbacksByPeer.size)}/${callbackConfig.maxPendingCallbacks.value})",
                )
              case Right(callbackContext) =>
                // Have the listener start the callback, then return it without waiting for
                //  completion. The listener handles cancellation itself.
                //  If onReady or onHalfClose arrives while the callback is pending,
                //  the listener remembers the notification and forwards it to the
                //  streaming handler's listener once the callback succeeds and the handler starts.
                val listener =
                  new CallbackAuthenticatingListener(
                    call,
                    headers,
                    next,
                    peer,
                    endpoint,
                    generation,
                    callbackContext,
                    streamContext,
                  )
                listener.startCallback()
                listener
            }
        }
      case Some(_) =>
        reject(
          Status.PERMISSION_DENIED.withDescription("P2P connections require a sequencer identity")
        )
      case None =>
        reject(
          Status.UNAUTHENTICATED.withDescription(
            "P2P connections require an authenticated sequencer"
          )
        )
    }
  }

  // Serializes callback completion, cancellation, and inbound events during the asynchronous
  //  handoff. Only a successful callback installs the real listener and starts receiver setup.
  //  callbackContext is the deadline-bound child used for outbound authentication RPCs;
  //  streamContext is the authenticated parent used for the incoming streaming handler.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private class CallbackAuthenticatingListener[ReqT, RespT](
      call: ServerCall[ReqT, RespT],
      headers: Metadata,
      next: ServerCallHandler[ReqT, RespT],
      peer: SequencerId,
      endpoint: P2PEndpoint,
      generation: Option[UUID],
      callbackContext: Context.CancellableContext,
      streamContext: Context,
  )(implicit traceContext: TraceContext)
      extends ServerCall.Listener[ReqT] {
    private val endpointId = endpoint.id
    private val callbackId = callbackIdCounter.incrementAndGet()
    private val callbackStartedAtNanos = System.nanoTime()
    private val callbackDescription = s"P2P callback $callbackId for peer $peer at $endpointId"

    private def elapsedMillis: Long =
      TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - callbackStartedAtNanos)

    private val callClosed = new AtomicBoolean(false)

    private val lock = new Mutex
    // Under lock, callbackSetupFinished means the callback failed or the streaming handler has
    //  started and its listener is stored in delegate to receive subsequent inbound events.
    //  It marks callback setup as finished, not the stream itself. Late results must not revive setup.
    private var delegate: Option[ServerCall.Listener[ReqT]] = None
    private var channel: Option[GrpcManagedChannel] = None
    private var callbackSetupFinished = false
    private var callbackPhase = "queued channel setup"
    private var requestStreamHalfCloseReceived = false
    private var responseStreamReadyNotificationReceived = false

    private def closeCall(status: Status, trailers: Metadata): Unit =
      if (callClosed.compareAndSet(false, true)) call.close(status, trailers)

    // Always called under lock, either after callback setup finishes or on failure.
    private def cleanup(): Unit = {
      // GrpcManagedChannel.close awaits termination. Cancellation must not park a server worker.
      channel.foreach(_.channel.shutdownNow().discard)
      channel = None
      pendingCallbacksLock.exclusive {
        if (pendingCallbacksByPeer.get(peer).contains(callbackContext))
          pendingCallbacksByPeer.remove(peer).discard
      }
    }

    private def fail(status: Status, diagnostic: Option[String] = None): Unit =
      // Closing doesn't need to be under lock but cancellation's cleanup does
      //  and this structure is simpler.
      lock.exclusive {
        if (!callbackSetupFinished) {
          callbackSetupFinished = true
          // Diagnostics can contain peer-supplied data; limit their size and remove control chars.
          val detail = diagnostic.fold("")(message =>
            s"; detail=${message.take(256).map(c => if (c.isControl) ' ' else c)}"
          )
          logger.info(
            s"$callbackDescription failed during $callbackPhase after ${elapsedMillis}ms: " +
              s"${status.getCode}: ${status.getDescription}; " +
              s"executor active=${callbackExecutor.getActiveCount}, queued=${callbackExecutor.getQueue
                  .size()}$detail"
          )
          try closeCall(status, new Metadata())
          finally {
            callbackContext.cancel(status.asRuntimeException()).discard
            cleanup()
          }
        }
      }

    private def failWithSanitizedStatus(status: Status, description: String): Unit =
      fail(
        Status.fromCode(status.getCode).withDescription(description),
        Option(status.getDescription),
      )

    private def failWithSanitizedException(error: Throwable, description: String): Unit = {
      val status = Status.fromThrowable(error)
      val diagnostic = Option(status.getDescription).orElse(Option(error.getMessage))
      fail(Status.fromCode(status.getCode).withDescription(description), diagnostic)
    }

    private[P2PAddAuthTokenHeaderGrpcServerInterceptor] def startCallback(): Unit = {
      // Add cancellation listener
      callbackContext.addListener(
        // Deadline expiry, client cancellation, and shutdown all close the callback channel and
        //  release admission. The terminal-state guard also handles late token results.
        _ =>
          fail(
            if (isClosing) Status.UNAVAILABLE.withDescription("P2P authentication is shutting down")
            else if (callbackContext.getDeadline.isExpired)
              Status.DEADLINE_EXCEEDED.withDescription("P2P callback deadline exceeded")
            else Status.CANCELLED.withDescription("P2P callback cancelled")
          ),
        // Run the cancellation listener inline on the notifying thread, without queueing on
        //  `callbackExecutor`, so cancellation cleanup does not depend on available callback
        //  workers.
        (command: Runnable) => command.run(),
      )
      try
        // Channel construction occupies a callback executor worker, not a P2P server worker.
        //  Building the channel does not wait for TCP/TLS connection establishment.
        //  The token fetch returns a future and `onComplete` only registers a continuation,
        //  so this task releases its worker while gRPC connects and waits for the peer's
        //  authentication responses. `callbackContext.run` executes synchronously on this worker,
        //  attaching the child context so authentication RPCs inherit its deadline
        //  and cancellation.
        callbackExecutor.execute(() =>
          callbackContext.run { () =>
            // Lifecycle logs stay off steady-state stream events and the successful interceptCall path.
            logger.info(
              s"$callbackDescription starting after ${elapsedMillis}ms with timeout ${callbackConfig.timeout.underlying}; " +
                s"executor active=${callbackExecutor.getActiveCount}, queued=${callbackExecutor.getQueue.size()}"
            )
            lock.exclusive {
              if (!callbackSetupFinished && !callbackContext.isCancelled) {
                callbackPhase = "channel setup"
                try {
                  createNettyClientChannelBuilder(
                    clientChannelBuilder,
                    endpoint.endpointConfig,
                  ) match {
                    case Left(error) =>
                      fail(
                        Status.INTERNAL.withDescription("Unable to create P2P callback channel"),
                        Some(error),
                      )
                    case Right(builder) =>
                      val managed = GrpcManagedChannel(
                        s"p2p-callback-$endpointId",
                        builder.build(),
                        new PureOnShutdownRunner(logger),
                        loggerFactory.getTracedLogger(getClass),
                      )
                      channel = Some(managed)
                      callbackPhase = "token fetch"
                      new ChannelTokenFetcher(
                        tokenProvider,
                        Endpoint(endpointId.address, endpointId.port),
                        managed,
                        // From PV38, require the callback verifier to match the authenticated peer
                        //  before signing. The handshake below PV38 ignores this value and
                        //  cannot prevent disclosure of a token issued by another sequencer.
                        expectedVerifierO = Some(peer),
                      ).apply.value.unwrap.onComplete {
                        case Success(UnlessShutdown.Outcome(Right(token))) =>
                          // Only PV38+ binds the callback verifier to the incoming peer. On older
                          //  versions callback success alone does not verify endpoint ownership.
                          completeCallback(endpoint, token)
                        case Success(UnlessShutdown.Outcome(Left(status))) =>
                          failWithSanitizedStatus(status, "P2P callback authentication failed")
                        case Success(UnlessShutdown.AbortedDueToShutdown) =>
                          fail(Status.UNAVAILABLE)
                        case Failure(error) =>
                          failWithSanitizedException(error, "P2P callback authentication failed")
                      }
                  }
                } catch {
                  case NonFatal(error) =>
                    failWithSanitizedException(error, "P2P callback setup failed")
                }
              }
            }
          }
        )
      catch {
        case _: RejectedExecutionException =>
          fail(Status.RESOURCE_EXHAUSTED.withDescription("P2P callback executor is full"))
      }
    }

    private def completeCallback(
        endpoint: P2PEndpoint,
        token: AuthenticationTokenWithExpiry,
    ): Unit = {
      lock.exclusive {
        if (!callbackSetupFinished) callbackPhase = "queued streaming handler setup"
      }
      try
        // Re-enter the bounded executor for handler setup and recheck cancellation: the callback
        //  may have expired while the token result or this task was queued.
        callbackExecutor.execute { () =>
          logger.info(
            s"$callbackDescription received authentication token; starting streaming handler setup after ${elapsedMillis}ms"
          )
          val setupResult =
            lock.exclusive {
              if (!callbackSetupFinished && !callbackContext.isCancelled) {
                callbackPhase = "streaming handler setup"
                val authenticatedCall = new SimpleForwardingServerCall[ReqT, RespT](call) {
                  override def close(status: Status, trailers: Metadata): Unit =
                    closeCall(status, trailers)

                  override def sendHeaders(responseHeaders: Metadata): Unit = {
                    SequencerClientTokenAuthentication
                      .authenticationMetadata(
                        synchronizerId,
                        member,
                        token.token,
                        into = responseHeaders,
                      )
                      .discard
                    super.sendHeaders(responseHeaders)
                  }
                }
                try {
                  // Only pass the advertised endpoint to routing when the callback verified its
                  //  verifier identity against the authenticated incoming peer.
                  //
                  // The generation prevents a late self-connection result from affecting
                  //  a replacement endpoint configuration. `Contexts.interceptCall` preserves
                  //  this context for later listener events as well.
                  //
                  // Use `streamContext`, not the deadline-bound `callbackContext`, so the
                  //  established stream remains active after callback cleanup. The handler may
                  //  immediately send response headers; `authenticatedCall` adds the fetched token.
                  val listener = Contexts.interceptCall(
                    streamContext
                      .withValue(
                        P2PAddAuthTokenHeaderGrpcServerInterceptor.peerEndpointContextKey,
                        Option.when(
                          MemberAuthentication
                            .requiresVerifier(member, synchronizerId.protocolVersion)
                        )(endpoint),
                      )
                      .withValue(
                        P2PAddAuthTokenHeaderGrpcServerInterceptor.endpointGenerationContextKey,
                        Some(generation),
                      ),
                    authenticatedCall,
                    headers,
                    next,
                  )
                  delegate = Some(listener)
                  callbackSetupFinished = true
                  // The streaming listener is now installed. Close the outbound authentication
                  //  channel, release the admission slot, and cancel the callback's deadline timer.
                  //  Cancelling this child context does not cancel the parent streamContext used
                  //  above.
                  cleanup()
                  callbackContext
                    .cancel(
                      Status.CANCELLED
                        .withDescription("P2P callback completed")
                        .asRuntimeException()
                    )
                    .discard
                  // These notifications can arrive before authentication; replay them after handoff.
                  if (responseStreamReadyNotificationReceived) listener.onReady()
                  if (requestStreamHalfCloseReceived) listener.onHalfClose()
                  Some(responseStreamReadyNotificationReceived -> requestStreamHalfCloseReceived)
                } catch {
                  case NonFatal(error) =>
                    failWithSanitizedException(error, "P2P streaming handler setup failed")
                    None
                }
              } else None
            }
          setupResult.foreach { case (readyReplayed, halfCloseReplayed) =>
            logger.info(
              s"$callbackDescription completed streaming handler setup after ${elapsedMillis}ms; " +
                s"replayed onReady=$readyReplayed, onHalfClose=$halfCloseReplayed"
            )
          }
        }
      catch {
        case _: RejectedExecutionException =>
          fail(Status.RESOURCE_EXHAUSTED.withDescription("P2P callback executor is full"))
      }
    }

    // No messages are requested until next.startCall installs the real listener.
    override def onMessage(message: ReqT): Unit =
      lock.exclusive {
        delegate match {
          case Some(listener) => listener.onMessage(message)
          case None =>
            fail(Status.INTERNAL.withDescription("P2P message received before authentication"))
        }
      }
    override def onHalfClose(): Unit =
      lock.exclusive {
        requestStreamHalfCloseReceived = true
        delegate.foreach(_.onHalfClose())
      }
    override def onReady(): Unit =
      lock.exclusive {
        responseStreamReadyNotificationReceived = true
        delegate.foreach(_.onReady())
      }
    override def onCancel(): Unit =
      lock.exclusive {
        delegate.fold(fail(Status.CANCELLED))(_.onCancel())
      }
    override def onComplete(): Unit =
      lock.exclusive {
        delegate.fold(fail(Status.CANCELLED))(_.onComplete())
      }
  }

  override def closeAsync(): Seq[AsyncOrSyncCloseable] = Seq(
    SyncCloseable(
      "pendingCallbacks.cancel()", {
        // Cancel outside the registry lock: cancellation listeners remove their own entries.
        val callbackContexts = pendingCallbacksLock.exclusive(pendingCallbacksByPeer.values.toList)
        logger.info(s"Cancelling ${callbackContexts.size} pending P2P callbacks during shutdown")(
          TraceContext.empty
        )
        callbackContexts.foreach(_.cancel(Status.UNAVAILABLE.asRuntimeException()).discard)
      },
    ),
    SyncCloseable("tokenProvider.close()", tokenProvider.close()),
    SyncCloseable(
      "callbackDeadlineScheduler.shutdown()",
      callbackDeadlineScheduler.shutdownNow().discard,
    ),
    SyncCloseable(
      "callbackExecutor.shutdown()",
      callbackExecutor.shutdown(),
    ),
  )
}

object P2PAddAuthTokenHeaderGrpcServerInterceptor {
  // Only verifier-bound callbacks expose the endpoint to connection state and routing.
  val peerEndpointContextKey: Context.Key[Option[P2PEndpoint]] =
    Context.keyWithDefault[Option[P2PEndpoint]]("bft-orderer-p2p-peer-endpoint", None)

  // Outer None means no snapshot was captured; Some(None) means the endpoint was not configured.
  val endpointGenerationContextKey: Context.Key[Option[Option[UUID]]] =
    Context.keyWithDefault[Option[Option[UUID]]]("bft-orderer-p2p-endpoint-generation", None)
}
