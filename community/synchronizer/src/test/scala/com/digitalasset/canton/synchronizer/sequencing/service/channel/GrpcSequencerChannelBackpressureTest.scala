// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.logging.SuppressingLogger.LogEntryOptionality
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencing.channel
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelMetadata,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencing.authentication.MemberAuthenticationStore
import com.digitalasset.canton.synchronizer.sequencing.service.AuthenticationCheck
import com.digitalasset.canton.synchronizer.sequencing.service.channel.GrpcSequencerChannelBackpressureTest.Transport
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.ParticipantId
import com.digitalasset.canton.tracing.SerializableTraceContext
import com.digitalasset.canton.util.{ResourceUtil, SingleUseCell}
import com.digitalasset.canton.{BaseTest, HasExecutionContext, config, time}
import com.google.protobuf.ByteString
import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import io.grpc.netty.shaded.io.grpc.netty.{NettyChannelBuilder, NettyServerBuilder}
import io.grpc.stub.{
  ClientCallStreamObserver,
  ClientResponseObserver,
  MetadataUtils,
  StreamObserver,
}
import io.grpc.{
  ClientInterceptors,
  ForwardingServerCall,
  ForwardingServerCallListener,
  ManagedChannel,
  Metadata,
  Server,
  ServerCall,
  ServerCallHandler,
  ServerInterceptor,
  ServerInterceptors,
  Status,
}
import org.scalatest.Assertion
import org.scalatest.wordspec.AnyWordSpec

import java.net.InetSocketAddress
import java.nio.ByteBuffer
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, TimeUnit}
import scala.concurrent.Promise
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Objective: Verify the backpressure and manual gRPC flow control of the sequencer channel service
  * over a real gRPC transport:
  *   - the sequencer requests inbound messages one at a time (`request(1)`), never more than one
  *     outstanding, and only once the recipient's response stream is ready;
  *   - a recipient that does not read stops the sequencer from requesting messages from the sender;
  *   - a sender ignoring flow control (flooding the channel) cannot make the sequencer accept more
  *     messages than it requested;
  *   - once the recipient drains, all messages are forwarded in order without loss, other channels
  *     are not affected and the channel resources are released.
  *
  * Setup:
  *   - A real [[GrpcSequencerChannelService]] (authentication disabled) behind a gRPC server.
  *   - A [[DemandRecorder]] server interceptor that counts per call the demand issued by the
  *     sequencer (`request(n)`), the messages delivered to the sequencer and the messages sent by
  *     the sequencer, and checks the flow control invariants at the time of every event.
  *   - Raw gRPC clients ([[RawChannelMember]]) with manual client-side flow control, which may
  *     flood the channel ignoring `isReady`.
  *   - Every scenario runs over the in-process transport, where readiness exactly reflects the
  *     outstanding demand (exact count assertions), and over Netty HTTP/2 on localhost, where
  *     readiness also depends on transport buffers (upper-bound assertions only).
  */
abstract class GrpcSequencerChannelBackpressureTest(transport: Transport)
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext {
  import GrpcSequencerChannelBackpressureTest.*

  private val p1 = ParticipantId("p1")
  private val p2 = ParticipantId("p2")
  private val p3 = ParticipantId("p3")
  private val p4 = ParticipantId("p4")
  private val channelId1 = SequencerChannelId.tryCreate("channel-1")
  private val channelId2 = SequencerChannelId.tryCreate("channel-2")

  /** Payload demand that a stalled recipient grants beyond the "connected" notification */
  private val recipientPayloadDemand = 5

  /** A raw sequencer channel member using manual client-side flow control.
    *
    * @param initialDemand
    *   number of responses requested upfront, including the "connected to all endpoints"
    *   notification (sent once the channel becomes active)
    */
  private final class RawChannelMember(
      val member: ParticipantId,
      grpcChannel: ManagedChannel,
      initialDemand: Int,
      val callName: String,
  ) {
    private val responses = new ConcurrentLinkedQueue[v30.ConnectToSequencerChannelResponse]()
    private val closedP = Promise[Option[Throwable]]()
    private val clientRequestedRef = new AtomicLong(initialDemand.toLong)
    private val requestStream =
      new SingleUseCell[ClientCallStreamObserver[v30.ConnectToSequencerChannelRequest]]

    private val responseObserver =
      new ClientResponseObserver[
        v30.ConnectToSequencerChannelRequest,
        v30.ConnectToSequencerChannelResponse,
      ] {
        override def beforeStart(
            stream: ClientCallStreamObserver[v30.ConnectToSequencerChannelRequest]
        ): Unit = {
          stream.disableAutoRequestWithInitial(initialDemand)
          requestStream.putIfAbsent(stream).discard
        }

        override def onNext(value: v30.ConnectToSequencerChannelResponse): Unit =
          responses.add(value).discard

        override def onError(t: Throwable): Unit = {
          logger.debug(s"RawChannelMember($member) received an error ${t.getMessage}")
          closedP.trySuccess(Some(t)).discard
        }

        override def onCompleted(): Unit = {
          logger.debug(s"RawChannelMember($member) received stream completion")
          closedP.trySuccess(None).discard
        }
      }

    private val requestObserver: StreamObserver[v30.ConnectToSequencerChannelRequest] = {
      val headers = new Metadata()
      headers.put(MemberHeader, callName)
      v30.SequencerChannelServiceGrpc
        .stub(
          ClientInterceptors.intercept(
            grpcChannel,
            MetadataUtils.newAttachHeadersInterceptor(headers),
          )
        )
        .connectToSequencerChannel(responseObserver)
    }

    private def send(request: v30.ConnectToSequencerChannelRequest.Request): Unit =
      requestObserver.onNext(
        v30.ConnectToSequencerChannelRequest(
          request,
          Some(SerializableTraceContext(traceContext).toProtoV30),
        )
      )

    def connect(channelId: SequencerChannelId, peer: ParticipantId): Unit =
      send(
        // initializes or joins existing channel
        channel.ConnectToSequencerChannelRequest
          .Metadata(SequencerChannelMetadata(channelId, member, peer, testedProtocolVersion))
          .toProtoV30
      )

    /** Sends the given payloads, ignoring `isReady`. */
    def flood(payloads: Iterable[ByteString]): Unit =
      payloads.foreach(payload =>
        send(v30.ConnectToSequencerChannelRequest.Request.Payload(payload))
      )

    /** Grants the sequencer demand for `n` more responses. */
    def request(n: Int): Unit = {
      clientRequestedRef.addAndGet(n.toLong).discard
      requestStream.get.foreach(_.request(n))
    }

    /** Total demand granted by this client, including the "connected" notification. */
    def clientRequested: Long = clientRequestedRef.get()

    /** Whether the sequencer currently accepts more requests from this member. */
    def isSenderReady: Boolean = requestStream.get.exists(_.isReady)

    def complete(): Unit = requestObserver.onCompleted()

    def cancel(): Unit =
      requestStream.get.foreach(
        _.cancel("test cancels the channel", new RuntimeException("test cancellation"))
      )

    def connectedNotified: Boolean =
      responses.asScala.exists(_.response.isConnected)

    def receivedPayloadIndices: Seq[Int] =
      responses.asScala.toSeq.map(_.response).collect {
        case v30.ConnectToSequencerChannelResponse.Response.Payload(payload) => indexOf(payload)
      }

    /** `None` while open, `Some(None)` on completion, `Some(Some(error))` on error */
    def closeOutcome: Option[Option[Throwable]] =
      closedP.future.value.flatMap(_.toOption)
  }

  private final class Env extends AutoCloseable {
    val maxActiveChannels: PositiveInt = PositiveInt.four

    private val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory = loggerFactory)
    // Keep the test from hanging for long if closing fails
    private val timeouts =
      ProcessingTimeout().copy(network = config.NonNegativeDuration.ofSeconds(5))

    val authenticationStore = new MemberAuthenticationStore(PositiveInt.MaxValue, loggerFactory)

    val pool = new GrpcSequencerChannelPool(
      clock,
      authenticationStore,
      testedProtocolVersion,
      timeouts,
      maxActiveChannels,
      PositiveInt.MaxValue,
      // TTL and metadata timeouts must never fire (the SimClock is never advanced anyway)
      time.PositiveFiniteDuration.tryOfMinutes(10),
      time.PositiveFiniteDuration.tryOfMinutes(2),
      SequencerMetrics.noop(getClass.getSimpleName).sequencerChannels,
      loggerFactory,
    )

    private val service = new GrpcSequencerChannelService(
      AuthenticationCheck.Disabled,
      pool,
      timeouts,
      loggerFactory,
    )
    service.setMaxRequestSize(DynamicSynchronizerParameters.defaultMaxRequestSize.value)

    val recorder = new DemandRecorder

    private val serviceDefinition = ServerInterceptors.intercept(
      v30.SequencerChannelServiceGrpc.bindService(service, parallelExecutionContext),
      new GrpcSequencerChannelCallEnd.Interceptor,
      recorder,
    )

    private val inProcessName = InProcessServerBuilder.generateName()

    private val server: Server = transport match {
      case Transport.InProcess =>
        InProcessServerBuilder
          .forName(inProcessName)
          .executor(parallelExecutionContext)
          .addService(serviceDefinition)
          .build()
          .start()
      case Transport.Netty | Transport.NettySmallPayloads =>
        // Default Netty flow control window and default dynamic synchronizer max inbound
        // message size (10MB) on purpose
        NettyServerBuilder
          .forAddress(new InetSocketAddress("localhost", 0))
          .maxInboundMessageSize(DynamicSynchronizerParameters.defaultMaxRequestSize.unwrap)
          .executor(parallelExecutionContext)
          .addService(serviceDefinition)
          .build()
          .start()
    }

    private val grpcChannel: ManagedChannel = transport match {
      case Transport.InProcess => InProcessChannelBuilder.forName(inProcessName).build()
      case Transport.Netty | Transport.NettySmallPayloads =>
        NettyChannelBuilder.forAddress("localhost", server.getPort).usePlaintext().build()
    }

    def stats(member: ParticipantId): CallStats = statsOf(member.toProtoPrimitive)

    def statsOf(callName: String): CallStats =
      recorder
        .stats(callName)
        .getOrElse(fail(s"No call $callName has reached the sequencer"))

    def connect(
        channelId: SequencerChannelId,
        self: ParticipantId,
        peer: ParticipantId,
        initialDemand: Int,
        callName: Option[String] = None,
    ): RawChannelMember = {
      val name = callName.getOrElse(self.toProtoPrimitive)
      val member = new RawChannelMember(self, grpcChannel, initialDemand, name)
      member.connect(channelId, peer)
      // Wait until the sequencer has processed the metadata
      eventually() {
        statsOf(name).delivered.get() shouldBe 1L
      }
      member
    }

    /** Connects `first`, then `second`, and waits until both are notified about the connection. */
    def openChannel(
        channelId: SequencerChannelId,
        first: ParticipantId,
        second: ParticipantId,
        firstInitialDemand: Int,
        secondInitialDemand: Int,
    ): (RawChannelMember, RawChannelMember) = {
      val a = connect(channelId, first, second, firstInitialDemand)
      val b = connect(channelId, second, first, secondInitialDemand)
      eventually() {
        a.connectedNotified shouldBe true
        b.connectedNotified shouldBe true
      }
      (a, b)
    }

    def assertChannelsReleased(): Unit =
      eventually() {
        pool.numOfPendingConnections shouldBe 0
        pool.numOfWaitingChannels shouldBe 0
        pool.numOfActiveChannels shouldBe 0
        pool.numOfAvailableSlots shouldBe 2L * maxActiveChannels.value.toLong
      }

    def shutdownClient(): Unit = {
      grpcChannel.shutdownNow().discard
      grpcChannel.awaitTermination(5, TimeUnit.SECONDS).discard
    }

    override def close(): Unit = {
      shutdownClient()
      server.shutdownNow().discard
      server.awaitTermination(5, TimeUnit.SECONDS).discard
      service.close()
    }
  }

  private def withEnv[A](test: Env => A): A =
    ResourceUtil.withResource(new Env) { env =>
      val result =
        try test(env)
        catch {
          case NonFatal(e) =>
            env.recorder.violations.foreach(v => e.addSuppressed(new AssertionError(v)))
            throw e
        }
      env.recorder.violations shouldBe empty
      result
    }

  private def awaitCompletedSuccessfully(env: Env, members: RawChannelMember*): Unit =
    members.foreach { member =>
      clue(
        s"${member.member}: client sees ${member.closeOutcome}, " +
          s"server ${env.recorder.stats(member.member.toProtoPrimitive)}, " +
          s"received ${member.receivedPayloadIndices.size} payloads"
      ) {
        eventually() {
          member.closeOutcome shouldBe Some(None)
        }
      }
    }

  /** Lets the recipient read everything the sender sent, then completes the sender's stream and
    * waits for the channel to be closed and released.
    */
  private def drainAndClose(
      env: Env,
      sender: RawChannelMember,
      recipient: RawChannelMember,
      expectedPayloads: Int,
  ): Unit = {
    recipient.request(expectedPayloads)
    eventually() {
      recipient.receivedPayloadIndices shouldBe (0 until expectedPayloads)
    }
    // The half-close is delivered only after all the sender's messages have been consumed
    sender.complete()
    awaitCompletedSuccessfully(env, sender, recipient)
    env.assertChannelsReleased()
  }

  /** Asserts that the sequencer stopped accepting messages from the `sender`, because the
    * `recipient` only granted demand for `recipientPayloadDemand` payloads.
    */
  private def assertSenderStalled(
      env: Env,
      sender: RawChannelMember,
      recipient: RawChannelMember,
      floodSize: Int,
  ): Unit = {
    val senderStats = env.stats(sender.member)
    val recipientStats = env.stats(recipient.member)

    if (transport.exactCounts) {
      // metadata + one request per payload the recipient asked for
      val expected = 1L + recipientPayloadDemand
      senderStats.requested.get() shouldBe expected
      senderStats.delivered.get() shouldBe expected
      // "connected" notification + forwarded payloads
      recipientStats.sent.get() shouldBe expected
      sender.isSenderReady shouldBe false
      // Guard: nothing changes as long as the recipient does not grant more demand
      always(durationOfSuccess = 500.millis) {
        senderStats.requested.get() shouldBe expected
        senderStats.delivered.get() shouldBe expected
      }
    } else {
      // The sequencer forwards to the recipient as long as the recipient's response stream is
      // ready, i.e. until the transport buffers towards the recipient fill up. Afterwards it stops
      // requesting from the sender, so the sender's HTTP/2 window gets exhausted.
      eventually() {
        sender.isSenderReady shouldBe false
      }
      always(durationOfSuccess = 1.second) {
        // read delivered before sent, as both only grow
        val delivered = senderStats.delivered.get()
        val sent = recipientStats.sent.get()
        // Every accepted payload is forwarded right away; at most one is being forwarded
        delivered should be <= sent + 1
        // Coarse bound with a large margin: the transport buffers only a few MiB, the flood is
        // an order of magnitude larger. The sequencer must not have accepted the flood.
        delivered should be < 1L + floodSize / 2
      }
      logger.info(
        s"Sequencer stalled the sender after accepting ${senderStats.delivered.get() - 1} of " +
          s"$floodSize payloads; the recipient read ${recipient.receivedPayloadIndices.size}"
      )
    }
  }

  /** Opens a channel whose sender sends one payload larger than the HTTP/2 window that the
    * recipient never reads, and closes the channel by completing the sender's call. Both calls are
    * made by the same member, as different members would only add names.
    *
    * @param i
    *   the number of this channel: the pool's other slots are held by the i - 1 recipients before
    * @return
    *   the recipient, whose call the sequencer has completed
    */
  private def openChannelWithUnreadPayload(env: Env, i: Int): RawChannelMember = {
    import env.*
    val member = ParticipantId(s"unread-$i")
    val channelId = SequencerChannelId.tryCreate(s"unread-$i")
    val sender = connect(channelId, member, member, 1, Some(s"${member.toProtoPrimitive}-sender"))
    val recipient =
      connect(channelId, member, member, 1, Some(s"${member.toProtoPrimitive}-recipient"))
    eventually() {
      sender.connectedNotified shouldBe true
      recipient.connectedNotified shouldBe true
    }
    sender.flood(Seq(payload(i, UnreadPayloadSize)))
    // "connected" notification + the payload
    eventually()(statsOf(recipient.callName).sent.get() shouldBe 2L)
    sender.complete()
    eventually()(statsOf(recipient.callName).closedWith.get() shouldBe Some(Status.Code.OK))
    // The sender's call ends, and returns its slot, only once its client has read the completion
    eventually()(pool.numOfAvailableSlots shouldBe 2L * maxActiveChannels.value - i)
    recipient
  }

  /** The sequencer has completed the call, but gRPC has not ended it: the completion waits behind
    * the payload that the recipient has not read.
    */
  private def assertCallClosedButNotEnded(env: Env, recipient: RawChannelMember): Assertion = {
    val stats = env.statsOf(recipient.callName)
    clue(stats.toString) {
      stats.closedWith.get() shouldBe Some(Status.Code.OK)
      stats.completed.get() shouldBe false
      stats.cancelled.get() shouldBe false
      recipient.closeOutcome shouldBe None
    }
  }

  private def isHandlerWarning(message: String): LogEntry => Assertion = entry => {
    entry.loggerName should include("GrpcSequencerChannelMemberMessageHandler")
    entry.warningMessage should include(message)
  }

  s"GrpcSequencerChannelService backpressure over ${transport.name} transport" should {

    val floodSize = transport.floodSize
    def payloads(range: Range): Seq[ByteString] = range.map(payload(_, transport.payloadSize))

    "request inbound messages one at a time and only once both members are connected" in withEnv {
      env =>
        import env.*

        val a = connect(channelId1, p1, p2, initialDemand = 1)
        a.flood(payloads(0 until 10))

        clue("No demand for payloads before the recipient connects") {
          always(durationOfSuccess = 500.millis) {
            stats(p1).requested.get() shouldBe 1L
            stats(p1).delivered.get() shouldBe 1L
          }
          if (transport.exactCounts) a.isSenderReady shouldBe false
        }

        val b = connect(channelId1, p2, p1, initialDemand = 1 + 10)

        clue("Payloads are forwarded once the recipient connects") {
          eventually() {
            b.receivedPayloadIndices shouldBe (0 until 10)
          }
          if (transport.exactCounts) stats(p1).requested.get() shouldBe 1L + 10L
          else stats(p1).requested.get() should be <= 1L + 10L + 1L
        }

        a.complete()
        awaitCompletedSuccessfully(env, a, b)
        assertChannelsReleased()
    }

    "stop requesting from the sender while the recipient is not reading" in withEnv { env =>
      import env.*

      val (a, b) = openChannel(
        channelId1,
        p1,
        p2,
        firstInitialDemand = 1,
        secondInitialDemand = 1 + recipientPayloadDemand,
      )
      a.flood(payloads(0 until floodSize))

      eventually() {
        b.receivedPayloadIndices shouldBe (0 until recipientPayloadDemand)
      }
      assertSenderStalled(env, a, b, floodSize)

      drainAndClose(env, a, b, floodSize)
    }

    "resume requesting when the recipient drains and forward all flooded messages in order" in withEnv {
      env =>
        import env.*

        val (a, b) = openChannel(
          channelId1,
          p1,
          p2,
          firstInitialDemand = 1,
          secondInitialDemand = 1 + recipientPayloadDemand,
        )
        a.flood(payloads(0 until floodSize))
        eventually() {
          b.receivedPayloadIndices shouldBe (0 until recipientPayloadDemand)
        }

        val batchSize = 100
        (recipientPayloadDemand until floodSize by batchSize).foreach { from =>
          val n = math.min(batchSize, floodSize - from)
          b.request(n)
          eventually() {
            b.receivedPayloadIndices.size shouldBe from + n
          }
          if (transport.exactCounts) {
            // metadata + at most one request per payload demanded by the recipient
            stats(p1).requested.get() should be <= b.clientRequested
          }
        }

        b.receivedPayloadIndices shouldBe (0 until floodSize)
        if (transport.exactCounts) stats(p1).requested.get() shouldBe 1L + floodSize

        // The sender's completion does not overtake the backpressured payloads
        a.complete()
        awaitCompletedSuccessfully(env, a, b)
        b.receivedPayloadIndices shouldBe (0 until floodSize)
        assertChannelsReleased()
    }

    "not let a backpressured channel affect other channels" in withEnv { env =>
      import env.*

      val (a, b) = openChannel(
        channelId1,
        p1,
        p2,
        firstInitialDemand = 1,
        secondInitialDemand = 1 + recipientPayloadDemand,
      )
      a.flood(payloads(0 until floodSize))
      eventually() {
        b.receivedPayloadIndices shouldBe (0 until recipientPayloadDemand)
      }
      assertSenderStalled(env, a, b, floodSize)

      clue("Another channel exchanges messages while the first one is stalled") {
        val (c, d) = openChannel(
          channelId2,
          p3,
          p4,
          firstInitialDemand = 1,
          secondInitialDemand = Int.MaxValue,
        )
        val otherChannelPayloads = 200
        c.flood(payloads(0 until otherChannelPayloads))
        eventually() {
          d.receivedPayloadIndices shouldBe (0 until otherChannelPayloads)
        }
        c.complete()
        awaitCompletedSuccessfully(env, c, d)
      }

      clue("The first channel is still stalled") {
        if (transport.exactCounts)
          stats(p1).requested.get() shouldBe 1L + recipientPayloadDemand
        else stats(p1).delivered.get() should be < 1L + floodSize / 2
        b.receivedPayloadIndices shouldBe (0 until recipientPayloadDemand)
      }

      drainAndClose(env, a, b, floodSize)
    }

    "flood in both directions without deadlock" in withEnv { env =>
      import env.*

      // "connected" notification + 1 payload each
      val (a, b) =
        openChannel(channelId1, p1, p2, firstInitialDemand = 2, secondInitialDemand = 2)
      a.flood(payloads(0 until floodSize))
      b.flood(payloads(0 until floodSize))

      eventually() {
        a.receivedPayloadIndices shouldBe Seq(0)
        b.receivedPayloadIndices shouldBe Seq(0)
      }
      if (transport.exactCounts) {
        // metadata + one payload each
        stats(p1).requested.get() shouldBe 2L
        stats(p2).requested.get() shouldBe 2L
      }

      a.request(floodSize)
      b.request(floodSize)
      eventually() {
        a.receivedPayloadIndices shouldBe (0 until floodSize)
        b.receivedPayloadIndices shouldBe (0 until floodSize)
      }

      a.complete()
      awaitCompletedSuccessfully(env, a, b)
      assertChannelsReleased()
    }

    "release the channel and stop requesting when the recipient cancels during a flood" in withEnv {
      env =>
        import env.*

        val (a, b) = openChannel(
          channelId1,
          p1,
          p2,
          firstInitialDemand = 1,
          secondInitialDemand = 1 + recipientPayloadDemand,
        )
        a.flood(payloads(0 until floodSize))
        eventually() {
          b.receivedPayloadIndices shouldBe (0 until recipientPayloadDemand)
        }

        loggerFactory.assertLogsUnorderedOptional(
          {
            b.cancel()
            eventually() {
              a.closeOutcome.flatten.map(Status.fromThrowable(_).getCode) shouldBe Some(
                Status.Code.CANCELLED
              )
              b.closeOutcome.flatten should not be empty
            }
            assertChannelsReleased()
          },
          // The recipient's handler observes the cancellation and propagates it to the sender
          (LogEntryOptionality.Required, isHandlerWarning("Member message handler received error")),
          (LogEntryOptionality.Required, isHandlerWarning("has terminated connection")),
          // Depending on the transport, closing the sender's call with an error **may additionally**
          // be (hence the Optional) reported to the sequencer as a cancellation of the sender's call,
          // propagated back.
          (LogEntryOptionality.Optional, isHandlerWarning("Member message handler received error")),
          (LogEntryOptionality.Optional, isHandlerWarning("has terminated connection")),
        )

        val requestedAfterCancellation = stats(p1).requested.get()
        always(durationOfSuccess = 500.millis) {
          stats(p1).requested.get() shouldBe requestedAfterCancellation
        }
    }

    // Only a real transport buffers responses that the client has not read
    if (transport == Transport.Netty)
      "hold the slots of recipients that do not read until gRPC has ended their calls" in withEnv {
        env =>
          import env.*

          // Each channel leaves its recipient's call and slot behind, and needs two free slots
          val unread =
            (1 until 2 * maxActiveChannels.value).map(openChannelWithUnreadPayload(env, _))

          unread.foreach(assertCallClosedButNotEnded(env, _))
          eventually()(pool.numOfAvailableSlots shouldBe 1L)

          // Losing the connection ends the calls and returns their slots
          loggerFactory.suppressWarningsAndErrors {
            shutdownClient()
            assertChannelsReleased()
          }
      }
  }

}

object GrpcSequencerChannelBackpressureTest {

  /** Larger than the HTTP/2 windows (1 MiB by default, auto-tuned up to 8 MiB at most) and below
    * the default max inbound message size (10 MiB)
    */
  private val UnreadPayloadSize: Int = 9 * 1024 * 1024

  private val MemberHeader: Metadata.Key[String] =
    Metadata.Key.of("x-test-member", Metadata.ASCII_STRING_MARSHALLER)

  sealed trait Transport extends Product with Serializable {

    def name: String

    /** Whether readiness exactly reflects outstanding demand, allowing exact count assertions */
    def exactCounts: Boolean
    def payloadSize: Int
    def floodSize: Int
  }

  object Transport {

    /** In-process transport: a server response stream is ready iff the client has outstanding
      * demand, and a client request stream is ready iff the server has outstanding demand.
      */
    case object InProcess extends Transport {
      override val name: String = "In-Process"
      override val exactCounts: Boolean = true
      override val payloadSize: Int = 1024
      override val floodSize: Int = 2000
    }

    /** Netty HTTP/2: readiness also depends on transport buffers and flow control windows. The
      * flood (32 MiB) is far beyond the HTTP/2 stream windows (1 MiB by default, auto-tuned up to 8
      * MiB at most) and the onReady threshold (32 KiB); each payload stays below the default
      * dynamic synchronizer max inbound message size (10 MiB).
      */
    case object Netty extends Transport {
      override val name: String = "Netty HTTP/2"
      override val exactCounts: Boolean = false
      override val payloadSize: Int = 32 * 1024
      override val floodSize: Int = 1000
    }

    /** Netty HTTP/2 with payloads far below the onReady threshold (32 KiB).
      *
      * Forwarding one small payload never fills the recipient's send queue up to the threshold, so
      * the recipient's response stream stays ready and `onReady` does not fire after each forwarded
      * message. Unlike [[Netty]], whose payloads cross the threshold with every message, this
      * variant therefore only passes if the sequencer requests the next message from the sender
      * right after forwarding one (while the recipient stays ready), not only from the `onReady`
      * handler.
      *
      * The flood (~40 MiB) stays far beyond the HTTP/2 stream windows (1 MiB by default, auto-tuned
      * up to 8 MiB at most), so the stall bound `delivered < 1 + floodSize / 2` (~20k payloads)
      * still leaves a large margin over the ~8k payloads the transport can buffer.
      */
    case object NettySmallPayloads extends Transport {
      override val name: String = "Netty HTTP/2 (small payloads)"
      override val exactCounts: Boolean = false
      override val payloadSize: Int = 1024
      override val floodSize: Int = 40000
    }
  }

  /** Payload starting with its 4-byte big-endian index, padded with deterministic filler. */
  def payload(index: Int, size: Int): ByteString = {
    val bytes = Array.tabulate[Byte](size)(i => (index + i).toByte)
    ByteBuffer.wrap(bytes).putInt(0, index).discard
    ByteString.copyFrom(bytes)
  }

  def indexOf(payload: ByteString): Int = payload.substring(0, 4).asReadOnlyByteBuffer().getInt

  /** Flow control counters of one server call, as observed by the [[DemandRecorder]]. */
  final class CallStats(member: String) {

    /** Total demand issued by the sequencer via `ServerCall.request` */
    val requested = new AtomicLong(0)

    /** Messages delivered by gRPC to the sequencer */
    val delivered = new AtomicLong(0)

    /** Messages sent by the sequencer to the member */
    val sent = new AtomicLong(0)

    val violations = new ConcurrentLinkedQueue[String]()

    /** Set when gRPC delivered the member's half-close to the sequencer */
    val halfClosed = new AtomicBoolean(false)

    /** Status with which the sequencer closed the call, if it has */
    val closedWith = new AtomicReference[Option[Status.Code]](None)

    /** Set when gRPC reports the call cancelled (e.g. client cancel, RST_STREAM, transport loss) */
    val cancelled = new AtomicBoolean(false)

    /** Set when gRPC reports the call complete: the transport has sent the trailers */
    val completed = new AtomicBoolean(false)

    override def toString: String =
      s"$member: requested=${requested.get}, delivered=${delivered.get}, sent=${sent.get}, " +
        s"halfClosed=${halfClosed.get}, closedWith=${closedWith.get}, cancelled=${cancelled.get}, " +
        s"completed=${completed.get}"

    private[GrpcSequencerChannelBackpressureTest] def onRequest(numMessages: Int): Unit = {
      if (numMessages != 1)
        violations.add(s"$member: request($numMessages) instead of request(1)").discard
      val requestedNow = requested.addAndGet(numMessages.toLong)
      // delivered only grows, so reading it afterwards can only under-report the outstanding demand
      val deliveredNow = delivered.get()
      if (requestedNow - deliveredNow > 1)
        violations
          .add(
            s"$member: more than one outstanding request " +
              s"($requestedNow requested, $deliveredNow delivered)"
          )
          .discard
    }

    private[GrpcSequencerChannelBackpressureTest] def onMessage(): Unit = {
      val deliveredNow = delivered.incrementAndGet()
      val requestedNow = requested.get()
      if (deliveredNow > requestedNow)
        violations
          .add(
            s"$member: message delivered without demand " +
              s"($requestedNow requested, $deliveredNow delivered)"
          )
          .discard
    }

    private[GrpcSequencerChannelBackpressureTest] def onSend(): Unit =
      sent.incrementAndGet().discard
  }

  /** Server interceptor observing the sequencer's flow control per call. The call is identified by
    * the [[MemberHeader]] set by the test client.
    *
    * Counters are updated before delegating, so that `requested` is incremented before the
    * transport can deliver the requested message, and `delivered` is incremented before the
    * sequencer's handler (and thus `GrpcSequencerChannelFlowControl.messageReceived`) sees it.
    */
  final class DemandRecorder extends ServerInterceptor {
    private val callStats = new ConcurrentHashMap[String, CallStats]()
    private val duplicateCalls = new ConcurrentLinkedQueue[String]()

    override def interceptCall[ReqT, RespT](
        call: ServerCall[ReqT, RespT],
        headers: Metadata,
        next: ServerCallHandler[ReqT, RespT],
    ): ServerCall.Listener[ReqT] = {
      val member = Option(headers.get(MemberHeader)).getOrElse("unknown")
      val stats = new CallStats(member)
      Option(callStats.putIfAbsent(member, stats)).foreach(_ => duplicateCalls.add(member).discard)

      val recordingCall = new ForwardingServerCall.SimpleForwardingServerCall[ReqT, RespT](call) {
        override def request(numMessages: Int): Unit = {
          stats.onRequest(numMessages)
          super.request(numMessages)
        }

        override def sendMessage(message: RespT): Unit = {
          stats.onSend()
          super.sendMessage(message)
        }

        override def close(status: Status, trailers: Metadata): Unit = {
          stats.closedWith.set(Some(status.getCode));
          super.close(status, trailers)
        }
      }

      new ForwardingServerCallListener.SimpleForwardingServerCallListener[ReqT](
        next.startCall(recordingCall, headers)
      ) {
        override def onMessage(message: ReqT): Unit = {
          stats.onMessage()
          super.onMessage(message)
        }

        override def onHalfClose(): Unit = {
          stats.halfClosed.set(true)
          super.onHalfClose()
        }

        override def onCancel(): Unit = {
          stats.cancelled.set(true)
          super.onCancel()
        }

        override def onComplete(): Unit = {
          stats.completed.set(true)
          super.onComplete()
        }
      }
    }

    /** The stats of the member's call, if the call has reached the server. */
    def stats(member: String): Option[CallStats] = Option(callStats.get(member))

    /** All flow control invariant violations recorded so far. */
    def violations: Seq[String] =
      duplicateCalls.asScala.toSeq.map(member => s"$member: more than one call") ++
        callStats.values().asScala.toSeq.flatMap(_.violations.asScala)
  }
}

final class GrpcSequencerChannelBackpressureTestNetty
    extends GrpcSequencerChannelBackpressureTest(Transport.Netty)

final class GrpcSequencerChannelBackpressureTestNettySmallPayloads
    extends GrpcSequencerChannelBackpressureTest(Transport.NettySmallPayloads)

final class GrpcSequencerChannelBackpressureTestInProcess
    extends GrpcSequencerChannelBackpressureTest(Transport.InProcess)
