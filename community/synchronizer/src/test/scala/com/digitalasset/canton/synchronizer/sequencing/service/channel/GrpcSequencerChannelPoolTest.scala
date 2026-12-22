// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{MetricName, MetricsContext}
import com.digitalasset.canton.concurrent.Threading
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.config.{PositiveFiniteDuration, ProcessingTimeout}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.{PromiseUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencer.api.v30.{
  ConnectToSequencerChannelRequest,
  ConnectToSequencerChannelResponse,
}
import com.digitalasset.canton.sequencing.authentication.AuthenticationToken
import com.digitalasset.canton.sequencing.channel
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelMetadata,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerChannelMetrics
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationStore,
  StoredAuthenticationToken,
}
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.{
  MemberChannelsExhausted,
  PermissionDenied,
  PoolCapacityExhausted,
  PoolClosed,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.{Member, ParticipantId}
import com.digitalasset.canton.tracing.SerializableTraceContext
import com.digitalasset.canton.util.ResourceUtil
import com.digitalasset.canton.{BaseTest, HasExecutionContext, config, time}
import com.google.protobuf.ByteString
import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}
import io.grpc.{Status, StatusRuntimeException}
import org.mockito.captor.ArgCaptor
import org.mockito.invocation.InvocationOnMock
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.DurationConverters.*

final class GrpcSequencerChannelPoolTest
    extends AnyWordSpec
    with BaseTest
    with HasExecutionContext {

  private class Env(
      maxActiveChannels: PositiveInt = PositiveInt.MaxValue,
      channelTtl: time.PositiveFiniteDuration,
      maxMetadataWaitingTime: time.PositiveFiniteDuration,
      maxActiveChannelsPerMember: PositiveInt,
  ) extends AutoCloseable {

    val protocolVersion = testedProtocolVersion

    val member1 = ParticipantId("member-1")
    val member2 = ParticipantId("member-2")
    val member3 = ParticipantId("member-3")
    val channelId1 = SequencerChannelId.tryCreate("channel-1")
    val channelId2 = SequencerChannelId.tryCreate("channel-2")
    val channelId3 = SequencerChannelId.tryCreate("channel-3")

    val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory = loggerFactory)
    val crypto = new SymbolicPureCrypto
    val authenticationStore =
      spy(new MemberAuthenticationStore(PositiveInt.MaxValue, loggerFactory))
    // Keep the test from hanging for long if pool.close() fails
    val timeouts = ProcessingTimeout().copy(network = config.NonNegativeDuration.ofSeconds(5))

    val maxRequestSize: NonNegativeInt = NonNegativeInt.tryCreate(1024)

    private val metricsFactory = new InMemoryMetricsFactory
    private val channelMetricsPrefix = MetricName("test") :+ "channels"

    /** The value of the pool's call-slots gauge for `state`, or None if it is not registered. */
    def callSlots(state: String): Option[Any] =
      metricsFactory.metrics.asyncGauges
        .get(channelMetricsPrefix :+ "call-slots")
        .flatMap(_.get(MetricsContext("state" -> state)))
        .map(_())

    /** The value of each series of the closed meter, by reason. */
    def closedChannelsSeries: Map[String, Long] =
      metricsFactory.metrics.meters
        .get(channelMetricsPrefix :+ "closed")
        .flatMap(_.get(MetricsContext.Empty))
        .fold(Map.empty[String, Long])(
          _.markers.iterator
            .map { case (context, count) =>
              context.labels("reason") -> count.get()
            }
            .toMap
        )

    /** The channels counted as closed so far, by reason; reasons never counted are left out. */
    def closedChannels: Map[String, Long] =
      closedChannelsSeries.filter { case (_, count) => count > 0 }

    def numOfClosedChannels: Long = closedChannelsSeries.values.sum

    /** The value of each series of the rejected-calls meter, by reason. */
    def rejectedCallsSeries: Map[String, Long] =
      metricsFactory.metrics.meters
        .get(channelMetricsPrefix :+ "rejected-calls")
        .flatMap(_.get(MetricsContext.Empty))
        .fold(Map.empty[String, Long])(
          _.markers.iterator
            .map { case (context, count) =>
              context.labels("reason") -> count.get()
            }
            .toMap
        )

    /** The rejected calls counted so far, by reason; reasons never counted are left out. */
    def rejectedCalls: Map[String, Long] =
      rejectedCallsSeries.filter { case (_, count) => count > 0 }

    // Runs the pool's callbacks, such as removing a closed channel
    val poolExecutionContext = new PausableExecutionContext(parallelExecutionContext)

    val channelPool = new GrpcSequencerChannelPool(
      clock,
      authenticationStore,
      protocolVersion,
      timeouts,
      maxActiveChannels,
      maxActiveChannelsPerMember,
      channelTtl,
      maxMetadataWaitingTime,
      new SequencerChannelMetrics(MetricName("test"), metricsFactory),
      loggerFactory,
    )(poolExecutionContext)

    override def close(): Unit = channelPool.close()

    // The "call ended" signal of each call, completed by the test in place of gRPC
    private val callEnds =
      TrieMap[ServerCallStreamObserver[ConnectToSequencerChannelResponse], Promise[Unit]]()

    /** Lets gRPC end the call of `responseObserver`, which releases the call's slot. */
    def endCall(
        responseObserver: ServerCallStreamObserver[ConnectToSequencerChannelResponse]
    ): Unit =
      callEnds(responseObserver).trySuccess(()).discard

    /** @param endCallOnClose
      *   whether gRPC ends the call as soon as the pool closes it, as for a client that reads
      *   everything. Otherwise the call keeps its slot until [[endCall]].
      * @param authenticationCheck
      *   checks the initiating member upon channel initialization
      */
    def createUninitializedChannel(
        memberTokenExpiresAt: Option[CantonTimestamp] = None,
        authenticatedMemberO: Option[Member] = None,
        isReady: Boolean = true,
        endCallOnClose: Boolean = true,
        authenticationCheck: Member => Either[String, Unit] = _ => Right(()),
    ): Either[
      SequencerChannelInternalError,
      (
          ServerCallStreamObserver[ConnectToSequencerChannelResponse],
          StreamObserver[ConnectToSequencerChannelRequest],
      ),
    ] = {
      val authenticationTokenO = memberTokenExpiresAt.map { expiresAt =>
        val member = authenticatedMemberO.getOrElse(member1)
        val token = StoredAuthenticationToken(
          member,
          expiresAt,
          AuthenticationToken.generate(crypto),
          member.fingerprint,
        )
        authenticationStore.saveToken(token)
        token
      }
      val responseObserver = mock[ServerCallStreamObserver[v30.ConnectToSequencerChannelResponse]]
      when(responseObserver.isReady).thenReturn(isReady)
      val callEnd = Promise[Unit]()
      callEnds.put(responseObserver, callEnd).discard
      if (endCallOnClose) {
        doAnswer(() => endCall(responseObserver)).when(responseObserver).onCompleted()
        doAnswer((_: Throwable) => endCall(responseObserver))
          .when(responseObserver)
          .onError(any[Throwable])
      }
      val flowControl = GrpcSequencerChannelFlowControl.install(responseObserver)
      verifyFlowControlSetup(responseObserver)
      channelPool
        .createUninitializedChannel(
          flowControl,
          callEnd.future,
          authenticatedMemberO.orElse(authenticationTokenO.map(_.member)),
          authenticationTokenO,
          authenticationCheck,
          maxRequestSize,
          timeouts,
          loggerFactory,
        )
        .map(responseObserver -> _)
    }

    def sendRequest(
        requestObserver: StreamObserver[v30.ConnectToSequencerChannelRequest]
    )(request: v30.ConnectToSequencerChannelRequest.Request): Unit = {
      val req = v30.ConnectToSequencerChannelRequest(
        request,
        Some(SerializableTraceContext(traceContext).toProtoV30),
      )
      requestObserver.onNext(req)
    }

    def initializeChannel(
        channelId: SequencerChannelId,
        initiatingMember: Member = member1,
        receivingMember: Member = member2,
        expectSuccess: Boolean = true,
    )(
        responseObserverMock: ServerCallStreamObserver[ConnectToSequencerChannelResponse],
        requestObserver: StreamObserver[ConnectToSequencerChannelRequest],
    ): ServerCallStreamObserver[ConnectToSequencerChannelResponse] = {
      sendRequest(requestObserver) {
        channel.ConnectToSequencerChannelRequest
          .Metadata(
            SequencerChannelMetadata(
              channelId,
              initiatingMember,
              receivingMember,
              protocolVersion,
            )
          )
          .toProtoV30
      }
      if (expectSuccess) {
        verify(responseObserverMock, never).onError(any[Throwable])
        verify(responseObserverMock, never).onCompleted()
      }
      responseObserverMock
    }

    def createAndInitializeChannel(
        sequencerChannelId: SequencerChannelId,
        initiatingMember: Member = member1,
        receivingMember: Member = member2,
        memberTokenExpiresAt: Option[CantonTimestamp] = None,
        isReady: Boolean = true,
        endCallOnClose: Boolean = true,
    ): (
        ServerCallStreamObserver[ConnectToSequencerChannelResponse],
        StreamObserver[ConnectToSequencerChannelRequest],
    ) = {
      val res = createUninitializedChannel(
        memberTokenExpiresAt,
        Some(initiatingMember),
        isReady,
        endCallOnClose,
      ).value
      initializeChannel(sequencerChannelId, initiatingMember, receivingMember).tupled(res)
      res
    }

    /** @param stalled
      *   calls that the pool has closed, but gRPC has not ended yet
      */
    def checkMetrics(pending: Int = 0, waiting: Int = 0, active: Int = 0, stalled: Int = 0): Unit =
      eventually(2.seconds) {
        channelPool.numOfPendingConnections shouldBe pending
        channelPool.numOfWaitingChannels shouldBe waiting
        channelPool.numOfActiveChannels shouldBe active
        // Sanity check against available slots counter skew
        val expectedNumOfSlots =
          2L * maxActiveChannels.value.toLong - 2L * active - waiting - pending - stalled
        channelPool.numOfAvailableSlots shouldBe expectedNumOfSlots
        channelPool.numOfEndingCalls shouldBe stalled.toLong
        // The gauge reports the same state, in call slots
        callSlots("free") shouldBe Some(expectedNumOfSlots)
        callSlots("pending") shouldBe Some(pending.toLong)
        callSlots("waiting") shouldBe Some(waiting.toLong)
        callSlots("active") shouldBe Some(2L * active)
        callSlots("ending") shouldBe Some(stalled.toLong)
      }

    def assertNumOfScheduledTasks(expected: Int): Unit =
      eventually(2.seconds) {
        clock.numberOfScheduledTasks shouldBe expected
      }

    def expectMaxPoolSizeReachedError(res: Either[SequencerChannelInternalError, Any]): Unit =
      res.left.value shouldBe PoolCapacityExhausted

    def verifyFlowControlSetup(
        obs: ServerCallStreamObserver[v30.ConnectToSequencerChannelResponse]
    ): Unit = {
      verify(obs).disableAutoRequest()
      verify(obs).setOnReadyHandler(any[Runnable])
      // request for metadata (triggered by GrpcSequencerChannelFlowControl.install)
      verify(obs).request(1)
    }

    /** Makes `observer.onCompleted()` block (up to 5s) until `release()` is called, and then end
      * the call. Returns a latch that is counted down once the call has started. Used to force
      * interleavings in multi-threaded tests.
      */
    def blockOnCompleted(
        observer: ServerCallStreamObserver[ConnectToSequencerChannelResponse]
    ): (CountDownLatch, () => Unit) = {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      doAnswer { () =>
        entered.countDown()
        release.await(5, TimeUnit.SECONDS)
        endCall(observer)
      }
        .when(observer)
        .onCompleted()
      (entered, () => release.countDown())
    }

  }

  /** Runs tasks on `underlying`, but holds them while paused. */
  private final class PausableExecutionContext(underlying: ExecutionContext)
      extends ExecutionContext {
    private val held = new AtomicReference[Option[Vector[Runnable]]](None)

    def pause(): Unit = held.set(Some(Vector.empty))

    def resume(): Unit = held.getAndSet(None).foreach(_.foreach(underlying.execute))

    override def execute(task: Runnable): Unit =
      if (held.getAndUpdate(_.map(_ :+ task)).isEmpty) underlying.execute(task)

    override def reportFailure(cause: Throwable): Unit = underlying.reportFailure(cause)
  }

  val ExtremelyLongDuration = config.PositiveFiniteDuration(365.days)

  private def withEnv[A](
      maxActiveChannels: PositiveInt = PositiveInt.MaxValue,
      channelTtl: config.PositiveFiniteDuration = ExtremelyLongDuration,
      maxMetadataWaitingTime: config.PositiveFiniteDuration = ExtremelyLongDuration,
      maxActiveChannelsPerMember: PositiveInt = PositiveInt.MaxValue,
  )(test: Env => A): A =
    ResourceUtil
      .withResource(
        new Env(
          maxActiveChannels,
          time.PositiveFiniteDuration.fromConfig(channelTtl),
          time.PositiveFiniteDuration.fromConfig(maxMetadataWaitingTime),
          maxActiveChannelsPerMember,
        )
      )(test)

  "GrpcSequencerChannelPool size limits" should {

    "report an empty pool with full capacity when created" in withEnv(PositiveInt.four) { env =>
      import env.*

      checkMetrics(pending = 0, waiting = 0, active = 0)
      channelPool.size shouldBe 0

      // 8 members can connect and establish 4 channels
      channelPool.numOfAvailableSlots shouldBe 8L
    }

    "limit the number of pending connections" in withEnv(PositiveInt.two) { env =>
      import env.*

      // An uninitialized channel represents a potential channel member connection (a pending connection).
      // An active channel needs two members, so the number of pending connections is limited to
      // (2 * maxActiveChannels) - number of already connected members.
      // In this case it's 4.
      (1 to 4).foreach { _ =>
        createUninitializedChannel().value
        // Uninitialized channels don't count towards size.
        channelPool.size shouldBe 0
      }

      expectMaxPoolSizeReachedError(createUninitializedChannel())
      channelPool.size shouldBe 0
    }

    "reject new connections once the size limit is reached" in withEnv(PositiveInt.two) { env =>
      import env.*

      channelPool.numOfAvailableSlots shouldBe 4
      channelPool.size shouldBe 0

      // Create a new channel (channel-1), waiting for the other member to join
      createAndInitializeChannel(channelId1, member1, member2)
      checkMetrics(waiting = 1)
      channelPool.numOfAvailableSlots shouldBe 3
      channelPool.size shouldBe 1

      // Create another new channel (channel-2), waiting for the other member to join
      createAndInitializeChannel(channelId2, member1, member2)
      checkMetrics(waiting = 2)
      channelPool.numOfAvailableSlots shouldBe 2
      channelPool.size shouldBe 2

      // Create pending channel
      val pendingChannel1 = createUninitializedChannel().value
      channelPool.numOfAvailableSlots shouldBe 1
      channelPool.size shouldBe 2
      val pendingChannel2 = createUninitializedChannel().value
      channelPool.numOfAvailableSlots shouldBe 0
      channelPool.size shouldBe 2
      expectMaxPoolSizeReachedError(createUninitializedChannel())
      checkMetrics(
        pending = 2,
        // Pending connections are limited only by free slots (2 * maxActiveChannels),
        // so waiting channels can still receive their second member.
        waiting = 2,
      )

      // Connect the pending connection to the waiting channel, making it active.
      initializeChannel(channelId1, member2, member1).tupled(pendingChannel1)
      checkMetrics(pending = 1, waiting = 1, active = 1)
      channelPool.numOfAvailableSlots shouldBe 0
      channelPool.size shouldBe 2

      // Still no slots available: 1 active channel (2 slots), 1 waiting channel (1 slot) and 1 pending connection
      // that may belong to the member the waiting channel expects.
      expectMaxPoolSizeReachedError(createUninitializedChannel())

      channelPool.numOfAvailableSlots shouldBe 0

      // Try to initialize 3rd channel.
      // Request should be rejected because the pool already has maxActiveChannels channels, and its slot should be released.
      val respObserver = initializeChannel(channelId3, member2, member1, expectSuccess = false)
        .tupled(pendingChannel2)
      eventually(2.seconds) {
        verify(respObserver).onError(
          argThat[io.grpc.StatusRuntimeException](
            (_.getMessage.contains(PoolCapacityExhausted.message))
          )
        )
      }
      checkMetrics(waiting = 1, active = 1)

      // Initialization failure should complete and remove the uninitialized channel, releasing its slot.
      channelPool.numOfAvailableSlots shouldBe 1
      channelPool.size shouldBe 2

      val pendingChannel3 = createUninitializedChannel().value
      checkMetrics(pending = 1, waiting = 1, active = 1)
      channelPool.numOfAvailableSlots shouldBe 0
      channelPool.size shouldBe 2

      // Finally the last waiting channel gets its second member
      initializeChannel(channelId2, member2, member1).tupled(pendingChannel3)
      checkMetrics(active = 2)
      channelPool.numOfAvailableSlots shouldBe 0
      channelPool.size shouldBe 2

      // Now the pool is at its capacity and will reject new connections until a slot gets released
      expectMaxPoolSizeReachedError(createUninitializedChannel())
    }

    "allow both members to connect before either sends metadata" in withEnv(PositiveInt.one) {
      env =>
        import env.*

        val pending1 = createUninitializedChannel().value
        val pending2 = createUninitializedChannel().value
        checkMetrics(pending = 2)

        initializeChannel(channelId1, member1, member2).tupled(pending1)
        initializeChannel(channelId1, member2, member1).tupled(pending2)
        checkMetrics(active = 1)
        channelPool.size shouldBe 1
    }

    "allow second member to connect after the first member sends the metadata" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member2)
      checkMetrics(waiting = 1)
      channelPool.size shouldBe 1

      createAndInitializeChannel(channelId1, member2, member1)
      checkMetrics(active = 1)
      channelPool.size shouldBe 1
    }

    "not create more channels than maxActiveChannels" in withEnv(PositiveInt.two) { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member2)
      createAndInitializeChannel(channelId2, member1, member3)
      checkMetrics(waiting = 2)

      // a free connection slot is still available, but no channel slot.
      val pending = createUninitializedChannel().value
      checkMetrics(pending = 1, waiting = 2)
      loggerFactory.assertEventuallyLogsSeq(SuppressionRule.LevelAndAbove(Level.INFO))(
        initializeChannel(channelId3, member2, member3, expectSuccess = false).tupled(pending),
        forExactly(1, _)(_.infoMessage should include(PoolCapacityExhausted.message)),
      )
      checkMetrics(pending = 0, waiting = 2) // rejected connection's slot released
      channelPool.size shouldBe 2
    }

    "let members at their limit join the channels opened to them" in withEnv(
      maxActiveChannelsPerMember = PositiveInt.one
    ) { env =>
      import env.*

      // Each member opens a channel, which takes its only slot
      createAndInitializeChannel(channelId1, member1, member2)
      createAndInitializeChannel(channelId2, member2, member1)
      createAndInitializeChannel(channelId3, member3, member1)
      checkMetrics(waiting = 3)

      // Each can still join a channel opened to it
      val (_, joinedChannel2) = createAndInitializeChannel(channelId2, member1, member2)
      createAndInitializeChannel(channelId1, member2, member1)
      checkMetrics(waiting = 1, active = 2)

      // member1 holds twice its limit of calls, until a channel it takes part in ends
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.one)
      joinedChannel2.onCompleted()
      checkMetrics(waiting = 1, active = 1)
      createAndInitializeChannel(channelId3, member1, member3)
      checkMetrics(active = 2)
    }

    "not let a member open a channel beyond its limit with a call admitted to join" in withEnv(
      maxActiveChannelsPerMember = PositiveInt.one
    ) { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member2)
      createAndInitializeChannel(channelId2, member2, member1)
      // Admitted as channel-2 waits for member1, but only once
      val pending = createUninitializedChannel(authenticatedMemberO = Some(member1)).value
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.one)

      // The admitted call tries to open channel-3 to member3 instead of joining channel-2,
      // so it is rejected
      val respObserver =
        initializeChannel(channelId3, member1, member3, expectSuccess = false).tupled(pending)
      eventually(2.seconds) {
        verify(respObserver).onError(
          argThat[io.grpc.StatusRuntimeException](
            _.getMessage.contains(MemberChannelsExhausted(member1, PositiveInt.one).message)
          )
        )
      }
      checkMetrics(waiting = 2)
    }

    "not let a member join its own channel with a call admitted to join another" in withEnv(
      maxActiveChannelsPerMember = PositiveInt.one
    ) { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member1)
      createAndInitializeChannel(channelId2, member2, member1)
      // Admitted as channel-2 waits for member1
      val pending = createUninitializedChannel(authenticatedMemberO = Some(member1)).value

      // A channel to itself counts twice, so the call cannot join channel-1
      val respObserver =
        initializeChannel(channelId1, member1, member1, expectSuccess = false).tupled(pending)
      eventually(2.seconds) {
        verify(respObserver).onError(
          argThat[io.grpc.StatusRuntimeException](
            _.getMessage.contains(MemberChannelsExhausted(member1, PositiveInt.one).message)
          )
        )
      }
      checkMetrics(waiting = 2)

      createAndInitializeChannel(channelId2, member1, member2)
      checkMetrics(waiting = 1, active = 1)
    }

    "let a member at its limit ping only for channels other members opened to it" in withEnv(
      maxActiveChannelsPerMember = PositiveInt.one
    ) { env =>
      import env.*

      // A channel to itself takes member1's only slot, and member1 cannot join it
      createAndInitializeChannel(channelId1, member1, member1)
      channelPool.checkFreeSlotForPing(Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.one)

      createAndInitializeChannel(channelId2, member2, member1)
      channelPool.checkFreeSlotForPing(Some(member1)) shouldBe Right(())
    }

    "answer a ping while a member joins a channel" in withEnv() { env =>
      import env.*

      val (responseObserver1, requestObserver1) = createUninitializedChannel().value
      val (responseObserver2, requestObserver2) = createUninitializedChannel().value
      initializeChannel(channelId1, member1, member2)(responseObserver1, requestObserver1)

      // Joining holds the pool's lock while it tells the members that they are connected
      val notifying = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      doAnswer { (_: ConnectToSequencerChannelResponse) =>
        notifying.countDown()
        resume.await(10, TimeUnit.SECONDS).discard
      }.when(responseObserver2).onNext(any[ConnectToSequencerChannelResponse])
      val joinedF =
        Future(initializeChannel(channelId1, member2, member1)(responseObserver2, requestObserver2))
      notifying.await(5, TimeUnit.SECONDS) shouldBe true

      val pingF = Future(channelPool.checkFreeSlotForPing(Some(member3)))
      eventually(2.seconds)(pingF.isCompleted shouldBe true)
      resume.countDown()
      pingF.futureValue shouldBe Right(())
      joinedF.futureValue.discard
      checkMetrics(active = 1)
    }

    "limit the channels that one member takes part in" in withEnv(
      PositiveInt.two,
      maxActiveChannelsPerMember = PositiveInt.two,
    ) { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member2)
      createUninitializedChannel(authenticatedMemberO = Some(member1)).value
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.two)

      // Other members get the remaining slots
      createAndInitializeChannel(channelId1, member2, member1)
      createUninitializedChannel(authenticatedMemberO = Some(member3)).value
      checkMetrics(pending = 2, active = 1)

      // Once gRPC has ended the member's calls, it can connect again
      channelPool.closeChannels(Some(member1), waitForClosed = true)
      createUninitializedChannel(authenticatedMemberO = Some(member1)).value
      checkMetrics(pending = 2)
    }

    "handle size limits close to Int.MaxValue without overflow" in withEnv(
      PositiveInt.tryCreate(Int.MaxValue - 1)
    ) { env =>
      import env.*

      val numOfSlots = (Int.MaxValue.toLong - 1L) * 2L

      channelPool.numOfAvailableSlots shouldBe numOfSlots
      createUninitializedChannel().value
      channelPool.numOfAvailableSlots shouldBe numOfSlots - 1

      channelPool.closeChannels()
      channelPool.numOfAvailableSlots shouldBe numOfSlots
    }

    "release the slot of a channel whose initialization fails" in withEnv() { env =>
      import env.*

      val (responseObserver, requestObserver) = createUninitializedChannel().value

      checkMetrics(pending = 1)

      loggerFactory.assertEventuallyLogsSeq(SuppressionRule.LevelAndAbove(Level.INFO))(
        // Uninitialized channel expects channel metadata - empty request would cause a failure
        sendRequest(requestObserver) {
          v30.ConnectToSequencerChannelRequest.Request.Empty
        },
        forExactly(1, _)(
          _.infoMessage should include regex "Sequencer channel initialization error"
        ),
      )

      eventually(2.seconds) {
        verify(responseObserver).onError(any[Throwable])
      }
      checkMetrics()

      requestObserver.onCompleted()
      checkMetrics()
    }

    "release the slot when the token expires (waiting channel)" in withEnv(PositiveInt.one) { env =>
      import env.*

      val (responseObserver, _) =
        createAndInitializeChannel(
          channelId1,
          memberTokenExpiresAt = Some(clock.now.add(10.minutes)),
        )

      checkMetrics(waiting = 1)
      channelPool.size shouldBe 1
      channelPool.numOfAvailableSlots shouldBe 1

      clock.advance(11.minutes.toJava)

      eventually(2.seconds) {
        verify(responseObserver).onCompleted()
      }

      checkMetrics()
      channelPool.size shouldBe 0
      channelPool.numOfAvailableSlots shouldBe 2
      closedChannels shouldBe Map("token-expired" -> 1L)
    }

    "release both slots when a member's token expires (active channel)" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      val (responseObserver1, _) = createAndInitializeChannel(
        channelId1,
        member1,
        member2,
        memberTokenExpiresAt = Some(clock.now.add(10.minutes)),
      )
      val (responseObserver2, _) = createAndInitializeChannel(
        channelId1,
        member2,
        member1,
        memberTokenExpiresAt = Some(clock.now.add(5.minutes)),
      )

      checkMetrics(active = 1)
      channelPool.size shouldBe 1
      channelPool.numOfAvailableSlots shouldBe 0

      clock.advance(6.minutes.toJava)

      checkMetrics()
      channelPool.size shouldBe 0
      channelPool.numOfAvailableSlots shouldBe 2

      clock.advance(20.minutes.toJava)

      checkMetrics()
      channelPool.size shouldBe 0
      channelPool.numOfAvailableSlots shouldBe 2

      verify(responseObserver1, times(1)).onCompleted()
      verify(responseObserver2, times(1)).onCompleted()
    }

    "reject an already expired token without retaining its slot" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      val result = createUninitializedChannel(
        memberTokenExpiresAt = Some(clock.now.minusSeconds(1))
      )

      result.left.value shouldBe PermissionDenied(
        "Authentication token has expired or been revoked."
      )
      checkMetrics()
      assertNumOfScheduledTasks(0)
    }

    "close a pending connection when its token expires before the metadata timeout" in withEnv(
      maxActiveChannels = PositiveInt.one,
      maxMetadataWaitingTime = PositiveFiniteDuration(2.minutes),
    ) { env =>
      import env.*

      val tokenExpiresAt = clock.now.add(10.seconds)
      val (responseObserver, requestObserver) = createUninitializedChannel(
        // Token expires after now before the metadata timeout
        memberTokenExpiresAt = Some(tokenExpiresAt)
      ).value

      checkMetrics(pending = 1)
      assertNumOfScheduledTasks(1)

      clock.advanceTo(tokenExpiresAt.minusSeconds(1))

      checkMetrics(pending = 1)
      verify(responseObserver, never).onCompleted()

      clock.advanceTo(tokenExpiresAt)

      checkMetrics()
      initializeChannel(channelId1, expectSuccess = false)(responseObserver, requestObserver)
      verify(responseObserver, times(1)).onCompleted()
      verify(responseObserver, never).onError(any[Throwable])
      assertNumOfScheduledTasks(0)

      clock.advance(2.minutes.toJava)

      checkMetrics()
      verify(responseObserver, times(1)).onCompleted()
      assertNumOfScheduledTasks(0)
    }

    "release slots of a member's channels on closeChannels(member)" in withEnv() { env =>
      import env.*

      createUninitializedChannel().value
      val (channel1Observer, _) =
        createAndInitializeChannel(channelId1, member1, member2)
      // Make 1st channel active
      val (channel1ObserverForJoiningMember, _) =
        createAndInitializeChannel(channelId1, member2, member1)
      val (channel2Observer, _) =
        createAndInitializeChannel(channelId2, member1, member3)
      val (channel3Observer, _) =
        createAndInitializeChannel(channelId3, member2, member3)

      checkMetrics(pending = 1, waiting = 2, active = 1)

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      eventually(2.seconds) {
        verify(channel1Observer).onCompleted()
        verify(channel1ObserverForJoiningMember).onCompleted()
        verify(channel2Observer).onCompleted()
        verify(channel3Observer, never).onCompleted()
      }
      checkMetrics(pending = 1, waiting = 1)
      closedChannels shouldBe Map("member-disconnected" -> 2L)
    }

    "close every pending connection owned by a revoked member and cancel its timer" in withEnv(
      PositiveInt.two
    ) { env =>
      import env.*

      val (revoked1, _) =
        createUninitializedChannel(authenticatedMemberO = Some(member1)).value
      val (revoked2, _) =
        createUninitializedChannel(authenticatedMemberO = Some(member1)).value
      val (otherMember, _) =
        createUninitializedChannel(authenticatedMemberO = Some(member2)).value
      val (unauthenticated, _) = createUninitializedChannel().value
      checkMetrics(pending = 4)
      assertNumOfScheduledTasks(4)

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      verify(revoked1).onCompleted()
      verify(revoked2).onCompleted()
      verifyNoMoreInteractions(otherMember, unauthenticated)
      checkMetrics(pending = 2)
      assertNumOfScheduledTasks(2)

      channelPool.closeChannels(waitForClosed = true)

      verify(otherMember).onCompleted()
      verify(unauthenticated).onCompleted()
      verifyNoMoreInteractions(revoked1, revoked2)
      checkMetrics()
      assertNumOfScheduledTasks(0)
    }

    "release slots when a second member is revoked via closeChannels(member)" in withEnv() { env =>
      import env.*

      createUninitializedChannel().value
      val (channel1Observer, _) =
        createAndInitializeChannel(channelId1, member2, member1)
      // Make 1st channel active, member1 is a secondMemeber
      val (channel1ObserverForJoiningMember, _) =
        createAndInitializeChannel(channelId1, member1, member2)
      val (channel2Observer, _) =
        createAndInitializeChannel(channelId2, member2, member1)
      val (channel3Observer, _) =
        createAndInitializeChannel(channelId3, member2, member3)

      checkMetrics(pending = 1, waiting = 2, active = 1)

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      eventually(2.seconds) {
        verify(channel1Observer).onCompleted()
        verify(channel1ObserverForJoiningMember).onCompleted()
        verify(channel2Observer).onCompleted()
        verify(channel3Observer, never).onCompleted()
      }
      checkMetrics(pending = 1, waiting = 1)
    }

    "handle repeated closeChannels(member) idempotently" in withEnv() { env =>
      import env.*

      val (channel1Observer, _) =
        createAndInitializeChannel(channelId1)

      val (channel2Observer, _) =
        createAndInitializeChannel(channelId2)

      checkMetrics(waiting = 2)

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      eventually(2.seconds) {
        verify(channel1Observer, times(1)).onCompleted()
        verify(channel2Observer, times(1)).onCompleted()
      }
      checkMetrics()

      // Redundant call
      channelPool.closeChannels(Some(member1), waitForClosed = true)

      checkMetrics()
      verifyNoMoreInteractions(channel1Observer)
      verifyNoMoreInteractions(channel2Observer)
    }

    "release slots on closeChannels(None)" in withEnv() { env =>
      import env.*

      createUninitializedChannel().value
      val (channel1Observer, _) =
        createAndInitializeChannel(channelId1, member1, member2)
      // Make 1st channel active
      val (channel1ObserverForJoiningMember, _) =
        createAndInitializeChannel(channelId1, member2, member1)
      val (channel2Observer, _) =
        createAndInitializeChannel(channelId2, member1, member3)
      val (channel3Observer, _) =
        createAndInitializeChannel(channelId3, member2, member3)

      checkMetrics(pending = 1, waiting = 2, active = 1)
      channelPool.size shouldBe 3

      channelPool.closeChannels(None, waitForClosed = true)

      eventually(2.seconds) {
        verify(channel1Observer).onCompleted()
        verify(channel1ObserverForJoiningMember).onCompleted()
        verify(channel2Observer).onCompleted()
        verify(channel3Observer).onCompleted()
      }
      checkMetrics()
      channelPool.size shouldBe 0
    }

    "release the slot when the request stream completes" in withEnv() { env =>
      import env.*

      val (responseObserver, requestObserver) = createAndInitializeChannel(channelId1)

      checkMetrics(waiting = 1)

      requestObserver.onCompleted()

      eventually(2.seconds) {
        verify(responseObserver).onCompleted()
      }
      checkMetrics()
    }

    "hold each call's slot until gRPC has ended the call, also when its member is disconnected" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      val (resObs1, _) =
        createAndInitializeChannel(channelId1, member1, member2, endCallOnClose = false)
      val (resObs2, _) =
        createAndInitializeChannel(channelId1, member2, member1, endCallOnClose = false)
      checkMetrics(active = 1)

      // As on revocation or logout: the pool closes both calls, but gRPC has not ended them yet
      channelPool.closeChannels(Some(member1), waitForClosed = true)
      verify(resObs1).onCompleted()
      verify(resObs2).onCompleted()
      checkMetrics(stalled = 2)
      expectMaxPoolSizeReachedError(createUninitializedChannel())

      endCall(resObs1)
      checkMetrics(stalled = 1)
      endCall(resObs2)
      checkMetrics()
    }

    "count a member's channels until gRPC has ended their calls, also after closing them" in withEnv(
      PositiveInt.four,
      maxActiveChannelsPerMember = PositiveInt.two,
    ) { env =>
      import env.*

      val (resObs1, _) =
        createAndInitializeChannel(channelId1, member1, member2, endCallOnClose = false)
      createAndInitializeChannel(channelId2, member1, member3, endCallOnClose = false).discard
      channelPool.closeChannels(Some(member1), waitForClosed = true)
      checkMetrics(stalled = 2)

      // The pool has free slots, but the member's closed channels still count
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.two)
      createUninitializedChannel(authenticatedMemberO = Some(member2)).value.discard

      endCall(resObs1)
      createUninitializedChannel(authenticatedMemberO = Some(member1)).value.discard
      checkMetrics(pending = 2, stalled = 1)
    }

    "count a member's joined calls until gRPC has ended them, also after their channel closed" in withEnv(
      maxActiveChannelsPerMember = PositiveInt.one
    ) { env =>
      import env.*

      // member1 joins a channel opened by member2, which the pool closes before gRPC ends the call
      createAndInitializeChannel(channelId1, member2, member1)
      val (joinedCall, _) =
        createAndInitializeChannel(channelId1, member1, member2, endCallOnClose = false)
      channelPool.closeChannels(Some(member2), waitForClosed = true)
      createAndInitializeChannel(channelId2, member1, member3)
      checkMetrics(waiting = 1, stalled = 1)

      // member1 holds twice its limit of calls, so it cannot join another channel opened to it
      createAndInitializeChannel(channelId3, member2, member1)
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.one)

      endCall(joinedCall)
      createAndInitializeChannel(channelId3, member1, member2)
      checkMetrics(waiting = 1, active = 1)
    }
  }

  "GrpcSequencerChannelPool thread safety" should {

    "not break when the pending connection is closed while its metadata is being processed" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      val inAuthCheck = new CountDownLatch(1)
      val resume = new CountDownLatch(1)
      val (resObs, reqObs) = createUninitializedChannel(
        // Used to park one of the threads by pausing the auth check. Eventually returns Right(()).
        authenticationCheck = _ => {
          inAuthCheck.countDown(); resume.await(5, TimeUnit.SECONDS); Right(())
        }
      ).value

      val onNextF = Future(initializeChannel(channelId1, expectSuccess = false)(resObs, reqObs))
      // Thread T1 is now just before ensureChannelAndConnect
      inAuthCheck.await(5, TimeUnit.SECONDS) shouldBe true
      // thread T2: close channels and release the slots
      channelPool.closeChannels()
      resume.countDown()

      onNextF.futureValue
      channelPool.size shouldBe 0
      // slots back to 2 * maxActiveChannels, nothing pending/waiting
      checkMetrics()
    }

    "not initialize a pending connection removed by member revocation while processing metadata" in
      withEnv(PositiveInt.one) { env =>
        import env.*

        val inAuthCheck = new CountDownLatch(1)
        val resume = new CountDownLatch(1)
        val (resObs, reqObs) = createUninitializedChannel(
          authenticatedMemberO = Some(member1),
          // Pause metadata processing before it acquires the pool lock.
          authenticationCheck = _ => {
            inAuthCheck.countDown(); resume.await(5, TimeUnit.SECONDS); Right(())
          },
        ).value

        val onNextF = Future(initializeChannel(channelId1, expectSuccess = false)(resObs, reqObs))
        try {
          inAuthCheck.await(5, TimeUnit.SECONDS) shouldBe true
          channelPool.closeChannels(Some(member1))
        } finally resume.countDown()

        onNextF.futureValue
        verify(resObs).onCompleted()
        verifyNoMoreInteractions(resObs)
        checkMetrics()
        assertNumOfScheduledTasks(0)
      }

    "not miss revocation between token validation and pending connection registration" in
      withEnv(PositiveInt.one) { env =>
        import env.*

        val inTokenCheck = new CountDownLatch(1)
        val resume = new CountDownLatch(1)
        val revoked = new CountDownLatch(1)
        org.mockito.Mockito
          .doAnswer { (invocation: InvocationOnMock) =>
            val validToken = invocation.callRealMethod()
            inTokenCheck.countDown()
            resume.await(5, TimeUnit.SECONDS) shouldBe true
            validToken
          }
          .when(authenticationStore)
          .tokenForMemberAt(any[Member], any[AuthenticationToken], any[CantonTimestamp])

        val connectionF = Future(
          createUninitializedChannel(
            memberTokenExpiresAt = Some(clock.now.plusSeconds(30)),
            authenticatedMemberO = Some(member1),
          ).value
        )

        val disconnectF =
          try {
            inTokenCheck.await(5, TimeUnit.SECONDS) shouldBe true
            val disconnect = Future {
              authenticationStore.invalidateMember(member1)
              revoked.countDown()
              channelPool.closeChannels(Some(member1), waitForClosed = true)
            }
            revoked.await(5, TimeUnit.SECONDS) shouldBe true
            disconnect
          } finally resume.countDown()

        val (response, request) = connectionF.futureValue
        disconnectF.futureValue
        verify(response).onCompleted()
        checkMetrics()
        assertNumOfScheduledTasks(0)

        initializeChannel(channelId1, expectSuccess = false)(response, request)
        verifyNoMoreInteractions(response)
        checkMetrics()
        assertNumOfScheduledTasks(0)
      }

    "not deadlock when a pending connection completes while closeChannels runs" in withEnv() {
      env =>
        import env.*
        val (resObs, reqObs) = createUninitializedChannel().value
        val (closing, finishClosing) = blockOnCompleted(resObs)

        // Thread T1: complete() takes connection lock, parks in onCompleted
        val clientF = Future(reqObs.onCompleted())
        closing.await(5, TimeUnit.SECONDS) shouldBe true
        // Thread T2: takes pool lock, then blocks on connection lock in close()
        val closeF = Future(channelPool.closeChannels())
        eventually(2.seconds) {
          channelPool.numOfPendingConnections shouldBe 0
        }
        // T1 continues to notifyOnComplete → needs pool lock
        finishClosing()

        clientF.futureValue(timeout(5.seconds))
        closeF.futureValue(timeout(5.seconds))
        checkMetrics()
    }

    "prevent channel initialization Connected message order race condition" in withEnv(
      PositiveInt.one
    ) { env =>
      import env.*

      val (responseObserver1, requestObserver1) = createUninitializedChannel().value
      val (responseObserver2, requestObserver2) = createUninitializedChannel().value
      checkMetrics(pending = 2)

      initializeChannel(channelId1, member1, member2)(responseObserver1, requestObserver1)
      val promiseInitialized = PromiseUnlessShutdown.unsupervised[Unit]()
      when(
        responseObserver2.onNext(
          ConnectToSequencerChannelResponse(
            ConnectToSequencerChannelResponse.Response.Connected(
              v30.SequencerChannelConnectedToAllEndpoints(maxRequestSize.unwrap)
            ),
            Some(SerializableTraceContext(traceContext).toProtoV30),
          )
        )
      ).thenAnswer {
        promiseInitialized.success(UnlessShutdown.Outcome(())).discard
        Threading.sleep(1000)
      }
      val member2InitializedF =
        Future(initializeChannel(channelId1, member2, member1)(responseObserver2, requestObserver2))

      // Only send the payload message once we know the channel initialization has begun.
      promiseInitialized.future.futureValue.isOutcome shouldBe true

      // We do not want to see the warning
      // "Sequencer channel service received payload before recipient is ready" anymore.
      loggerFactory.assertLogs {
        clue("Sending first payload before member2 connected") {
          requestObserver1.onNext(
            ConnectToSequencerChannelRequest(
              ConnectToSequencerChannelRequest.Request.Payload(ByteString.EMPTY),
              Some(SerializableTraceContext(traceContext).toProtoV30),
            )
          )
        }
        member2InitializedF.futureValue.discard
      }

      checkMetrics(active = 1)
      channelPool.size shouldBe 1
    }
  }

  "GrpcSequencerChannelPool channel removal" should {

    // Channel ids are reused when a member reconnects

    "not drop a reconnected channel when the old channel with the same id finishes closing" in
      withEnv(PositiveInt.two) { env =>
        import env.*

        // aka 'oldChannel'
        val (oldObs, _) = createAndInitializeChannel(channelId1, member1, member2)
        checkMetrics(waiting = 1)

        // The thread will be parked on oldChannel.close()
        val (closing, finishClosing) = blockOnCompleted(oldObs)
        val closeF = Future(channelPool.closeChannels())
        closing.await(5, TimeUnit.SECONDS) shouldBe true
        // the old channel is already detached; its call keeps its slot until gRPC ends it
        checkMetrics(stalled = 1)

        // member1 reconnects with the same channel id while the old channel is still closing.
        val (newObs, _) = createAndInitializeChannel(channelId1, member1, member2)
        checkMetrics(waiting = 1, stalled = 1)

        finishClosing()
        closeF.futureValue

        // closeChannels() should not remove the new channel.
        always(500.millis)(channelPool.size shouldBe 1)
        checkMetrics(waiting = 1)
        verify(newObs, never).onCompleted()
        // Only the old channel was removed, once, although its close also tried to remove it
        numOfClosedChannels shouldBe 1

        // member2 must still be able to join the reconnected channel.
        createAndInitializeChannel(channelId1, member2, member1)
        checkMetrics(active = 1)
      }

    "not let a member join a channel that is being closed by its TTL job" in
      withEnv(PositiveInt.two, channelTtl = PositiveFiniteDuration(10.minutes)) { env =>
        import env.*

        val start = clock.now
        // aka 'firstChannel'
        val (firstObs, _) = createAndInitializeChannel(channelId1, member1, member2)

        // Create the second member's pending connection 1 minute later. Its own pending-connection
        // TTL (start+11m) then doesn't fire together with the channel TTL.
        clock.advance(1.minute.toJava)
        val (secondObs, secondReqObs) = createUninitializedChannel().value
        checkMetrics(pending = 1, waiting = 1)

        // The thread will be parked on firstChannel.close()
        val (closing, finishClosing) = blockOnCompleted(firstObs)
        val ttlF = Future(clock.advanceTo(start.add(10.minutes + 1.second)))
        closing.await(5, TimeUnit.SECONDS) shouldBe true

        // The second member sends its metadata while the channel is closing.
        initializeChannel(channelId1, member2, member1)(secondObs, secondReqObs)

        // It must not be attached to the closing channel.
        verify(secondObs, never).onNext(any[ConnectToSequencerChannelResponse])
        // we should end up with a new channel with member2 as its first member, while the closing
        // channel's call keeps its slot until gRPC ends it
        checkMetrics(waiting = 1, stalled = 1)

        finishClosing()
        ttlF.futureValue
        verify(firstObs).onCompleted()

        always(500.millis)(channelPool.size shouldBe 1)
        checkMetrics(waiting = 1)
        verify(secondObs, never).onCompleted()
      }

    "not let a member join a channel whose first member has left" in withEnv() { env =>
      import env.*

      val (_, firstReqObs) = createAndInitializeChannel(channelId1, member1, member2)
      // Hold back the pool's callbacks, which run once the channel has closed
      poolExecutionContext.pause()
      firstReqObs.onCompleted()

      // member2 sends its metadata after member1 has left
      val (secondObs, _) = createAndInitializeChannel(channelId1, member2, member1)

      // It must not be attached to the closed channel, but wait in a new one for member1
      verify(secondObs, never).onNext(any[ConnectToSequencerChannelResponse])
      checkMetrics(waiting = 1)

      poolExecutionContext.resume()
      always(500.millis)(channelPool.size shouldBe 1)
      checkMetrics(waiting = 1)
      // Removed once, when member1 left, and not again by its close
      closedChannels shouldBe Map("members-left" -> 1L)
    }

    "not let a member join a channel whose first member is leaving" in withEnv() { env =>
      import env.*

      val (firstObs, firstReqObs) = createAndInitializeChannel(channelId1, member1, member2)
      // member1 leaves; the thread will be parked on completing member1's call
      val (closing, finishClosing) = blockOnCompleted(firstObs)
      val leaveF = Future(firstReqObs.onCompleted())
      closing.await(5, TimeUnit.SECONDS) shouldBe true

      try {
        // member2 sends its metadata while member1 is leaving
        val (secondObs, _) = Future(
          createAndInitializeChannel(channelId1, member2, member1)
        ).futureValue

        verify(secondObs, never).onNext(any[ConnectToSequencerChannelResponse])
        checkMetrics(waiting = 1, stalled = 1)
      } finally finishClosing()
      leaveF.futureValue
      checkMetrics(waiting = 1)
    }
  }

  "GrpcSequencerChannelPool metrics" should {

    "count every removed channel once, but not pending connections" in withEnv() { env =>
      import env.*

      val (waitingObs, waitingReqObs) = createAndInitializeChannel(channelId1, member1, member2)
      createAndInitializeChannel(channelId2, member1, member3).discard
      createAndInitializeChannel(channelId2, member3, member1).discard
      createUninitializedChannel().value.discard
      checkMetrics(pending = 1, waiting = 1, active = 1)
      numOfClosedChannels shouldBe 0

      // The member completes its waiting channel
      waitingReqObs.onCompleted()
      eventually(2.seconds)(verify(waitingObs).onCompleted())
      checkMetrics(pending = 1, active = 1)
      closedChannels shouldBe Map("members-left" -> 1L)

      // Closes the active channel and the pending connection
      channelPool.closeChannels(waitForClosed = true)
      checkMetrics()
      closedChannels shouldBe Map("members-left" -> 1L, "member-disconnected" -> 1L)

      // Nothing left to close
      channelPool.closeChannels(waitForClosed = true)
      closedChannels shouldBe Map("members-left" -> 1L, "member-disconnected" -> 1L)
    }

    "unregister the gauges when the pool is closed" in withEnv() { env =>
      import env.*

      createAndInitializeChannel(channelId1, member1, member2).discard
      checkMetrics(waiting = 1)

      channelPool.close()

      SequencerChannelMetrics.CallSlotState.all.foreach(state =>
        callSlots(state.label) shouldBe None
      )
      closedChannels shouldBe Map("pool-closed" -> 1L)
    }

    "count calls rejected by the limits of the pool and of the member" in withEnv(
      PositiveInt.one,
      maxActiveChannelsPerMember = PositiveInt.one,
    ) { env =>
      import env.*

      createUninitializedChannel(authenticatedMemberO = Some(member1)).value.discard
      createUninitializedChannel(authenticatedMemberO = Some(member1)).left.value shouldBe
        MemberChannelsExhausted(member1, PositiveInt.one)
      createUninitializedChannel(authenticatedMemberO = Some(member2)).value.discard
      expectMaxPoolSizeReachedError(
        createUninitializedChannel(authenticatedMemberO = Some(member3))
      )

      rejectedCalls shouldBe Map(
        "member-channels-exhausted" -> 1L,
        "pool-capacity-exhausted" -> 1L,
      )
    }

    "count calls whose member is not permitted" in withEnv() { env =>
      import env.*

      // An expired token
      createUninitializedChannel(
        memberTokenExpiresAt = Some(clock.now.minusSeconds(1))
      ).left.value shouldBe a[PermissionDenied]
      // A metadata member that does not match the authenticated member
      val (resObs, reqObs) =
        createUninitializedChannel(authenticationCheck =
          _ => Left("not the authenticated member")
        ).value
      loggerFactory.assertLogs(
        initializeChannel(channelId1, expectSuccess = false)(resObs, reqObs).discard,
        _.warningMessage should include("not the authenticated member"),
      )
      verify(resObs).onError(any[Throwable])

      rejectedCalls shouldBe Map("permission-denied" -> 2L)
    }

    "count calls that send an invalid first message" in withEnv() { env =>
      import env.*

      // An empty request instead of the metadata
      val (resObs1, reqObs1) = createUninitializedChannel().value
      sendRequest(reqObs1)(v30.ConnectToSequencerChannelRequest.Request.Empty)
      // Metadata that does not match the existing channel
      createAndInitializeChannel(channelId1, member1, member2).discard
      val (resObs2, reqObs2) =
        createUninitializedChannel(authenticatedMemberO = Some(member2)).value
      initializeChannel(channelId1, member2, member3, expectSuccess = false)(
        resObs2,
        reqObs2,
      ).discard

      verify(resObs1).onError(any[Throwable])
      verify(resObs2).onError(any[Throwable])
      rejectedCalls shouldBe Map("invalid-request" -> 2L)
    }

    "count pending connections by the deadline that closes them, once" in withEnv(
      maxMetadataWaitingTime = PositiveFiniteDuration(2.minutes)
    ) { env =>
      import env.*

      val (resObs, reqObs) = createUninitializedChannel().value
      // The token expires before the metadata deadline
      createUninitializedChannel(memberTokenExpiresAt = Some(clock.now.add(1.minute))).value.discard
      // The token expires after the metadata deadline
      createUninitializedChannel(
        memberTokenExpiresAt = Some(clock.now.add(3.minutes)),
        authenticatedMemberO = Some(member2),
      ).value.discard

      clock.advance(1.minute.toJava)
      eventually(2.seconds)(rejectedCalls shouldBe Map("permission-denied" -> 1L))

      clock.advance(1.minute.toJava)
      eventually(2.seconds)(
        rejectedCalls shouldBe Map("permission-denied" -> 1L, "metadata-timeout" -> 2L)
      )
      checkMetrics()

      // Metadata that arrives after the deadline is rejected, but not counted again
      initializeChannel(channelId1, expectSuccess = false)(resObs, reqObs).discard
      verify(resObs, times(1)).onCompleted()
      rejectedCalls shouldBe Map("permission-denied" -> 1L, "metadata-timeout" -> 2L)
    }

    "count pending connections closed with their member or with the pool" in withEnv() { env =>
      import env.*

      createUninitializedChannel(authenticatedMemberO = Some(member1)).value.discard
      createUninitializedChannel(authenticatedMemberO = Some(member2)).value.discard
      // Channels are not counted
      createAndInitializeChannel(channelId1, member1, member3).discard
      createAndInitializeChannel(channelId2, member2, member3).discard

      channelPool.closeChannels(Some(member1), waitForClosed = true)
      rejectedCalls shouldBe Map("pending-connection-closed" -> 1L)

      channelPool.close()
      rejectedCalls shouldBe Map("pending-connection-closed" -> 1L, "pool-closed" -> 1L)

      createUninitializedChannel().left.value shouldBe PoolClosed
      rejectedCalls shouldBe Map("pending-connection-closed" -> 1L, "pool-closed" -> 2L)
    }

    "not count calls that their member ends or that become channels" in withEnv() { env =>
      import env.*

      val (_, reqObs1) = createUninitializedChannel().value
      reqObs1.onCompleted()
      val (resObs2, reqObs2) = createUninitializedChannel().value
      reqObs2.onError(Status.CANCELLED.asRuntimeException())
      // gRPC ends a call that the client cancelled
      endCall(resObs2)
      createAndInitializeChannel(channelId1, member1, member2).discard
      createAndInitializeChannel(channelId1, member2, member1).discard
      checkMetrics(active = 1)

      channelPool.closeChannels(waitForClosed = true)
      checkMetrics()
      rejectedCalls shouldBe empty
    }

    "classify every error of the pool" in {
      val member = ParticipantId("member")
      Seq[(SequencerChannelInternalError, Option[String])](
        SequencerChannelInternalError.PoolCapacityExhausted -> Some("pool-capacity-exhausted"),
        SequencerChannelInternalError.MemberChannelsExhausted(member, PositiveInt.one) ->
          Some("member-channels-exhausted"),
        SequencerChannelInternalError.PermissionDenied("denied") -> Some("permission-denied"),
        SequencerChannelInternalError.InvalidRequest("invalid") -> Some("invalid-request"),
        SequencerChannelInternalError.PendingConnectionClosed -> Some("pending-connection-closed"),
        SequencerChannelInternalError.PoolClosed -> Some("pool-closed"),
        SequencerChannelInternalError.Unavailable("unavailable") -> None,
        SequencerChannelInternalError.Internal("internal") -> None,
      ).foreach { case (error, expectedLabel) =>
        GrpcSequencerChannelPool.rejectionReason(error).map(_.label) shouldBe expectedLabel
      }
    }
  }

  "GrpcSequencerChannelPool scheduled jobs" should {

    val channelTtl = PositiveFiniteDuration(10.minutes)

    "leave no scheduled jobs after a regular pool close" in withEnv(channelTtl = channelTtl) {
      env =>
        import env.*

        createUninitializedChannel().value
        createAndInitializeChannel(
          channelId1,
          member1,
          member2,
          memberTokenExpiresAt = Some(clock.now.add(5.minutes)),
        )
        createAndInitializeChannel(
          channelId1,
          member2,
          member1,
          memberTokenExpiresAt = Some(clock.now.add(5.minutes)),
        )
        checkMetrics(pending = 1, active = 1)
        // pending channel TTL + active channel TTL + 2 x member token expiry
        assertNumOfScheduledTasks(4)

        channelPool.close()

        // All channel jobs should be cancelled
        assertNumOfScheduledTasks(0)
    }

    "cancel the jobs of a channel whose close fails when the pool is closed" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (resObs, _) = createAndInitializeChannel(
        channelId1,
        member1,
        member2,
        memberTokenExpiresAt = Some(clock.now.add(5.minutes)),
      )
      checkMetrics(waiting = 1)
      // channel TTL + member token expiry
      assertNumOfScheduledTasks(2)

      // Completing the member's response stream fails, so the channel never reaches notifyClosed()
      // and the onClosed callbacks that cancel its jobs never run.
      doThrow(new IllegalStateException("Test exception")).when(resObs).onCompleted()

      loggerFactory.assertLogs(
        channelPool.close(),
        _.warningMessage should include(s"Failed to close channel $channelId1"),
      )

      // All channel jobs should be cancelled
      assertNumOfScheduledTasks(0)
    }

    "close every channel even if closing a pending connection fails" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (waitingObs, _) = createAndInitializeChannel(channelId1, member1, member2)
      val (pendingObs1, _) = createUninitializedChannel().value
      val (pendingObs2, _) = createUninitializedChannel().value
      checkMetrics(pending = 2, waiting = 1)
      // 2x pending channel TTL + waiting channel TTL
      assertNumOfScheduledTasks(3)

      doThrow(new IllegalStateException("Test exception")).when(pendingObs1).onCompleted()

      loggerFactory.assertLogs(
        channelPool.closeChannels(),
        _.warningMessage should include("Failed to close pending connection"),
      )

      // Other channels' streams should get completed
      verify(pendingObs2).onCompleted()
      verify(waitingObs).onCompleted()

      // All the channels were removed; the call that could not be closed keeps its slot
      checkMetrics(stalled = 1)
      endCall(pendingObs1)
      checkMetrics()

      // Because of the failure, the scheduled job for first pending channel was not cancelled
      assertNumOfScheduledTasks(1)

      // Closing the pool should remove the remaining orphaned job
      channelPool.close()
      assertNumOfScheduledTasks(0)
    }
  }

  "GrpcSequencerChannelPool TTL limits" should {

    val channelTtl = PositiveFiniteDuration(10.minutes)
    val pendingConnectionTtl = PositiveFiniteDuration(5.minutes)

    "close a pending connection once the pending connection TTL expires" in withEnv(
      maxMetadataWaitingTime = pendingConnectionTtl,
      channelTtl = channelTtl,
    ) { env =>
      import env.*

      val (resObs, _) = createUninitializedChannel().value
      checkMetrics(pending = 1)
      // job should be scheduled
      assertNumOfScheduledTasks(1)

      clock.advance(pendingConnectionTtl.underlying.plus(10.seconds).toJava)

      eventually(2.seconds) {
        // the member stream should be completed exactly once
        verify(resObs, times(1)).onCompleted()
      }
      // job should be removed from the queue
      assertNumOfScheduledTasks(0)
      // slot should be released
      checkMetrics(pending = 0)
    }

    "not close channel initialized before pending connection TTL timeout" in withEnv(
      maxMetadataWaitingTime = pendingConnectionTtl,
      channelTtl = channelTtl,
    ) { env =>
      import env.*

      val (resObs, reqObs) =
        createUninitializedChannel().value
      checkMetrics(pending = 1)
      assertNumOfScheduledTasks(1)

      val cantonNow = clock.now

      // 20s before pending connection expiration time
      clock.advanceTo(cantonNow.add(pendingConnectionTtl.underlying.minus(20.second)))
      checkMetrics(pending = 1)
      // pending connection TTL job should be added
      assertNumOfScheduledTasks(1)

      initializeChannel(channelId1)(resObs, reqObs)
      checkMetrics(waiting = 1)
      // Pending connection TTL job should be replaced with channel TTL job
      assertNumOfScheduledTasks(1)

      // 10s past pending connection expiration time while the channel is no longer in the pending state
      clock.advanceTo(cantonNow.add(pendingConnectionTtl.underlying.plus(10.second)))

      checkMetrics(waiting = 1)
      assertNumOfScheduledTasks(1)
      // member stream should not be completed
      verify(resObs, never).onCompleted()
    }

    "not attempt to close already completed pending channel if pending connection TTL is exceeded" in withEnv(
      maxMetadataWaitingTime = pendingConnectionTtl,
      channelTtl = channelTtl,
    ) { env =>
      import env.*

      val (resObs, reqObs) = createUninitializedChannel().value
      checkMetrics(pending = 1)
      assertNumOfScheduledTasks(1)

      reqObs.onCompleted()

      eventually(2.seconds) {
        verify(resObs, times(1)).onCompleted()
      }
      checkMetrics(pending = 0)
      // channel completion should cancel owned jobs
      assertNumOfScheduledTasks(0)
    }

    "not attempt to close already completed waiting channel if channel TTL is exceeded" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (resObs, reqObs) =
        createAndInitializeChannel(channelId1)
      checkMetrics(waiting = 1)
      // channel TTL
      assertNumOfScheduledTasks(1)

      reqObs.onCompleted()

      eventually(2.seconds) {
        verify(resObs, times(1)).onCompleted()
      }
      checkMetrics(waiting = 0)
      // channel completion should cancel owned jobs
      assertNumOfScheduledTasks(0)
    }

    "not attempt to close already completed active channel if channel TTL is exceeded" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (resObs1, reqObs1) = createAndInitializeChannel(
        channelId1,
        member1,
        member2,
      )
      val (resObs2, _) = createAndInitializeChannel(
        channelId1,
        member2,
        member1,
      )
      eventually(2.seconds) {
        channelPool.size shouldBe 1
      }
      checkMetrics(active = 1)
      // channel TTL
      assertNumOfScheduledTasks(1)

      reqObs1.onCompleted()

      eventually(2.seconds) {
        verify(resObs1, times(1)).onCompleted()
        verify(resObs2, times(1)).onCompleted()
      }
      checkMetrics(active = 0)
      channelPool.size shouldBe 0

      // channel completion should cancel owned jobs
      assertNumOfScheduledTasks(0)
    }

    "not attempt to close channel whose initialization fails if pending connection TTL is exceeded" in withEnv(
      maxActiveChannels = PositiveInt.one,
      maxMetadataWaitingTime = pendingConnectionTtl,
      channelTtl = channelTtl,
    ) { env =>
      import env.*

      val (_, initializedReqObs) = createAndInitializeChannel(channelId1, member1, member2)
      checkMetrics(waiting = 1)
      val (responseObserver, requestObserver) = createUninitializedChannel().value
      checkMetrics(pending = 1, waiting = 1)

      initializeChannel(channelId2, member1, member2, expectSuccess = false)(
        responseObserver,
        requestObserver,
      )
      eventually(2.seconds) {
        verify(responseObserver).onError(any[StatusRuntimeException])
      }
      checkMetrics(pending = 0, waiting = 1)

      initializedReqObs.onCompleted()
      checkMetrics(pending = 0, waiting = 0)

      assertNumOfScheduledTasks(0)
      clock.advance(pendingConnectionTtl.underlying.plus(1.second).toJava)

      verify(responseObserver, never).onCompleted()
    }

    "not attempt to close already closed pending channel if pending connection TTL is exceeded" in withEnv(
      maxMetadataWaitingTime = pendingConnectionTtl,
      channelTtl = channelTtl,
    ) { env =>
      import env.*

      val (resObs, _) = createUninitializedChannel().value
      checkMetrics(pending = 1)

      channelPool.closeChannels(waitForClosed = true)

      eventually(2.seconds) {
        verify(resObs, times(1)).onCompleted()
      }
      checkMetrics(pending = 0)

      reset(resObs)
      assertNumOfScheduledTasks(0)
      clock.advance(pendingConnectionTtl.underlying.plus(1.second).toJava)

      assertNumOfScheduledTasks(0)
      // member stream should not be completed for the second time
      verify(resObs, never).onCompleted()
    }

    "not attempt to close already closed waiting channel if channel TTL is exceeded" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (resObs, _) = createAndInitializeChannel(channelId1, member1, member2)
      checkMetrics(waiting = 1)

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      eventually(2.seconds) {
        verify(resObs, times(1)).onCompleted()
      }
      checkMetrics(waiting = 0)

      reset(resObs)
      assertNumOfScheduledTasks(0)
      clock.advance(channelTtl.underlying.plus(1.second).toJava)

      assertNumOfScheduledTasks(0)
      // member stream should not be completed for the second time
      verify(resObs, never).onCompleted()
      // Counted only under the reason that removed it first
      closedChannels shouldBe Map("member-disconnected" -> 1L)
    }

    "not attempt to close already closed active channel if channel TTL is exceeded" in withEnv(
      channelTtl = channelTtl
    ) { env =>
      import env.*

      val (resObs1, _) = createAndInitializeChannel(channelId1, member1, member2)
      val (resObs2, _) = createAndInitializeChannel(channelId1, member2, member1)
      checkMetrics(active = 1)
      channelPool.size shouldBe 1

      channelPool.closeChannels(Some(member1), waitForClosed = true)

      eventually(2.seconds) {
        verify(resObs1, times(1)).onCompleted()
        verify(resObs2, times(1)).onCompleted()
        channelPool.size shouldBe 0
      }
      checkMetrics(active = 0)

      reset(resObs1)
      reset(resObs2)
      assertNumOfScheduledTasks(0)

      clock.advance(channelTtl.underlying.plus(1.second).toJava)

      assertNumOfScheduledTasks(0)
      // member streams should not be completed for the second time
      verify(resObs1, never).onCompleted()
      verify(resObs2, never).onCompleted()
      // Counted only under the reason that removed it first
      closedChannels shouldBe Map("member-disconnected" -> 1L)
    }

    "close waiting channel once channel TTL is exceeded" in withEnv(channelTtl = channelTtl) {
      env =>
        import env.*

        val (resObs, _) = createAndInitializeChannel(channelId1, member1, member2)
        channelPool.size shouldBe 1

        clock.advance(channelTtl.underlying.plus(1.second).toJava)

        // The slot should be released
        checkMetrics()
        eventually(2.seconds) {
          // the member stream should be completed exactly once
          verify(resObs, times(1)).onCompleted()
          channelPool.size shouldBe 0
        }
        closedChannels shouldBe Map("channel-ttl-expired" -> 1L)
    }

    "close active channel once channel TTL is exceeded" in withEnv(channelTtl = channelTtl) { env =>
      import env.*

      val (resObs1, _) = createAndInitializeChannel(channelId1, member1, member2)
      val (resObs2, _) = createAndInitializeChannel(channelId1, member2, member1)
      channelPool.size shouldBe 1

      clock.advance(channelTtl.underlying.plus(1.second).toJava)

      // The slot should be released
      checkMetrics()
      eventually(2.seconds) {
        // both members' streams should be completed exactly once
        verify(resObs1, times(1)).onCompleted()
        verify(resObs2, times(1)).onCompleted()
        channelPool.size shouldBe 0
      }
      closedChannels shouldBe Map("channel-ttl-expired" -> 1L)
    }

    "measure the channel TTL from the first member's arrival" in withEnv(channelTtl = channelTtl) {
      env =>
        import env.*

        val startingTime = clock.now

        val (resObs1, _) = createAndInitializeChannel(channelId1, member1, member2)
        checkMetrics(waiting = 1)
        assertNumOfScheduledTasks(1)

        clock.advanceTo(startingTime.add(channelTtl.underlying).minusSeconds(10))
        checkMetrics(waiting = 1)
        assertNumOfScheduledTasks(1)

        // second member joins the channel 10s before its expiration time
        val (resObs2, _) = createAndInitializeChannel(channelId1, member2, member1)
        checkMetrics(active = 1)
        assertNumOfScheduledTasks(1)

        // now we move to 1s past the initial channel expiration time
        clock.advanceTo(startingTime.add(channelTtl.underlying).plusSeconds(1))

        // The slot should be released and connections closed ~11s after the second member joined
        checkMetrics()
        eventually(2.seconds) {
          // both members' streams should be completed exactly once
          verify(resObs1, times(1)).onCompleted()
          verify(resObs2, times(1)).onCompleted()
          channelPool.size shouldBe 0
        }
    }

  }

  "GrpcSequencerChannelPool flow control" should {
    "disable auto request and request messages explicitly" in withEnv() { env =>
      import env.*

      val (respObs1, reqObs1) = createUninitializedChannel().value
      verifyFlowControlSetup(respObs1)

      val (respObs2, reqObs2) = createUninitializedChannel().value
      verifyFlowControlSetup(respObs2)

      // First member initializes the channel
      initializeChannel(channelId1, member1, member2)(respObs1, reqObs1)
      // No extra demand on channel initialization
      verify(respObs1, times(1)).request(1)
      verify(respObs2, times(1)).request(1)

      // Second member joins the initialized channel
      initializeChannel(channelId1, member2, member1)(respObs2, reqObs2)
      // Demand messages once the second member joins and channel becomes active
      verify(respObs1, times(2)).request(1)
      verify(respObs2, times(2)).request(1)
    }

    "request the next message when the recipient becomes ready again" in withEnv() { env =>
      import env.*

      val (respObs1, reqObs1) = createUninitializedChannel(isReady = false).value
      val (respObs2, reqObs2) = createUninitializedChannel(isReady = false).value

      val respObs2OnReady = ArgCaptor[Runnable]
      verify(respObs2).setOnReadyHandler(respObs2OnReady.capture)

      // First member initializes channel
      initializeChannel(channelId1, member1, member2)(respObs1, reqObs1)
      // Second member joins the channel
      initializeChannel(channelId1, member2, member1)(respObs2, reqObs2)

      // Because respObs2 is not ready, no demand is issued when the channel becomes active.
      // Only the metadata request is recorded:
      verify(respObs1, times(1)).request(1)

      // respObs2 drains
      when(respObs2.isReady).thenReturn(true)
      respObs2OnReady.value.run()

      // respObs2 drained --> member1 may send again (request on respObs1).
      verify(respObs1, times(2)).request(1)

      // The requested message hasn't arrived yet, so a repeated onReady must not request again.
      respObs2OnReady.value.run()
      // Assert no new calls
      verify(respObs1, times(2)).request(1)

      // respObs1 was never ready, so respObs2 never gets demand beyond its metadata
      verify(respObs2, times(1)).request(1)

      // member1 sends a payload
      val dummyPayload: ByteString = ByteString.copyFromUtf8("hello")
      sendRequest(reqObs1) {
        channel.ConnectToSequencerChannelRequest.Payload(dummyPayload).toProtoV30
      }

      // respObs2.onNext called twice:
      // - the "connected to all endpoints" notification
      // - the forwarded payload
      verify(respObs2, times(2)).onNext(any[ConnectToSequencerChannelResponse])
      // Payload consumed and respObs2 ready -> member1 gets demand again
      verify(respObs1, times(3)).request(1)
    }

    "request the next message from the second member when the first member's stream drains" in withEnv() {
      env =>
        import env.*

        val (respObs1, reqObs1) = createUninitializedChannel(isReady = false).value
        val (respObs2, reqObs2) = createUninitializedChannel(isReady = false).value

        val respObs1OnReady = ArgCaptor[Runnable]
        verify(respObs1).setOnReadyHandler(respObs1OnReady.capture)

        // First member initializes the channel, second member joins
        initializeChannel(channelId1, member1, member2)(respObs1, reqObs1)
        initializeChannel(channelId1, member2, member1)(respObs2, reqObs2)

        // Neither stream is ready, so only the metadata requests are recorded
        verify(respObs1, times(1)).request(1)
        verify(respObs2, times(1)).request(1)

        // respObs1 drains --> member2 may send again (request on respObs2)
        when(respObs1.isReady).thenReturn(true)
        respObs1OnReady.value.run()
        verify(respObs2, times(2)).request(1)

        // The requested message hasn't arrived yet, so a repeated onReady must not request again
        respObs1OnReady.value.run()
        verify(respObs2, times(2)).request(1)

        // respObs2 was never ready, so member1 never gets demand beyond its metadata
        verify(respObs1, times(1)).request(1)

        // member2 sends a payload
        sendRequest(reqObs2) {
          channel.ConnectToSequencerChannelRequest
            .Payload(ByteString.copyFromUtf8("hello"))
            .toProtoV30
        }

        // respObs1.onNext called twice: "connected to all endpoints" + the forwarded payload
        verify(respObs1, times(2)).onNext(any[ConnectToSequencerChannelResponse])
        // Payload consumed and respObs1 ready -> member2 gets demand again
        verify(respObs2, times(3)).request(1)
    }

    "not request the next message from a member whose own call is cancelled" in withEnv() { env =>
      import env.*

      val (respObs1, reqObs1) = createUninitializedChannel().value
      val (respObs2, reqObs2) = createUninitializedChannel().value

      val respObs2OnReady = ArgCaptor[Runnable]
      verify(respObs2).setOnReadyHandler(respObs2OnReady.capture)

      initializeChannel(channelId1, member1, member2)(respObs1, reqObs1)
      initializeChannel(channelId1, member2, member1)(respObs2, reqObs2)

      // Both streams are ready: metadata request + demand on channel activation
      verify(respObs1, times(2)).request(1)
      verify(respObs2, times(2)).request(1)

      // member1's call gets cancelled
      when(respObs1.isCancelled).thenReturn(true)

      // member1's in-flight message arrives (clears the pending flag) and is still forwarded
      sendRequest(reqObs1) {
        channel.ConnectToSequencerChannelRequest
          .Payload(ByteString.copyFromUtf8("hello"))
          .toProtoV30
      }
      verify(respObs2, times(2)).onNext(any[ConnectToSequencerChannelResponse])

      // ... but no further demand is issued on the cancelled call
      verify(respObs1, times(2)).request(1)

      // Neither when the recipient's stream drains
      respObs2OnReady.value.run()
      verify(respObs1, times(2)).request(1)
    }
  }
}
