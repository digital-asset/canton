// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.service.channel

import com.digitalasset.base.error.utils.DecodedCantonError
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.crypto.provider.symbolic.SymbolicPureCrypto
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.sequencer.api.v30
import com.digitalasset.canton.sequencer.api.v30.{
  ConnectToSequencerChannelRequest,
  ConnectToSequencerChannelResponse,
  PingRequest,
  PingResponse,
}
import com.digitalasset.canton.sequencing.authentication.AuthenticationToken
import com.digitalasset.canton.sequencing.channel
import com.digitalasset.canton.sequencing.channel.errors.SequencerChannelErrors
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelMetadata,
}
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.IdentityContextHelper
import com.digitalasset.canton.synchronizer.sequencing.authentication.{
  MemberAuthenticationStore,
  StoredAuthenticationToken,
}
import com.digitalasset.canton.synchronizer.sequencing.service.AuthenticationCheck
import com.digitalasset.canton.synchronizer.sequencing.service.channel.SequencerChannelInternalError.PoolCapacityExhausted
import com.digitalasset.canton.time.{PositiveFiniteDuration, SimClock}
import com.digitalasset.canton.topology.{Member, ParticipantId}
import com.digitalasset.canton.tracing.SerializableTraceContext
import com.digitalasset.canton.util.ResourceUtil
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import io.grpc.stub.{ServerCallStreamObserver, StreamObserver}
import io.grpc.{Context, Status, StatusException, StatusRuntimeException}
import org.mockito.captor.ArgCaptor
import org.scalatest.Assertion
import org.scalatest.time.SpanSugar.convertIntToGrainOfTime
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import scala.concurrent.{Future, Promise}

class GrpcSequencerChannelServiceTest extends AnyWordSpec with BaseTest with HasExecutionContext {

  private class Env(
      authenticationCheck: AuthenticationCheck,
      maxActiveChannelsPerMember: PositiveInt,
  ) extends AutoCloseable {
    val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory = loggerFactory)
    val timeout = ProcessingTimeout()
    val member1 = ParticipantId("member-1")
    val member2 = ParticipantId("member-2")
    val channelId = SequencerChannelId.tryCreate("channel")
    val crypto = new SymbolicPureCrypto
    val authenticationStore = new MemberAuthenticationStore(PositiveInt.two, loggerFactory)
    val pool = new GrpcSequencerChannelPool(
      clock,
      authenticationStore,
      testedProtocolVersion,
      timeout,
      PositiveInt.one,
      maxActiveChannelsPerMember,
      PositiveFiniteDuration.tryOfMinutes(1),
      PositiveFiniteDuration.tryOfSeconds(10),
      SequencerMetrics.noop(getClass.getSimpleName).sequencerChannels,
      loggerFactory,
    )

    val service = new GrpcSequencerChannelService(
      authenticationCheck,
      pool,
      timeout,
      loggerFactory,
    )
    service.setMaxRequestSize(NonNegativeInt.tryCreate(1024))

    def createToken(member: Member): StoredAuthenticationToken = {
      val token = StoredAuthenticationToken(
        member,
        clock.now.plusSeconds(30),
        AuthenticationToken.generate(crypto),
        member.fingerprint,
      )
      authenticationStore.saveToken(token)
      token
    }

    def openConnection(tokenO: Option[StoredAuthenticationToken] = None): (
        StreamObserver[ConnectToSequencerChannelRequest],
        ServerCallStreamObserver[ConnectToSequencerChannelResponse],
    ) = {
      val respObserver = mock[ServerCallStreamObserver[ConnectToSequencerChannelResponse]]
      // gRPC ends the call as soon as the service closes it, as for a client that reads everything
      val callEnd = Promise[Unit]()
      doAnswer(() => callEnd.trySuccess(()).discard).when(respObserver).onCompleted()
      doAnswer((_: Throwable) => callEnd.trySuccess(()).discard)
        .when(respObserver)
        .onError(any[Throwable])
      val context = Context
        .current()
        .withValue(IdentityContextHelper.storedAuthenticationTokenContextKey, tokenO)
        .withValue(IdentityContextHelper.storedMemberContextKey, tokenO.map(_.member))
        .withValue(GrpcSequencerChannelCallEnd.Key, callEnd.future)
      (context.call(() => service.connectToSequencerChannel(respObserver)), respObserver)
    }

    def ping(memberO: Option[Member] = None): Future[PingResponse] =
      Context
        .current()
        .withValue(IdentityContextHelper.storedMemberContextKey, memberO)
        .call(() => service.ping(PingRequest()))

    def verifyFlowControlSetup(
        obs: ServerCallStreamObserver[v30.ConnectToSequencerChannelResponse]
    ): Unit = {
      verify(obs).disableAutoRequest()
      verify(obs).setOnReadyHandler(any[Runnable])
      // request for metadata (triggered by GrpcSequencerChannelFlowControl.install)
      verify(obs).request(1)
    }

    override def close(): Unit = pool.close()
  }

  private def withEnv[A](
      authenticationCheck: AuthenticationCheck = AuthenticationCheck.Disabled,
      maxActiveChannelsPerMember: PositiveInt = PositiveInt.MaxValue,
  )(test: Env => A): A =
    ResourceUtil
      .withResource(new Env(authenticationCheck, maxActiveChannelsPerMember))(test)

  private def expectPoolCapacityExhausted(response: Future[PingResponse]): Assertion =
    inside(response.failed.futureValue) { case err: StatusRuntimeException =>
      err.getStatus.getCode shouldBe Status.Code.ABORTED
      DecodedCantonError
        .fromStatusRuntimeException(err)
        .value
        .code
        .id shouldBe SequencerChannelErrors.PoolCapacityExhausted.id
    }

  "GrpcSequencerChannelService.connectToSequencerChannel" should {

    "disconnect only a revoked member's pending connections" in
      withEnv(AuthenticationCheck.AuthenticationToken) { env =>
        import env.*

        val (_, response1) = openConnection(Some(createToken(member1)))
        verifyFlowControlSetup(response1)

        val (_, response2) = openConnection(Some(createToken(member2)))
        verifyFlowControlSetup(response2)

        authenticationStore.invalidateMember(member1)
        service.disconnectMember(member1)

        verify(response1).onCompleted()
        verifyNoMoreInteractions(response1, response2)
        pool.numOfPendingConnections shouldBe 1
        pool.numOfAvailableSlots shouldBe 1
        clock.numberOfScheduledTasks shouldBe 1
      }

    "reject a revoked token for both new and pending connections" in
      withEnv(AuthenticationCheck.AuthenticationToken) { env =>
        import env.*

        val token = createToken(member1)
        val (request, response) = openConnection(Some(token))
        verifyFlowControlSetup(response)

        authenticationStore.invalidateMember(member1)

        val (_, rejectedResponse) = loggerFactory.assertLogs(
          openConnection(Some(token)),
          _.warningMessage should include("Authentication token has expired or been revoked"),
        )
        verify(rejectedResponse).onError(
          argThat[StatusException](_.getStatus.getCode == Status.Code.PERMISSION_DENIED)
        )
        pool.numOfPendingConnections shouldBe 1
        pool.numOfAvailableSlots shouldBe 1

        val metadata = SequencerChannelMetadata(channelId, member1, member2, testedProtocolVersion)
        loggerFactory.assertLogs(
          request.onNext(
            ConnectToSequencerChannelRequest(
              channel.ConnectToSequencerChannelRequest.Metadata(metadata).toProtoV30,
              Some(SerializableTraceContext(traceContext).toProtoV30),
            )
          ),
          _.warningMessage should include("Authentication token has expired or been revoked"),
        )

        verify(response).onError(
          argThat[StatusRuntimeException](_.getStatus.getCode == Status.Code.PERMISSION_DENIED)
        )
        verifyNoMoreInteractions(response)
        pool.size shouldBe 0
        pool.numOfPendingConnections shouldBe 0
        pool.numOfAvailableSlots shouldBe 2
        clock.numberOfScheduledTasks shouldBe 0
      }
  }

  "GrpcSequencerChannelService.connectToSequencerChannel" should {

    "set up manual flow control and request the metadata message" in withEnv() { env =>
      import env.*

      val (_, observerMock) = openConnection()

      verifyFlowControlSetup(observerMock)
      verifyNoMoreInteractions(observerMock)
    }

    "reject a call whose end gRPC does not report, before it takes a slot" in withEnv() { env =>
      import env.*

      val respObserver = mock[ServerCallStreamObserver[ConnectToSequencerChannelResponse]]
      loggerFactory.assertLogs(
        service.connectToSequencerChannel(respObserver),
        _.warningMessage should include("The end of the sequencer channel call is not tracked"),
      )

      verify(respObserver).onError(
        argThat[StatusException](_.getStatus.getCode == Status.Code.INTERNAL)
      )
      verifyNoMoreInteractions(respObserver)
      pool.numOfAvailableSlots shouldBe 2
    }

    "close a call beyond the pool's capacity once and log the rejection at INFO" in withEnv(
      AuthenticationCheck.AuthenticationToken
    ) { env =>
      import env.*

      openConnection(Some(createToken(member1)))
      openConnection(Some(createToken(member2)))
      val (_, rejected) =
        loggerFactory.assertLogsSeq(SuppressionRule.LevelAndAbove(Level.INFO))(
          openConnection(Some(createToken(member1))),
          entries =>
            inside(entries) { case Seq(entry) =>
              entry.infoMessage should include(PoolCapacityExhausted.message)
              entry.infoMessage should include(member1.toString)
              entry.infoMessage should include(s"Calls held by: $member1=1, $member2=1")
            },
        )
      val error = ArgCaptor[StatusException]
      verify(rejected).onError(error.capture)
      error.value.getStatus.getCode shouldBe Status.Code.ABORTED
      // The holders are confidential: they must not reach the member
      Seq(Option(error.value.getStatus.getDescription), Option(error.value.getTrailers)).flatten
        .map(_.toString)
        .foreach { sent =>
          sent should not include member2.toString
          sent should not include "Calls held"
        }
    }

  }

  "GrpcSequencerChannelService.ping" should {

    "return successful response" in withEnv() { env =>
      import env.*

      assert(pool.numOfAvailableSlots > 0)
      ping().futureValue shouldBe PingResponse()
    }

    "fail with the PoolCapacityExhausted canton error when the pool is full" in withEnv() { env =>
      import env.*

      openConnection()
      openConnection()

      eventually(2.seconds) {
        pool.numOfAvailableSlots shouldBe 0
      }

      expectPoolCapacityExhausted(ping())
    }

    "fail with the PoolCapacityExhausted canton error when the member has no free slot" in
      withEnv(
        AuthenticationCheck.AuthenticationToken,
        maxActiveChannelsPerMember = PositiveInt.one,
      ) { env =>
        import env.*

        openConnection(Some(createToken(member1)))
        pool.numOfAvailableSlots shouldBe 1

        // The pool has a free slot, but member1 does not
        expectPoolCapacityExhausted(ping(Some(member1)))
        ping(Some(member2)).futureValue shouldBe PingResponse()
        pool.numOfAvailableSlots shouldBe 1
      }
  }

}
