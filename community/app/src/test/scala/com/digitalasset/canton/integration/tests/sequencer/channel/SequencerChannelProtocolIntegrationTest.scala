// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.sequencer.channel

import cats.data.EitherT
import cats.syntax.either.*
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.console.InstanceReference
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.lifecycle.FutureUnlessShutdown
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.logging.NamedLoggerFactory
import com.digitalasset.canton.logging.SuppressingLogger.LogEntryOptionality
import com.digitalasset.canton.protocol.DynamicSynchronizerParameters
import com.digitalasset.canton.sequencing.client.channel.SequencerChannelProtocolProcessor
import com.digitalasset.canton.sequencing.protocol.channel.{
  SequencerChannelId,
  SequencerChannelSessionKey,
  SequencerChannelSessionKeyAck,
}
import com.digitalasset.canton.topology.PhysicalSynchronizerId
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{EitherTUtil, MonadUtil}
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import scala.annotation.nowarn
import scala.collection.mutable
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.chaining.scalaUtilChainingOps

/** Objective: Test sequencer channels with variously behaving test sequencer protocol processors.
  *
  * Also covers the sequencer channel backpressure end-to-end: slow receiving participants (whose
  * payload handlers block) must not lead to lost, reordered or stuck messages, and must not affect
  * the responsiveness of the sequencer or other channels. The exact flow control invariants of the
  * sequencer are verified by `GrpcSequencerChannelBackpressureTest`.
  *
  * Setup:
  *   - 2 participants connecting to each other via sequencer channels
  *   - 1 sequencer
  */
@nowarn("msg=match may not be exhaustive")
sealed trait SequencerChannelProtocolIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with SequencerChannelProtocolTestExecHelpers {
  registerPlugin(new UseBftSequencer(loggerFactory))

  /** Number of payloads in a burst. In total (~9.6 MiB) far beyond the HTTP/2 flow control windows
    * between the sequencer and the participants, so that backpressure kicks in.
    */
  private val BurstSize = 300
  private val BurstPayloadSize = 32 * 1024
  private val BurstSeed = 42L

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2S1M1_Manual
      .withNetworkBootstrap { implicit env =>
        import env.*
        new NetworkBootstrapper(
          NetworkTopologyDescription(
            synchronizerAlias = daName,
            synchronizerOwners = Seq[InstanceReference](mediator1),
            synchronizerThreshold = PositiveInt.one,
            sequencers = Seq(sequencer1),
            mediators = Seq(mediator1),
          )
        )
      }
      .withSetup { implicit env =>
        import env.*
        participants.local.foreach(_.start())
        participants.local.synchronizers.connect_local(sequencer1, daName)
      }

  "Participants able to perform empty conversation via sequencer channel" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val Seq(client1, client2) = Seq(participant1, participant2).map(
        _.testing.state_inspection
          .getSequencerChannelClient(daId)
          .getOrElse(fail("Cannot find client"))
      )

      clue("Both sequencer channel clients can ping the sequencer") {
        asyncExec("ping1")(client1.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))
        asyncExec("ping2")(client2.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))
      }

      val channelId = SequencerChannelId.tryCreate("empty channel")
      val testProcessor1 = new TestProcessor(daId)
      val testProcessor2 = new TestProcessor(daId)

      val recorder1 =
        new TestRecorder(participant1, daId, staticSynchronizerParameters1)
      val recorder2 =
        new TestRecorder(participant2, daId, staticSynchronizerParameters1)

      clue("Channel connected between P1 and P2") {
        exec("connectToSequencerChannel1")(
          client1.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant2.id,
            testProcessor1,
            isSessionKeyOwner = true,
            recorder1.timestamp,
            Some(recorder1.recordSentMessage),
          )
        )

        exec("connectToSequencerChannel2")(
          client2.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant1.id,
            testProcessor2,
            isSessionKeyOwner = false,
            recorder2.timestamp,
            Some(recorder2.recordSentMessage),
          )
        )

        eventually() {
          testProcessor1.isChannelConnected shouldBe true
          testProcessor2.isChannelConnected shouldBe true
        }
      }

      clue("Assert asymmetrically encrypted session key sent from P1 to P2") {
        val sessionKeyMessages = recorder1.fetchSessionKeyMessages
        sessionKeyMessages should have size 1
        sessionKeyMessages.head should matchPattern {
          case SequencerChannelSessionKey(enc, _) if enc.ciphertext.size() > 0 =>
        }
      }

      clue("Assert session key acknowledgement sent from P2 to P1") {
        val sessionKeyAcks = recorder2.fetchSessionKeyAcks
        sessionKeyAcks should have size 1
        sessionKeyAcks.head should matchPattern { case SequencerChannelSessionKeyAck() =>
        }
      }

      clue("Channel completed on P1 and P2") {
        asyncExec("complete channel")(testProcessor1.sendTestCompleted("complete channel"))

        eventually() {
          testProcessor1.hasChannelCompleted shouldBe true
          testProcessor2.hasChannelCompleted shouldBe true
        }
      }
  }

  "Participants receive each other's messages via sequencer channel" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val Seq(client1, client2) = Seq(participant1, participant2).map(
        _.testing.state_inspection
          .getSequencerChannelClient(daId)
          .getOrElse(fail("Cannot find client"))
      )

      val messagesReceivedP1 = mutable.Buffer[String]()
      val responsesReceivedP2 = mutable.Buffer[String]()

      val channelId = SequencerChannelId.tryCreate("exchange messages channel")
      val testProcessor1 = new TestProcessor(daId) {
        override def handlePayload(payload: ByteString)(implicit
            traceContext: TraceContext
        ): EitherT[FutureUnlessShutdown, String, Unit] = {
          val str = payload.toStringUtf8
          messagesReceivedP1 += str
          val response = ByteString.copyFromUtf8(s"Response to \"$str\"")
          sendTestPayload(s"responding to \"$str\"", response)
        }
      }
      val testProcessor2 = new TestProcessor(daId) {
        override def handlePayload(payload: ByteString)(implicit
            traceContext: TraceContext
        ): EitherT[FutureUnlessShutdown, String, Unit] = {
          val str = payload.toStringUtf8
          responsesReceivedP2 += str
          EitherTUtil.unitUS
        }
      }

      val stringMessageFromP2ToP1 = 1 to 3 map (i => s"message $i")
      val messagesFromP2ToP1 = stringMessageFromP2ToP1 map ByteString.copyFromUtf8

      val recorder1 = new TestRecorder(participant1, daId, staticSynchronizerParameters1)
      val recorder2 = new TestRecorder(participant2, daId, staticSynchronizerParameters1)

      clue("Channel connected between P1 and P2") {
        exec("connectToSequencerChannel1")(
          client1.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant2.id,
            testProcessor1,
            isSessionKeyOwner = true,
            recorder1.timestamp,
            Some(recorder1.recordSentMessage),
          )
        )

        exec("connectToSequencerChannel2")(
          client2.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant1.id,
            testProcessor2,
            isSessionKeyOwner = false,
            recorder2.timestamp,
            Some(recorder2.recordSentMessage),
          )
        )

        eventually() {
          testProcessor1.isChannelConnected shouldBe true
          testProcessor2.isChannelConnected shouldBe true
        }
      }

      clue("Payload messages sent from P2 to P1") {
        messagesFromP2ToP1.foreach { message =>
          asyncExec("send payload")(testProcessor2.sendTestPayload("send payload", message))
        }
      }

      clue("Assert encrypted payload messages") {
        val sessionKeyMessage = recorder1.fetchSessionKeyMessages.head
        val eventualSessionKey = recorder2.extractSessionKey(sessionKeyMessage)
        val sessionKey = eventualSessionKey.futureValueUS.value

        val payloadStringMessages = recorder2.convertPayloadMessagesToString(sessionKey)
        payloadStringMessages should have size 3
        payloadStringMessages shouldEqual stringMessageFromP2ToP1
      }

      clue("Received all messages on P1")(
        eventually() {
          messagesReceivedP1.toSeq shouldBe stringMessageFromP2ToP1
          responsesReceivedP2.toSeq shouldBe stringMessageFromP2ToP1.map(str =>
            s"Response to \"$str\""
          )
        }
      )

      clue("Channel completed on P1 and P2") {
        asyncExec("complete channel")(testProcessor1.sendTestCompleted("complete channel"))

        eventually() {
          testProcessor1.hasChannelCompleted shouldBe true
          testProcessor2.hasChannelCompleted shouldBe true
        }
      }
  }

  "Payload exceeding the channel's size limits is rejected before it is sent" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      // The sequencer limits inbound gRPC messages, including sequencer channel messages, to the
      // `maxRequestSize` it reads when it starts, and reports that limit to the channel members.
      // This sequencer started uninitialized, so it uses the default value. The same value bounds
      // the size of a payload after decompression.
      val maxMessageSize = DynamicSynchronizerParameters.defaultMaxRequestSize.unwrap
      sequencer1.config.publicApi.overrideMaxRequestSize shouldBe None
      sequencer1.topology.synchronizer_parameters
        .get_dynamic_synchronizer_parameters(daId)
        .maxRequestSize
        .unwrap shouldBe maxMessageSize

      val Seq(client1, client2) = Seq(participant1, participant2).map(
        _.testing.state_inspection
          .getSequencerChannelClient(daId)
          .getOrElse(fail("Cannot find client"))
      )

      val recorder1 = new TestRecorder(participant1, daId, staticSynchronizerParameters1)
      val recorder2 = new TestRecorder(participant2, daId, staticSynchronizerParameters1)

      // Random bytes do not shrink when the channel compresses the payload.
      def randomPayload(size: Int): ByteString =
        ByteString.copyFrom(scala.util.Random.nextBytes(size))

      val received = Promise[ByteString]()
      val sender = new TestProcessor(daId)
      val receiver = new TestProcessor(daId) {
        override def handlePayload(payload: ByteString)(implicit
            traceContext: TraceContext
        ): EitherT[FutureUnlessShutdown, String, Unit] = {
          received.trySuccess(payload).discard
          EitherTUtil.unitUS
        }
      }

      clue("Channel connected between P1 and P2") {
        val channelId = SequencerChannelId.tryCreate("size limits channel")
        exec("connectToSequencerChannel1")(
          client1.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant2.id,
            sender,
            isSessionKeyOwner = true,
            recorder1.timestamp,
          )
        )
        exec("connectToSequencerChannel2")(
          client2.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            participant1.id,
            receiver,
            isSessionKeyOwner = false,
            recorder2.timestamp,
          )
        )
        eventually() {
          sender.isChannelConnected shouldBe true
          receiver.isChannelConnected shouldBe true
        }
      }

      clue("P1 cannot send a payload above the limit after decompression") {
        sender
          .sendTestPayload("payload above decompression limit", randomPayload(maxMessageSize + 1))
          .value
          .futureValueUS
          .left
          .value should include(
          s"${maxMessageSize + 1} bytes, above the limit of $maxMessageSize bytes that the receiving member decompresses"
        )
      }

      clue("P1 cannot send a payload whose request exceeds the sequencer's limit") {
        // Compression, encryption and the request message add a few hundred bytes to the payload.
        sender
          .sendTestPayload("payload above sequencer limit", randomPayload(maxMessageSize))
          .value
          .futureValueUS
          .left
          .value should include(
          s"above the sequencer's message size limit of $maxMessageSize bytes"
        )
      }

      clue("The channel stays connected and delivers a payload just below the limit") {
        sender.hasChannelBeenDisconnected shouldBe false
        receiver.hasChannelBeenDisconnected shouldBe false

        val nearLimitPayload = randomPayload(maxMessageSize - 1024)
        asyncExec("send near-limit payload")(
          sender.sendTestPayload("send near-limit payload", nearLimitPayload)
        )
        (received.future.futureValue == nearLimitPayload) shouldBe true

        asyncExec("complete channel")(sender.sendTestCompleted("complete channel"))
        eventually() {
          sender.hasChannelCompleted shouldBe true
          receiver.hasChannelCompleted shouldBe true
        }
      }

      clue("The sequencer remains available") {
        participant1.health.ping(participant2)
      }
  }

  "Participant can cancel channel when connection takes too long" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      val channelClient = participant1.testing.state_inspection
        .getSequencerChannelClient(daId)
        .getOrElse(fail("Cannot find client"))

      val channelId = SequencerChannelId.tryCreate("canceled channel")
      val testProcessor1 = new TestProcessor(daId)
      val recorder1 = new TestRecorder(participant1, daId, staticSynchronizerParameters1)

      exec("connect channel to be canceled")(
        channelClient.connectToSequencerChannel(
          sequencer1.id,
          channelId,
          participant2.id,
          testProcessor1,
          isSessionKeyOwner = true,
          recorder1.timestamp,
        )
      )

      val serverSideCancelMessage = "CANCELLED: client cancelled"
      loggerFactory.assertLogsUnorderedOptional(
        asyncExec("Cancel channel")(
          testProcessor1.sendTestError("Channel took too long to connect")
        ),
        (
          LogEntryOptionality.Required,
          entry => {
            entry.loggerName should include("SequencerChannelClientEndpoint")
            entry.warningMessage should include("Channel took too long to connect")
          },
        ),
        // Since the test does not wait for the sequencer channel to be initialized on the sequencer service,
        // the cancellation by the client might flakily arrive at the sequencer server before the channel is initialized.
        (
          LogEntryOptionality.Optional,
          entry => {
            entry.loggerName should include("GrpcSequencerChannelPool")
            entry.warningMessage should include(
              s"Request stream error $serverSideCancelMessage before initialization."
            )
          },
        ),
        // But normally the channel message handler warns that the client cancelled the request.
        (
          LogEntryOptionality.Optional,
          entry => {
            entry.loggerName should include("GrpcSequencerChannelMemberMessageHandler")
            entry.warningMessage should include(
              s"Member message handler received error \"$serverSideCancelMessage\"."
            )
          },
        ),
      )
  }

  "Participant can reuse channel processor for multiple connections" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*
      val channelClient = participant1.testing.state_inspection
        .getSequencerChannelClient(daId)
        .getOrElse(fail("Cannot find client"))

      val testProcessor = new TestProcessor(daId)
      val timestamp =
        (new TestRecorder(participant1, daId, staticSynchronizerParameters1)).timestamp

      exec("connect processor the first time")(
        channelClient.connectToSequencerChannel(
          sequencer1.id,
          SequencerChannelId.tryCreate("reuse processor channel1"),
          participant2.id,
          testProcessor,
          isSessionKeyOwner = true,
          timestamp,
        )
      )

      asyncExec("Complete channel")(
        testProcessor.sendTestCompleted("Close channel before fully connected")
      )
      clue("Channel completed on P1 and P2") {
        eventually() {
          testProcessor.hasChannelCompleted shouldBe true
        }
      }

      exec("connect processor the second time")(
        channelClient.connectToSequencerChannel(
          sequencer1.id,
          SequencerChannelId.tryCreate("reuse processor channel2"),
          participant2.id,
          testProcessor,
          isSessionKeyOwner = true,
          timestamp,
        )
      )

      asyncExec("Complete channel2")(
        testProcessor.sendTestCompleted("Close channel before fully connected")
      )
      clue("Channel2 completed on P1 and P2") {
        eventually() {
          testProcessor.hasChannelCompleted shouldBe true
        }
      }
  }

  "Slow receiving participant does not lose or reorder a burst sent via sequencer channel" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val Seq(client1, client2) = Seq(participant1, participant2).map(
        _.testing.state_inspection
          .getSequencerChannelClient(daId)
          .getOrElse(fail("Cannot find client"))
      )

      val gate = Promise[Unit]()
      val testProcessor1 = new TestProcessor(daId)
      val testProcessor2 = new GatedTestProcessor(daId, gate)
      val payloads = burstPayloads(BurstSize)

      try {
        connectPair(
          SequencerChannelId.tryCreate("backpressure channel"),
          testProcessor1,
          testProcessor2,
        )

        // The participant's channel client writes regardless of the readiness of the stream,
        // so P1 floods the sequencer, which has to backpressure P1 as P2 is not reading.
        clue("P1 sends a burst of payloads to P2") {
          payloads.zipWithIndex.foreach { case (payload, i) =>
            asyncExec(s"send payload $i")(
              testProcessor1.sendTestPayload(s"send payload $i", payload)
            )
          }
        }

        clue("P2's handler is blocked on the first payload") {
          eventually() {
            testProcessor2.received should have size 1
          }
          always(durationOfSuccess = 1.second) {
            testProcessor2.received should have size 1
          }
        }

        clue("The sequencer stays responsive while the channel is stalled") {
          asyncExec("ping1")(client1.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))
          asyncExec("ping2")(client2.ping(sequencer1.id, ignorePoolCapacityExhaustion = false))
          exchangeMessagesOnSideChannel(SequencerChannelId.tryCreate("backpressure side channel"))
        }
      } finally {
        // Never leave a participant's channel client blocked, even if the test fails
        gate.trySuccess(()).discard
      }

      clue("P2 receives the entire burst in order once its payload handler is unblocked") {
        assertReceivedInOrder(testProcessor2, payloads)
      }

      completeChannel(testProcessor1, testProcessor2)
  }

  "Slow participants flooding each other via sequencer channel do not deadlock" onlyRunWithOrGreaterThan ProtocolVersion.v38 in {
    implicit env =>
      import env.*

      val gate1 = Promise[Unit]()
      val gate2 = Promise[Unit]()
      val testProcessor1 = new GatedTestProcessor(daId, gate1)
      val testProcessor2 = new GatedTestProcessor(daId, gate2)
      val payloads = burstPayloads(BurstSize / 2)

      try {
        connectPair(
          SequencerChannelId.tryCreate("bidirectional backpressure"),
          testProcessor1,
          testProcessor2,
        )

        clue("P1 and P2 send bursts of payloads to each other") {
          payloads.zipWithIndex.foreach { case (payload, i) =>
            asyncExec(s"P1 sends payload $i")(
              testProcessor1.sendTestPayload(s"send payload $i", payload)
            )
          }
          payloads.zipWithIndex.foreach { case (payload, i) =>
            asyncExec(s"P2 sends payload $i")(
              testProcessor2.sendTestPayload(s"send payload $i", payload)
            )
          }
        }

        clue("Neither participant receives further payloads while its payload handler is blocked") {
          eventually() {
            testProcessor1.received should have size 1
            testProcessor2.received should have size 1
          }
          always(durationOfSuccess = 1.second) {
            testProcessor1.received should have size 1
            testProcessor2.received should have size 1
          }
        }
      } finally {
        gate1.trySuccess(()).discard
        gate2.trySuccess(()).discard
      }

      clue("Both participants receive the entire burst in order once unblocked") {
        assertReceivedInOrder(testProcessor1, payloads)
        assertReceivedInOrder(testProcessor2, payloads)
      }

      completeChannel(testProcessor1, testProcessor2)
  }

  /** Connects P1 (session key owner) and P2 via the given channel and waits until both are
    * connected.
    */
  private def connectPair(
      channelId: SequencerChannelId,
      processor1: TestProcessor,
      processor2: TestProcessor,
  )(implicit env: TestConsoleEnvironment): Unit = {
    import env.*

    clue(s"Channel $channelId connected between P1 and P2") {
      Seq(
        (participant1, participant2, processor1, true),
        (participant2, participant1, processor2, false),
      ).foreach { case (participant, peer, processor, isSessionKeyOwner) =>
        val client = participant.testing.state_inspection
          .getSequencerChannelClient(daId)
          .getOrElse(fail(s"Cannot find client of ${participant.name}"))
        exec(s"connectToSequencerChannel ${participant.name}")(
          client.connectToSequencerChannel(
            sequencer1.id,
            channelId,
            peer.id,
            processor,
            isSessionKeyOwner = isSessionKeyOwner,
            new TestRecorder(participant, daId, staticSynchronizerParameters1).timestamp,
          )
        )
      }

      eventually() {
        processor1.isChannelConnected shouldBe true
        processor2.isChannelConnected shouldBe true
      }
    }
  }

  private def completeChannel(processor1: TestProcessor, processor2: TestProcessor): Unit =
    clue("Channel completed on P1 and P2") {
      asyncExec("complete channel")(processor1.sendTestCompleted("complete channel"))
      eventually() {
        processor1.hasChannelCompleted shouldBe true
        processor2.hasChannelCompleted shouldBe true
      }
    }

  /** Exchanges a few messages on a fresh channel between P1 and P2 and completes it. */
  private def exchangeMessagesOnSideChannel(
      channelId: SequencerChannelId
  )(implicit env: TestConsoleEnvironment): Unit = {
    import env.*

    val received = new ConcurrentLinkedQueue[String]()
    val sideProcessor1 = new TestProcessor(daId)
    val sideProcessor2 = new TestProcessor(daId) {
      override def handlePayload(payload: ByteString)(implicit
          traceContext: TraceContext
      ): EitherT[FutureUnlessShutdown, String, Unit] = {
        received.add(payload.toStringUtf8).discard
        EitherTUtil.unitUS
      }
    }
    val messages = (1 to 3).map(i => s"side channel message $i")

    connectPair(channelId, sideProcessor1, sideProcessor2)
    messages.foreach(message =>
      asyncExec("send side channel payload")(
        sideProcessor1.sendTestPayload(
          "send side channel payload",
          ByteString.copyFromUtf8(message),
        )
      )
    )
    eventually() {
      received.asScala.toSeq shouldBe messages
    }
    completeChannel(sideProcessor1, sideProcessor2)
  }

  private def assertReceivedInOrder(processor: GatedTestProcessor, sent: Seq[ByteString]): Unit = {
    eventually(timeUntilSuccess = 60.seconds) {
      processor.received.map(burstPayloadIndex) shouldBe sent.indices
    }
    // Compare the contents without dumping megabytes of payloads into a failure message
    processor.received.zip(sent).count { case (received, expected) =>
      received != expected
    } shouldBe 0
  }

  /** Incompressible payloads (the channel client compresses payloads before encrypting them), each
    * starting with its index.
    */
  private def burstPayloads(count: Int): Seq[ByteString] = {
    val random = new scala.util.Random(BurstSeed)
    (0 until count).map { i =>
      val bytes = new Array[Byte](BurstPayloadSize)
      random.nextBytes(bytes)
      // Put the index at the beginning of the payload
      ByteBuffer.wrap(bytes).putInt(0, i).discard
      ByteString.copyFrom(bytes)
    }
  }

  private def burstPayloadIndex(payload: ByteString): Int =
    payload.substring(0, 4).asReadOnlyByteBuffer().getInt

  /** Test processor whose payload handler records the payload and then blocks until the gate is
    * opened.
    *
    * As the channel client blocks its gRPC callback until a message is fully handled, no further
    * payloads are delivered to it (and HTTP/2 flow control then backpressures the sequencer) while
    * the gate is closed.
    */
  private class GatedTestProcessor(
      synchronizerId: PhysicalSynchronizerId,
      gate: Promise[Unit],
  )(implicit override val executionContext: ExecutionContext)
      extends TestProcessor(synchronizerId)(executionContext) {
    private val receivedPayloads = new ConcurrentLinkedQueue[ByteString]()

    def received: Seq[ByteString] = receivedPayloads.asScala.toSeq

    override def handlePayload(payload: ByteString)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = {
      receivedPayloads.add(payload).discard
      // Blocks until the gate gets open
      EitherT.right[String](FutureUnlessShutdown.outcomeF(gate.future))
    }
  }

  private class TestProcessor(
      protected val psid: PhysicalSynchronizerId,
      initialPayloads: Seq[ByteString] = Seq.empty,
  )(implicit val executionContext: ExecutionContext)
      extends SequencerChannelProtocolProcessor {
    override def onConnected()(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = for {
      _ <- super.onConnected()
      _ <- MonadUtil.sequentialTraverse_(initialPayloads)(sendPayload("initial payload", _))
    } yield ()

    override def handlePayload(payload: ByteString)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = {
      logger.info(s"Received payload of size ${payload.size}")
      EitherTUtil.unitUS
    }

    def sendTestPayload(operation: String, payload: ByteString)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = sendPayload(operation, payload)

    def sendTestCompleted(status: String)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = sendCompleted(status)

    def sendTestError(error: String)(implicit
        traceContext: TraceContext
    ): EitherT[FutureUnlessShutdown, String, Unit] = sendError(error)

    override def onDisconnected(status: Either[String, Unit])(implicit
        traceContext: TraceContext
    ): Boolean =
      super
        .onDisconnected(status)
        .tap(_ =>
          status.swap.foreach(err => logger.warn(s"TestProcessor disconnected with error: $err"))
        )

    override protected def timeouts: ProcessingTimeout =
      SequencerChannelProtocolIntegrationTest.this.timeouts

    override protected def loggerFactory: NamedLoggerFactory =
      SequencerChannelProtocolIntegrationTest.this.loggerFactory
  }
}

trait SequencerChannelProtocolTestExecHelpers {
  this: BaseTest =>

  protected def asyncExec[A](
      operation: String
  )(code: => EitherT[FutureUnlessShutdown, String, A]): A =
    clue(operation)(code.futureValueUS.value)

  protected def exec[A](operation: String)(
      code: => EitherT[FutureUnlessShutdown, String, A]
  ): A =
    code.value.futureValueUS
      .valueOr(err => fail(s"Error during $operation: $err"))

  protected def execWithError[A](operation: String)(
      code: => EitherT[FutureUnlessShutdown, String, A]
  ): String =
    code.value.futureValueUS.swap
      .getOrElse(fail(s"Operation $operation expected to fail, but succeeded"))
}

class SequencerChannelProtocolIntegrationTestPostgres
    extends SequencerChannelProtocolIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
}
