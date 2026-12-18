// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc

import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.canton.ProtocolVersionChecksAnyWordSpec
import com.digitalasset.canton.concurrent.DirectExecutionContext
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.lifecycle.PromiseUnlessShutdown
import com.digitalasset.canton.logging.LogEntry
import com.digitalasset.canton.synchronizer.metrics.{SequencerHistograms, SequencerMetrics}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.SequencerNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.ModuleRef
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.BftOrderingMessage
import com.digitalasset.canton.topology.{Namespace, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.validation.ProtoUnvalidatedString
import com.digitalasset.canton.version.{ProtocolVersion, ProtocolVersionValidation}
import com.google.protobuf.timestamp.Timestamp
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level

import java.time.Instant
import scala.concurrent.duration.Duration

class P2PGrpcStreamingReceiverTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with ProtocolVersionChecksAnyWordSpec {

  // Direct execution context is crucial for the tests to verify entire code paths.
  implicit private val directExecutionContextImplicit: DirectExecutionContext =
    directExecutionContext

  "P2PGrpcStreamingReceiver" should {
    def checkMalformedMetadata(pv: ProtocolVersion): Unit = {
      val sequencerId =
        SequencerId.tryCreate("node1", Namespace(Fingerprint.tryFromString("namespace")))
      val sender = SequencerNodeId.toBftNodeId(sequencerId)
      val invalid = ProtoUnvalidatedString("bad\u0000value")
      val valid = timestampedMessage(sender)

      val input = mock[ModuleRef[BftOrderingMessage]]
      val promise = PromiseUnlessShutdown.unsupervised[SequencerId]()
      promise.outcome(sequencerId)
      val metrics = new InMemoryMetricsFactory
      val receiver =
        createStreamingReceiver(input, promise, metrics, ProtocolVersionValidation.PV(pv))
      val badTrace = valid.withTraceContext(invalid)
      if (pv <= ProtocolVersion.v38) {
        receiver.onNext(badTrace)
        verify(input, times(1)).asyncSend(eqTo(badTrace))(any[TraceContext], any[MetricsContext])
        grpcLatencySamples(metrics).size shouldBe 1
      } else {
        assertWarns(
          receiver.onNext(badTrace),
          entry => entry.message should include("invalid ordering metadata"),
        )
        verify(input, never)
          .asyncSend(any[BftOrderingMessage])(any[TraceContext], any[MetricsContext])
        grpcLatencySamples(metrics) shouldBe empty
      }
      val badSender = valid.withSentBy(invalid)
      if (pv <= ProtocolVersion.v38)
        assertLogs(
          receiver.onNext(badSender),
          entry => entry.message should include("do not match"),
          entry => entry.message should include("Received error"),
        )
      else
        assertWarns(
          receiver.onNext(badSender),
          entry => entry.message should include("invalid ordering metadata"),
        )
      verify(input, never).asyncSend(eqTo(badSender))(any[TraceContext], any[MetricsContext])
    }

    "accept legacy trace metadata while still authenticating the sender" onlyRunWithOrLessThan ProtocolVersion.v38 in {
      checkMalformedMetadata(testedProtocolVersion)
    }

    "reject malformed metadata after PV38" onlyRunWhen (_ > ProtocolVersion.v38) in {
      checkMalformedMetadata(testedProtocolVersion)
    }

    "throw an exception if received gRPC message before authentication was completed" in {
      val message =
        timestampedMessage("node1")
      val inputModule = mock[ModuleRef[BftOrderingMessage]]
      val sequencerIdPromiseUS = PromiseUnlessShutdown.unsupervised[SequencerId]()
      val metricsFactory = new InMemoryMetricsFactory
      val receiver = createStreamingReceiver(inputModule, sequencerIdPromiseUS, metricsFactory)

      // Receive a gRPC message before authentication was completed.
      a[RuntimeException] shouldBe thrownBy(suppressProblemLogs(receiver.onNext(message)))
      grpcLatencySamples(metricsFactory) shouldBe empty
      verify(inputModule, never).asyncSend(eqTo(message))(any[TraceContext], any[MetricsContext])
    }

    "forward a message if node ID validation was successful" in {
      val sequencerId =
        SequencerId.tryCreate("node1", Namespace(Fingerprint.tryFromString("namespace")))
      val message = timestampedMessage(SequencerNodeId.toBftNodeId(sequencerId))
      val inputModule = mock[ModuleRef[BftOrderingMessage]]
      val sequencerIdPromiseUS = PromiseUnlessShutdown.unsupervised[SequencerId]()
      sequencerIdPromiseUS.outcome(sequencerId)
      val metricsFactory = new InMemoryMetricsFactory
      val receiver = createStreamingReceiver(inputModule, sequencerIdPromiseUS, metricsFactory)

      receiver.onNext(message)

      verify(inputModule, times(1)).asyncSend(eqTo(message))(any[TraceContext], any[MetricsContext])
      val samples = grpcLatencySamples(metricsFactory)
      samples.size shouldBe 1
      samples.head._1.labels.get("source-sequencer") shouldBe Some(
        SequencerNodeId.toBftNodeId(sequencerId)
      )
      samples.head._2.size shouldBe 1
    }

    "forward messages whose send instants or latencies are out of range" in {
      val sequencerId =
        SequencerId.tryCreate("node1", Namespace(Fingerprint.tryFromString("namespace")))
      val inputModule = mock[ModuleRef[BftOrderingMessage]]
      val sequencerIdPromiseUS = PromiseUnlessShutdown.unsupervised[SequencerId]()
      sequencerIdPromiseUS.outcome(sequencerId)
      val metricsFactory = new InMemoryMetricsFactory
      val receiver = createStreamingReceiver(inputModule, sequencerIdPromiseUS, metricsFactory)

      Seq(
        Timestamp(seconds = Long.MaxValue, nanos = 0),
        Timestamp(seconds = -62135596800L, nanos = 0),
      ).foreach { sentAt =>
        val message =
          BftOrderingMessage(
            traceContext = "",
            body = None,
            sentBy = SequencerNodeId.toBftNodeId(sequencerId),
            sentAt = Some(sentAt),
          )

        receiver.onNext(message)

        verify(inputModule, times(1))
          .asyncSend(eqTo(message))(any[TraceContext], any[MetricsContext])
      }
      grpcLatencySamples(metricsFactory) shouldBe empty
    }

    "not forward a message when node ID validation was not successful" in {
      val message = timestampedMessage("wrong")
      val inputModule = mock[ModuleRef[BftOrderingMessage]]
      val sequencerIdPromiseUS = PromiseUnlessShutdown.unsupervised[SequencerId]()
      sequencerIdPromiseUS.outcome(
        SequencerId.tryCreate("node1", Namespace(Fingerprint.tryFromString("namespace")))
      )
      val metricsFactory = new InMemoryMetricsFactory
      val receiver = createStreamingReceiver(inputModule, sequencerIdPromiseUS, metricsFactory)

      assertLogs(
        receiver.onNext(message),
        (logEntry: LogEntry) => {
          logEntry.level shouldBe Level.WARN
          logEntry.message should include(
            "Sequencer ID (`SEQ::node1::namespace`) from authentication and `sentBy` (`wrong`) do not match in gRPC message"
          )
        },
        (logEntry: LogEntry) => {
          logEntry.level shouldBe Level.INFO
          logEntry.message should include("Received error")
        },
      )

      verify(inputModule, never).asyncSend(eqTo(message))(any[TraceContext], any[MetricsContext])
      grpcLatencySamples(metricsFactory) shouldBe empty
    }
  }

  private def timestampedMessage(sentBy: String): BftOrderingMessage = {
    val sentAt = Instant.now().minusSeconds(1)
    BftOrderingMessage(
      traceContext = "",
      body = None,
      sentBy = sentBy,
      sentAt = Some(Timestamp(sentAt.getEpochSecond, sentAt.getNano)),
    )
  }

  private def grpcLatencySamples(metricsFactory: InMemoryMetricsFactory) =
    metricsFactory.metrics.timers
      .get(MetricName("test") :+ "sequencer" :+ "bftordering" :+ "p2p" :+ "send" :+ "grpc-latency")
      .toList
      .flatMap(_.values)
      .flatMap(_.data.recordedValues.toSeq)

  private def createStreamingReceiver(
      inputModule: ModuleRef[BftOrderingMessage],
      sequencerIdPromiseUS: PromiseUnlessShutdown[SequencerId],
      metricsFactory: InMemoryMetricsFactory,
      pvv: ProtocolVersionValidation = testedProtocolVersionValidation,
  ): P2PGrpcStreamingReceiver = {
    val histograms = new SequencerHistograms(MetricName("test"))(new HistogramInventory)
    val metrics = new SequencerMetrics(
      histograms,
      metricsFactory,
    ).bftOrdering
    new P2PGrpcStreamingReceiver(
      pvv,
      maybeP2PEndpointId = None,
      inputModule,
      sequencerIdPromiseUS,
      isAuthenticationEnabled = true,
      metrics,
      rttProbeInterval = Duration.Zero, // RTT probing disabled in these tests
      sendToPeer = _ => (),
      makeConnectionOpener = () =>
        BftOrderingMessage(traceContext = "", body = None, sentBy = "", sentAt = None),
      loggerFactory,
    ) {
      override def shutdown(): Unit = ()
    }
  }
}
