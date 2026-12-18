// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block

import com.daml.metrics.api.{HistogramInventory, MetricName}
import com.digitalasset.canton.BaseTest
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveDouble, PositiveInt}
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.metrics.{MetricValue, MetricsUtils}
import com.digitalasset.canton.sequencing.protocol.SubmissionRequestType
import com.digitalasset.canton.sequencing.protocol.SubmissionRequestType.{
  Commitment,
  ConfirmationRequest,
  ConfirmationResponse,
  TimeProof,
  TopologyTransaction,
  Unexpected,
}
import com.digitalasset.canton.synchronizer.metrics.{SequencerHistograms, SequencerMetrics}
import com.digitalasset.canton.synchronizer.sequencer.BlockSequencerConfig.{
  ThroughputCapByMessageTypeConfig,
  ThroughputCapConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.BlockSequencerThroughputCap.{
  IndividualBlockSequencerThroughputCap,
  SubmissionRequestEntry,
}
import com.digitalasset.canton.synchronizer.sequencer.block.BlockSequencerThroughputCapTest.*
import com.digitalasset.canton.synchronizer.sequencer.block.SchedulerTestUtil.{
  ManualScheduler,
  mockScheduler,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.{DefaultTestIdentities, Member}
import com.digitalasset.canton.version.HasTestCloseContext
import com.digitalasset.nonempty.NonEmpty
import org.scalatest.Assertion
import org.scalatest.matchers.{MatchResult, Matcher}
import org.scalatest.wordspec.AsyncWordSpec

import java.time.Duration

class BlockSequencerThroughputCapTest
    extends AsyncWordSpec
    with BaseTest
    with MetricsUtils
    with HasTestCloseContext {

  private final class MyIncludeWord {
    def apply(expectedSubstring: String): Matcher[String] = new Matcher[String](
    ) {
      override def apply(left: String): MatchResult =
        include(expectedSubstring).apply(left.replace(".", ","))
    }

  }
  private val myInclude = new MyIncludeWord()

  private def createIndividualConfig(
      requestType: Option[SubmissionRequestType] = Some(ConfirmationRequest),
      globalTpsCap: Double = defaultGlobalTpsCap,
      globalKbpsCap: Double = defaultGlobalKbpsCap,
      perClientTpsCap: Double = defaultPerClientTpsCap,
      perClientKbpsCap: Double = defaultPerClientKbpsCap,
      observationPeriodSeconds: Int = defaultObservationPeriodSeconds,
  ): ThroughputCapByMessageTypeConfig = ThroughputCapByMessageTypeConfig(
    requestType = requestType,
    globalTpsCap = PositiveDouble.tryCreate(globalTpsCap),
    globalKbpsCap = PositiveDouble.tryCreate(globalKbpsCap),
    perClientTpsCap = PositiveDouble.tryCreate(perClientTpsCap),
    perClientKbpsCap = PositiveDouble.tryCreate(perClientKbpsCap),
    observationPeriodSeconds = PositiveInt.tryCreate(observationPeriodSeconds),
  )

  private def mkCap(
      config: ThroughputCapByMessageTypeConfig,
      strict: Boolean = true,
      thresholds: NonEmpty[Seq[PositiveDouble]] =
        NonEmpty.mk(Seq, 0.9, 0.8, 0.7).map(PositiveDouble.tryCreate),
      observationPeriodSeconds: Int = 1,
      requestType: SubmissionRequestType = SubmissionRequestType.ConfirmationRequest,
      clockOpt: Option[SimClock] = None,
  ) = {
    val clock = clockOpt.getOrElse(new SimClock(CantonTimestamp.Epoch, loggerFactory))
    (
      observationPeriodSeconds,
      clock,
      new IndividualBlockSequencerThroughputCap(
        strict = strict,
        thresholdsConfig = thresholds,
        updateEveryMs = NonNegativeInt.zero,
        config.copy(
          observationPeriodSeconds = PositiveInt.tryCreate(observationPeriodSeconds),
          requestType = Some(requestType),
        ),
        requestType.name,
        clock,
        sequencerMetrics,
        timeouts,
        loggerFactory = loggerFactory,
      ),
    )
  }

  private def createConfig(
      observationPeriodSeconds: Int,
      perClientTpsCap: Double = defaultPerClientTpsCap,
  ): ThroughputCapConfig =
    ThroughputCapConfig(
      enabled = true,
      messages = Seq[SubmissionRequestType](
        ConfirmationRequest,
        TopologyTransaction,
        ConfirmationResponse,
        Commitment,
      )
        .map(requestType =>
          requestType.name -> createIndividualConfig(
            requestType = Some(requestType),
            perClientTpsCap = perClientTpsCap,
            observationPeriodSeconds = observationPeriodSeconds,
          )
        )
        .toMap,
    )

  private def sequencerMetrics = {
    val histogramInventory = new HistogramInventory()
    val sequencerHistograms = new SequencerHistograms(MetricName.Daml)(histogramInventory)
    val factory = metricsFactory(histogramInventory)
    new SequencerMetrics(
      sequencerHistograms,
      factory,
    )
  }

  "BlockSequencerThroughputCap" should {
    "cap time proofs at six per minute per member by default" in {
      val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory)
      val cap = new BlockSequencerThroughputCap(
        ThroughputCapConfig(enabled = true),
        clock,
        mockScheduler(clock),
        sequencerMetrics,
        timeouts,
        loggerFactory,
      )
      val requestType = TimeProof
      val setting = cap.getCap("time-proofs").value
      setting.requestType shouldBe Some(requestType)
      setting.observationPeriodSeconds.value shouldBe 60
      setting.perClientTpsCap.value * setting.observationPeriodSeconds.value shouldBe 6.0

      cap.addBlockUpdateInternal(
        Seq.fill(6)(SubmissionRequestEntry(m1, requestType, clock.now, 1L))
      )
      cap.shouldAllowTransaction(requestType, m1, 0) shouldBe Right(())
      cap.addBlockUpdateInternal(Seq(SubmissionRequestEntry(m1, requestType, clock.now, 1L)))
      cap.shouldAllowTransaction(requestType, m1, 0).isLeft shouldBe true
      cap.shouldAllowTransaction(requestType, m2, 0) shouldBe Right(())

      clock.advance(Duration.ofSeconds(60).plusMillis(1))
      cap.shouldAllowTransaction(requestType, m1, 0) shouldBe Right(())
      cap.close()
      succeed
    }

    "enforce multiple named windows for the same type and replace settings by name" in {
      val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory)
      val short = createIndividualConfig(observationPeriodSeconds = 1)
      val long = createIndividualConfig(observationPeriodSeconds = 10)
      val cap = new BlockSequencerThroughputCap(
        ThroughputCapConfig(
          enabled = true,
          messages = Map("short-window" -> short, "long-window" -> long),
        ),
        clock,
        mockScheduler(clock),
        sequencerMetrics,
        timeouts,
        loggerFactory,
      )

      cap.getCaps shouldBe Map("short-window" -> short, "long-window" -> long)
      cap.getCap("missing") shouldBe None
      cap.addBlockUpdateInternal(
        Seq.fill(2)(SubmissionRequestEntry(m1, ConfirmationRequest, clock.now, 1L))
      )
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).isLeft shouldBe true
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0) shouldBe Right(())

      clock.advance(Duration.ofSeconds(2))
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0) shouldBe Right(())

      cap.addBlockUpdateInternal(
        Seq.fill(9)(SubmissionRequestEntry(m1, ConfirmationRequest, clock.now, 1L))
      )
      clock.advance(Duration.ofSeconds(2))
      // The short window is empty, but the long window still exceeds its cap.
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).isLeft shouldBe true

      cap.replaceCap("short-window", None)
      cap.getCap("short-window") shouldBe None
      cap.getCap("long-window") shouldBe Some(long)
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).isLeft shouldBe true

      val topology = short.copy(requestType = Some(TopologyTransaction))
      cap.replaceCap("long-window", Some(topology))
      cap.getCap("long-window") shouldBe Some(topology)
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0) shouldBe Right(())
      cap.addBlockUpdateInternal(
        Seq.fill(2)(SubmissionRequestEntry(m1, TopologyTransaction, clock.now, 1L))
      )
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0).isLeft shouldBe true

      cap.replaceCap("another-window", Some(short))
      cap.getCap("another-window") shouldBe Some(short)
      cap.addBlockUpdateInternal(
        Seq.fill(2)(SubmissionRequestEntry(m1, ConfirmationRequest, clock.now, 1L))
      )
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).isLeft shouldBe true
      cap.replaceCap("another-window", None)
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0) shouldBe Right(())
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0).isLeft shouldBe true
      cap.replaceCap("long-window", None)
      cap.getCaps shouldBe empty
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0) shouldBe Right(())
      cap.close()
      succeed
    }

    "serialize each setting's message type and observation period and reject invalid values" in {
      val setting = createIndividualConfig(
        requestType = Some(Commitment),
        observationPeriodSeconds = 7,
      )
      ThroughputCapByMessageTypeConfig.fromAdminProto(setting.toAdminProto) shouldBe Right(setting)
      val generic = setting.copy(requestType = None)
      generic.toAdminProto.requestType shouldBe "any"
      ThroughputCapByMessageTypeConfig.fromAdminProto(generic.toAdminProto) shouldBe Right(generic)
      ThroughputCapByMessageTypeConfig
        .fromAdminProto(setting.toAdminProto.copy(observationPeriodSeconds = 0))
        .isLeft shouldBe true
      ThroughputCapByMessageTypeConfig
        .fromAdminProto(setting.toAdminProto.copy(requestType = "invalid"))
        .isLeft shouldBe true
      succeed
    }

    "cap the combined requests of a member across all request types" in {
      val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory)
      val perType = createIndividualConfig(perClientTpsCap = 2.0)
        .copy(observationPeriodSeconds = PositiveInt.one)
      val cap = new BlockSequencerThroughputCap(
        ThroughputCapConfig(
          enabled = true,
          messages = Map(
            "confirmation-request" -> perType,
            "commitments" -> perType.copy(requestType = Some(Commitment)),
            "all-requests" -> perType.copy(
              requestType = None,
              globalTpsCap = PositiveDouble.tryCreate(100.0),
              perClientTpsCap = PositiveDouble.tryCreate(5.0),
            ),
          ),
        ),
        clock,
        mockScheduler(clock),
        sequencerMetrics,
        timeouts,
        loggerFactory,
      )
      val unexpected = Unexpected("participant to sequencers")
      val requestTypes =
        Seq[SubmissionRequestType](ConfirmationRequest, Commitment, unexpected, TimeProof)
      def allowed(member: Member) = requestTypes.map(cap.shouldAllowTransaction(_, member, 0))
      def entry(requestType: SubmissionRequestType) =
        SubmissionRequestEntry(m1, requestType, clock.now, 1L)

      // Two requests of each capped type stay within the per-type caps, and five in total
      // stay within the generic cap.
      cap.addBlockUpdateInternal(
        Seq[SubmissionRequestType](
          ConfirmationRequest,
          ConfirmationRequest,
          Commitment,
          Commitment,
          unexpected,
        ).map(entry)
      )
      forAll(allowed(m1))(_ shouldBe Right(()))

      // The sixth request has a type without a dedicated cap and exhausts the generic cap,
      // which then rejects every request type of that member.
      cap.addBlockUpdateInternal(Seq(entry(TimeProof)))
      forAll(allowed(m1))(
        _.left.value should (include("request type 'any'") and myInclude(
          "6 transactions over the past 1 seconds is more than the allowed 5,0 for the period"
        ))
      )
      forAll(allowed(m2))(_ shouldBe Right(()))
      cap.close()
      succeed
    }

    "have separate caps per message type and update based on scheduler" in {
      val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory)
      val observationPeriodSeconds = 1
      val cap = new BlockSequencerThroughputCap(
        createConfig(observationPeriodSeconds),
        clock,
        mockScheduler(clock),
        sequencerMetrics,
        timeouts,
        loggerFactory,
      )

      def confirmationRequest(ts: CantonTimestamp) =
        SubmissionRequestEntry(m1, ConfirmationRequest, ts, 1L)
      def topologyTransaction(ts: CantonTimestamp) =
        SubmissionRequestEntry(m1, TopologyTransaction, ts, 1L)
      def confirmationResponse(ts: CantonTimestamp) =
        SubmissionRequestEntry(m1, ConfirmationResponse, ts, 1L)
      def commitment(ts: CantonTimestamp) =
        SubmissionRequestEntry(m1, Commitment, ts, 1L)

      def assertAllAreAccepted: Assertion = {
        cap.shouldAllowTransaction(ConfirmationRequest, m1, 0) shouldBe Right(())
        cap.shouldAllowTransaction(TopologyTransaction, m1, 0) shouldBe Right(())
        cap.shouldAllowTransaction(ConfirmationResponse, m1, 0) shouldBe Right(())
        cap.shouldAllowTransaction(Commitment, m1, 0) shouldBe Right(())
      }

      // initially all are accepted
      assertAllAreAccepted

      // initializing caps
      cap.addBlockUpdateInternal(Seq(confirmationRequest(clock.now)))
      cap.addBlockUpdateInternal(Seq(topologyTransaction(clock.now)))
      cap.addBlockUpdateInternal(Seq(confirmationResponse(clock.now)))
      cap.addBlockUpdateInternal(Seq(commitment(clock.now)))
      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong))
      assertAllAreAccepted
      // should now be initialized

      // after receiving more than 1 confirmation requests in a second, only confirmation requests are rejected
      cap.addBlockUpdateInternal(Seq(confirmationRequest(clock.now)))
      cap.addBlockUpdateInternal(Seq(confirmationRequest(clock.now)))
      val msg = "2 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0) shouldBe Right(())
      cap.shouldAllowTransaction(ConfirmationResponse, m1, 0) shouldBe Right(())
      cap.shouldAllowTransaction(Commitment, m1, 0) shouldBe Right(())

      // after receiving more than 1 topology transaction requests in a second, they are also rejected
      cap.addBlockUpdateInternal(Seq(topologyTransaction(clock.now)))
      cap.addBlockUpdateInternal(Seq(topologyTransaction(clock.now)))
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(ConfirmationResponse, m1, 0) shouldBe Right(())

      // after receiving more than 1 confirmation response in a second, they are also throttled
      cap.addBlockUpdateInternal(Seq(confirmationResponse(clock.now)))
      cap.addBlockUpdateInternal(Seq(confirmationResponse(clock.now)))
      cap.shouldAllowTransaction(TopologyTransaction, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(ConfirmationRequest, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(ConfirmationResponse, m1, 0).left.value should myInclude(msg)
      cap.shouldAllowTransaction(Commitment, m1, 0) shouldBe Right(())

      // check that commitments are also throttled
      cap.addBlockUpdateInternal(Seq(commitment(clock.now)))
      cap.shouldAllowTransaction(Commitment, m1, 0) shouldBe Right(())
      cap.addBlockUpdateInternal(Seq(commitment(clock.now)))
      cap.shouldAllowTransaction(Commitment, m1, 0).left.value should myInclude(msg)

      // after advancing, the scheduler takes care of updating the cap (so now submissions are all accepted again)
      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong).plusMillis(1L))
      assertAllAreAccepted
    }

    "keep at most one clock tick scheduled when a fired tick races with a block update" in {
      val clock = new SimClock(CantonTimestamp.Epoch, loggerFactory)
      val scheduler = new ManualScheduler()
      val cap = new BlockSequencerThroughputCap(
        createConfig(observationPeriodSeconds = 1),
        clock,
        scheduler,
        sequencerMetrics,
        timeouts,
        loggerFactory,
      )
      def blockUpdate(): Unit =
        cap.addBlockUpdateInternal(
          Seq(SubmissionRequestEntry(m1, ConfirmationRequest, clock.now, 1L))
        )

      blockUpdate()
      scheduler.pending should have size 1

      // CNI-7843: Reproduce the interleaving: the most recently scheduled tick (the one tracked by the cap)
      // is fired by the scheduler and can no longer be cancelled, a block update is processed before
      // the fired tick acquires the lock, then the fired tick runs.
      (1 to 10).foreach { _ =>
        val firedTick = scheduler.fire(scheduler.pending.lastOption.value)
        blockUpdate()
        firedTick.run()
      }

      // Without proper cancellation, every race leaks one self-perpetuating tick chain
      scheduler.pending should have size 1

      cap.close()
      succeed
    }
  }

  "IndividualBlockSequencerThroughputCap" should {

    "enforce caps immediately without an activation grace period" in {
      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val thresholdLevel = 0
      val eventSize: Long = 128

      tpsCap.shouldAllowTransaction(m1, thresholdLevel) shouldBe Right(())

      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m1, thresholdLevel).left.value should myInclude(
        "2 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      )

      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong).plusMillis(1))
      tpsCap.advanceWindow()
      tpsCap.shouldAllowTransaction(m1, thresholdLevel) shouldBe Right(())
    }

    "advance window if no events arrive and enough time elapsed to run the scheduled tick" in {
      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val thresholdLevel = 0
      val eventSize: Long = 128

      // initialize the cap logic, and exceed the allotted rate of 1 TPS
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      val msg = "2 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      tpsCap.shouldAllowTransaction(m1, thresholdLevel).left.value should myInclude(msg)

      // advance the clock to simulate time passing since the latest event was added
      clock.advance(Duration.ofSeconds(1).plus(Duration.ofMillis(1)))
      tpsCap.advanceWindow() // simulate the parent scheduler tick running
      tpsCap.shouldAllowTransaction(m1, thresholdLevel) shouldBe Right(())

      // ensure that the cap is re-enforced once again once events are added
      clock.advance(Duration.ofNanos(1000))
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m1, thresholdLevel).left.value should myInclude(msg)
    }

    "allow large events to temporarily exceed caps and then rate limit accordingly" in {
      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val thresholdLevel = 0
      val smallEvent: Long = config.globalKbpsCap.value.toLong * 1024 * observationPeriodSeconds / 4
      val bigClientEvent: Long =
        2 * config.perClientKbpsCap.value.toLong * 1024 * observationPeriodSeconds
      val bigGlobalEvent: Long =
        3 * config.globalKbpsCap.value.toLong * 1024 * observationPeriodSeconds

      // initialize the tps cap logic
      tpsCap.addEvent(clock.now, m1, 1)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1))
      )
      tpsCap.advanceWindow()
      tpsCap.getMemberUsage(m1).map(_.count) shouldBe None

      // ensure that a single client can temporarily exceed the perClient cap
      // but then subsequent events for that client get rejected
      tpsCap.addEvent(clock.now, m1, bigClientEvent)
      tpsCap.getMemberUsage(m1).map(_.bytes) should contain(bigClientEvent)
      tpsCap.shouldAllowTransaction(m1, thresholdLevel).left.value should myInclude(
        "2048000 bytes over the past 1 seconds is more than the allowed 1024000,0 for the period"
      )

      // next, ensure that even the global cap be temporarily exceeded
      // insert a large message for a second client that is not currently rate limited
      // once added, this second client should also be rate limited
      tpsCap.addEvent(clock.now, m2, bigGlobalEvent)
      tpsCap.getMemberUsage(m2).map(_.bytes) should contain(bigGlobalEvent)
      tpsCap.shouldAllowTransaction(m2, thresholdLevel).left.value should myInclude(
        "9216000 bytes over the past 1 seconds is more than the allowed 1024000,0 for the period"
      )

      // With the current utilization, each member is guaranteed globalCap / (1 + v_active)
      // In case of three clients, this is 3MB / (1 + 3) = 750KB
      tpsCap.shouldAllowTransaction(m3, thresholdLevel) shouldBe Right(())
      tpsCap.addEvent(clock.now, m3, smallEvent)
      tpsCap.getMemberUsage(m3).map(_.bytes) should contain(smallEvent)
      tpsCap.shouldAllowTransaction(m3, thresholdLevel) shouldBe Right(())
      tpsCap.addEvent(clock.now, m3, smallEvent)
      tpsCap.getMemberUsage(m3).map(_.bytes) should contain(2 * smallEvent)
      tpsCap.shouldAllowTransaction(m3, thresholdLevel).left.value should myInclude(
        "2 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      )

      // advance the clock, reducing global utilization back to zero
      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1)))
      tpsCap.advanceWindow()
      tpsCap.shouldAllowTransaction(m1, thresholdLevel) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, thresholdLevel) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m3, thresholdLevel) shouldBe Right(())
    }

    "enforce threshold level caps from TPS increases" in {

      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val eventSize: Long = 128

      // initialize the tps cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)

      // total global utilization should be 10% right now: 1/10 from the above addEvent
      // insertion at any threshold level succeeds during unregulated operation
      tpsCap.shouldAllowTransaction(m2, 3) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 2) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 2 (>=70%) only works for levels <= 2
      (1 to 6).foreach(_ => tpsCap.addEvent(clock.now, m1, 1))
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 2"
      )
      tpsCap.shouldAllowTransaction(m2, 2) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 1 (>=80%) only works for levels <= 1
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 1"
      )
      tpsCap.shouldAllowTransaction(m2, 2).left.value should myInclude(
        "Request at level 2 is higher than the current threshold 1"
      )
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 0 (>=90%) only works for levels <= 0
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 2).left.value should myInclude(
        "Request at level 2 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 1).left.value should myInclude(
        "Request at level 1 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())
    }

    "enforce threshold level caps from KB/s increases" in {

      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val bytesCap = config.globalKbpsCap.value * 1024 * observationPeriodSeconds

      // initialize the tps cap logic
      tpsCap.addEvent(clock.now, m1, 1)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )

      // total global utilization should be 60% of Kbps cap from a single large insert
      tpsCap.addEvent(clock.now, m1, (bytesCap * 0.6).toLong)

      // insertion at any threshold level succeeds during unregulated operation
      tpsCap.shouldAllowTransaction(m2, 3) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 2) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 2 (>=70%) only works for levels <= 2
      tpsCap.addEvent(clock.now, m1, (bytesCap * 0.1).toLong)
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 2"
      )
      tpsCap.shouldAllowTransaction(m2, 2) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 1 (>=80%) only works for levels <= 1
      tpsCap.addEvent(clock.now, m1, (bytesCap * 0.1).toLong)
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 1"
      )
      tpsCap.shouldAllowTransaction(m2, 2).left.value should myInclude(
        "Request at level 2 is higher than the current threshold 1"
      )
      tpsCap.shouldAllowTransaction(m2, 1) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())

      // insertion when utilization is in level 0 (>=90%) only works for levels <= 0
      tpsCap.addEvent(clock.now, m1, (bytesCap * 0.1).toLong)
      tpsCap.shouldAllowTransaction(m2, 3).left.value should myInclude(
        "Request at level 3 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 2).left.value should myInclude(
        "Request at level 2 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 1).left.value should myInclude(
        "Request at level 1 is higher than the current threshold 0"
      )
      tpsCap.shouldAllowTransaction(m2, 0) shouldBe Right(())
    }

    "enforce throttling when high TPS reaches highest threshold level" in {

      val config =
        createIndividualConfig(perClientTpsCap = defaultGlobalTpsCap * 0.4)
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val eventSize: Long = 128

      // initialize the tps cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1))
      )

      // put the cap logic into the highest (enforcement) level threshold (90%)
      val rounds = 3
      (1 to rounds).foreach { _ =>
        tpsCap.addEvent(clock.now, m1, eventSize)
        tpsCap.addEvent(clock.now, m2, eventSize)
        tpsCap.addEvent(clock.now, m3, eventSize)
        clock.advance(Duration.ofMillis(1))
      }
      tpsCap.getMemberUsage(m1).map(_.count) should contain(rounds)
      tpsCap.getMemberUsage(m2).map(_.count) should contain(rounds)
      tpsCap.getMemberUsage(m3).map(_.count) should contain(rounds)

      // w/ globalCap = 10 and vActive = 3, throttled rate per member is: 10 / (1 + 3) = 2.5
      // since m1 already has 3 events in the window, it will be denied service
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "Therefore, the sequencer is allocating the same bandwidth of 2,5 transactions over 1 seconds to all 3 active validators"
      )
      // but m4 (w/ no usage) is allowed to send requests
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())

      tpsCap.addEvent(clock.now, m4, eventSize) // 100%, and vAct = 4, so fair share is 2.0
      tpsCap.addEvent(clock.now, m5, eventSize) // 110%, and vAct = 5, so fair share is 1.67
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())
      tpsCap.addEvent(clock.now, m4, eventSize) // 120%
      tpsCap.getMemberUsage(m4).map(_.count) should contain(2)
      tpsCap.getMemberUsage(m5).map(_.count) should contain(1)
      tpsCap.shouldAllowTransaction(m4, 0).left.value should myInclude(
        "Therefore, the sequencer is allocating the same bandwidth of 1,7 transactions over 1 seconds to all 5 active validators"
      )
      tpsCap.shouldAllowTransaction(m5, 0) shouldBe Right(())

      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).minus(Duration.ofMillis(rounds.toLong))
      )
      tpsCap.addEvent(clock.now, m5, eventSize) // 120% -> 100% utilization (+1 and -3)
      tpsCap.getMemberUsage(m1).map(_.count) should contain(rounds - 1)
      tpsCap.getMemberUsage(m2).map(_.count) should contain(rounds - 1)
      tpsCap.getMemberUsage(m3).map(_.count) should contain(rounds - 1)
      tpsCap.getMemberUsage(m4).map(_.count) should contain(rounds - 1)
      tpsCap.getMemberUsage(m5).map(_.count) should contain(rounds - 1)
    }

    "enforce throttling when high KB/s reaches highest threshold level" in {

      val observationPeriodSeconds = 1
      val bytesCap = defaultGlobalKbpsCap * 1024 * observationPeriodSeconds
      val config = createIndividualConfig(perClientKbpsCap = bytesCap * 0.4)
      val (_, clock, tpsCap) = mkCap(config)
      val eventSize = (bytesCap * 0.1).toLong

      // initialize the tps cap logic
      tpsCap.addEvent(clock.now, m1, 1)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1))
      )

      // put the cap logic into the highest (enforcement) level threshold (90%)
      val rounds = 3
      (1 to rounds).foreach { _ =>
        tpsCap.addEvent(clock.now, m1, eventSize)
        tpsCap.addEvent(clock.now, m2, eventSize)
        tpsCap.addEvent(clock.now, m3, eventSize)
        clock.advance(Duration.ofMillis(1))
      }

      tpsCap.getMemberUsage(m1).map(_.bytes) should contain(3 * eventSize)
      tpsCap.getMemberUsage(m2).map(_.bytes) should contain(3 * eventSize)
      tpsCap.getMemberUsage(m3).map(_.bytes) should contain(3 * eventSize)

      // w/ globalCap = 3000KB/s and vActive = 3, throttled rate per member is: 3000KB/s / (1 + 3) = 768 KB/s
      // since m1 already has 1228 KB/s events in the window, it will be denied service
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "3 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      )
      // but m4 (w/ no usage) is allowed to send requests
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())

      tpsCap.addEvent(clock.now, m4, eventSize) // 100%, and vAct = 4, so fair share is 614 KB/s
      tpsCap.addEvent(clock.now, m5, eventSize) // 110%, and vAct = 5, so fair share is 512 KB/s
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())
      tpsCap.shouldAllowTransaction(m4, 0) shouldBe Right(())
      tpsCap.addEvent(clock.now, m4, eventSize) // 120%
      tpsCap.getMemberUsage(m4).map(_.bytes) should contain(2 * eventSize)
      tpsCap.getMemberUsage(m5).map(_.bytes) should contain(eventSize)
      tpsCap.shouldAllowTransaction(m4, 0).left.value should myInclude(
        "2 transactions over the past 1 seconds is more than the allowed 1,0 for the period"
      )
      tpsCap.shouldAllowTransaction(m5, 0) shouldBe Right(())

      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).minus(Duration.ofMillis(rounds.toLong))
      )
      tpsCap.addEvent(clock.now, m5, eventSize) // 120% -> 100% utilization (+1 and -3)
      tpsCap.getMemberUsage(m1).map(_.bytes) should contain(2 * eventSize)
      tpsCap.getMemberUsage(m2).map(_.bytes) should contain(2 * eventSize)
      tpsCap.getMemberUsage(m3).map(_.bytes) should contain(2 * eventSize)
      tpsCap.getMemberUsage(m4).map(_.bytes) should contain(2 * eventSize)
      tpsCap.getMemberUsage(m5).map(_.bytes) should contain(2 * eventSize)
    }

    "set member usage back to None if no activity within the observation window" in {

      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val eventSize: Long = 128

      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.getMemberUsage(m1).map(_.count) should contain(1)

      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1)))
      tpsCap.addEvent(clock.now, m2, eventSize)
      tpsCap.getMemberUsage(m1) shouldBe empty
      tpsCap.getMemberUsage(m2).map(_.count) should contain(1)
    }

    "track per-member rejection metrics when individual caps are exceeded" in {

      val (observationPeriodSeconds, clock, tpsCap) = mkCap(createIndividualConfig())
      val eventSize: Long = 128

      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)

      // Exceed the per-client TPS cap (1.0) for m1
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m1, 0).isLeft shouldBe true

      // Submit another event to bring # of rejections to 2
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m1, 0).isLeft shouldBe true

      // Verify that m1's rejection is recorded with "per_member" label and count
      val metric = "confirmation-request.rejections"
      val rejectionMetrics = getMetricValues[MetricValue.LongPoint](metric)
      rejectionMetrics should not be empty
      val m1Rejections = rejectionMetrics.filter { metric =>
        metric.attributes.get("member").contains(m1.toProtoPrimitive) &&
        metric.attributes.get("rejection_type").contains("per_member")
      }
      m1Rejections should not be empty
      m1Rejections.head.value shouldBe 2L
    }

    "track global rejection metrics when throttled rate is exceeded" in {

      val (observationPeriodSeconds, clock, tpsCap) =
        mkCap(createIndividualConfig(perClientTpsCap = defaultGlobalTpsCap * 0.4))
      val eventSize: Long = 128

      // Initialize the cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofMillis(1))
      )

      // Push to highest threshold level (90%+) to trigger global throttling
      val rounds = 3
      (1 to rounds).foreach { _ =>
        tpsCap.addEvent(clock.now, m1, eventSize)
        tpsCap.addEvent(clock.now, m2, eventSize)
        tpsCap.addEvent(clock.now, m3, eventSize)
        clock.advance(Duration.ofMillis(1))
      }

      // m1 should be throttled due to global cap, not per-member cap
      val rejection1 = tpsCap.shouldAllowTransaction(m1, 0)
      rejection1.isLeft shouldBe true
      rejection1.left.value should myInclude(
        "allocating the same bandwidth of 2,5 transactions"
      )

      // Verify the rejection metric is tracked
      val metric = "confirmation-request.rejections"
      val rejectionMetrics = getMetricValues[MetricValue.LongPoint](metric)
      rejectionMetrics should not be empty

      // Check that m1's rejection is recorded with "global" label
      val m1GlobalRejections = rejectionMetrics.filter { metric =>
        metric.attributes.get("member").contains(m1.toProtoPrimitive) &&
        metric.attributes.get("rejection_type").contains("global")
      }
      m1GlobalRejections should not be empty
      m1GlobalRejections.head.value shouldBe 1L
    }

    "track rejection metrics independently for multiple members" in {
      val config = createIndividualConfig()
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)
      val eventSize: Long = 128

      // Initialize the cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m2, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m2, eventSize)

      // Exceed per-client TPS cap (1.0) for m1 - trigger 2 rejections for m1
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.shouldAllowTransaction(m1, 0).isLeft shouldBe true
      tpsCap.shouldAllowTransaction(m1, 0).isLeft shouldBe true

      // Exceed per-client TPS cap (1.0) for m2 - trigger 3 rejections for m2
      tpsCap.addEvent(clock.now, m2, eventSize)
      tpsCap.shouldAllowTransaction(m2, 0).isLeft shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isLeft shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isLeft shouldBe true

      // m3 should not be rejected (no events added for m3)
      tpsCap.shouldAllowTransaction(m3, 0) shouldBe Right(())

      // Verify rejection metrics are tracked independently
      val metricName = "confirmation-request.rejections"
      val rejectionMetrics = getMetricValues[MetricValue.LongPoint](metricName)
      rejectionMetrics should not be empty

      // Check m1's rejection count (should be 2)
      val m1Rejections = rejectionMetrics.filter { metric =>
        metric.attributes.get("member").contains(m1.toProtoPrimitive) &&
        metric.attributes.get("rejection_type").contains("per_member")
      }
      m1Rejections should have size 1
      m1Rejections.head.value shouldBe 2L

      // Check m2's rejection count (should be 3)
      val m2Rejections = rejectionMetrics.filter { metric =>
        metric.attributes.get("member").contains(m2.toProtoPrimitive) &&
        metric.attributes.get("rejection_type").contains("per_member")
      }
      m2Rejections should have size 1
      m2Rejections.head.value shouldBe 3L

      // Check that m3 has no rejection metrics
      val m3Rejections = rejectionMetrics.filter { metric =>
        metric.attributes.get("member").contains(m3.toProtoPrimitive)
      }
      m3Rejections shouldBe empty
    }

    "cap TPS sensibly in non-strict mode" in {

      val config = createIndividualConfig(
        globalTpsCap = 4.0,
        globalKbpsCap = 1000,
        perClientTpsCap = 4.0,
        perClientKbpsCap = 1000,
      )
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(
        config,
        strict = false,
        thresholds = NonEmpty.mk(Seq, 0.001).map(PositiveDouble.tryCreate),
      )
      val eventSize: Long = 100

      // Initialize the cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      // nothing should throttle us
      tpsCap.shouldAllowTransaction(m1, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      // now, m2 enters the stage, which means that the cap must be halved
      // so m1 no longer can submit transactions
      tpsCap.addEvent(clock.now, m1, eventSize) // m1: 4; memberCap: 4
      clock.advance(Duration.ofMillis(500))
      tpsCap.addEvent(clock.now, m2, eventSize) // m1: 4, m2: 1; memberCap: 3
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 3,0 transactions over 1 seconds to all 2 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      tpsCap.addEvent(clock.now, m2, eventSize) // m1: 4, m2: 2; memberCap: 2
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 2,0 transactions over 1 seconds to all 2 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      // now we add more events for m3
      tpsCap.addEvent(clock.now, m3, eventSize) // m1: 4, m2: 2, m3: 1; memberCap: 1.5
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 1,5 transactions over 1 seconds to all 3 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).left.value should myInclude(
        "bandwidth of 1,5 transactions over 1 seconds to all 3 active validators"
      )
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.addEvent(clock.now, m4, eventSize) // m1: 4, m2: 2, m3: 1, m4: 1; memberCap: 1
      tpsCap.addEvent(clock.now, m4, eventSize) // m1: 4, m2: 2, m3: 1, m4: 2; memberCap: 1
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 1,0 transactions over 1 seconds to all 4 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).left.value should myInclude(
        "bandwidth of 1,0 transactions over 1 seconds to all 4 active validators"
      )
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m4, 0).left.value should myInclude(
        "bandwidth of 1,0 transactions over 1 seconds to all 4 active validators"
      )

      // we expire all events of m1 but have two more of m4, this means we have
      // m4: 2, m3: 1, m2: 2
      // this means we are at 5 tps, while the max-cap is 4
      // so (4 - (5 - (2+2))) / 2 = 1.5
      // where 4 is target, 5 - 4 is the TPS spent without the "leading spenders"
      // so the excess TPS that can be distributed is 1.5 to the leading spenders each
      clock.advance(Duration.ofMillis(501))
      tpsCap.advanceWindow()
      tpsCap.shouldAllowTransaction(m1, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe false
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m4, 0).isRight shouldBe false
    }

    "cap Kbps sensibly in non-strict mode" in {
      val config = createIndividualConfig(
        globalTpsCap = 100.0, // high value we don't expect to exceed
        globalKbpsCap = defaultPerClientKbpsCap,
        perClientTpsCap = 100.0, // high value we don't expect to exceed
        perClientKbpsCap = defaultPerClientKbpsCap,
      )
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(
        config,
        strict = false,
        thresholds = NonEmpty.mk(Seq, 0.001).map(PositiveDouble.tryCreate),
      )

      val bytesCap = defaultPerClientKbpsCap * 1024 * observationPeriodSeconds
      val eventSize: Long = (bytesCap * 0.25).toLong

      // Initialize the cap logic
      tpsCap.addEvent(clock.now, m1, eventSize)
      clock.advance(
        Duration.ofSeconds(observationPeriodSeconds.toLong).plus(Duration.ofNanos(1000))
      )
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      tpsCap.addEvent(clock.now, m1, eventSize)
      // nothing should throttle us
      tpsCap.shouldAllowTransaction(m1, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      // now, m2 enters the stage, which means that the cap must be halved
      // so m1 no longer can submit transactions
      tpsCap.addEvent(clock.now, m1, eventSize) // m1: 4; memberCap: 1000 Kbps
      clock.advance(Duration.ofMillis(500))
      tpsCap.addEvent(clock.now, m2, eventSize) // m1: 4, m2: 1; memberCap: 750 Kbps
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 768000,0 bytes over 1 seconds to all 2 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      tpsCap.addEvent(clock.now, m2, eventSize) // m1: 4, m2: 2; memberCap: 500 Kbps
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 512000,0 bytes over 1 seconds to all 2 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe true
      // now we add more events for m3
      tpsCap.addEvent(clock.now, m3, eventSize) // m1: 4, m2: 2, m3: 1; memberCap: 375 Kbps
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 384000,0 bytes over 1 seconds to all 3 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).left.value should myInclude(
        "bandwidth of 384000,0 bytes over 1 seconds to all 3 active validators"
      )
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.addEvent(clock.now, m4, eventSize) // m1: 4, m2: 2, m3: 1, m4: 1; memberCap: 250 Kbps
      tpsCap.addEvent(clock.now, m4, eventSize) // m1: 4, m2: 2, m3: 1, m4: 2; memberCap: 250 Kbps
      tpsCap.shouldAllowTransaction(m1, 0).left.value should myInclude(
        "bandwidth of 256000,0 bytes over 1 seconds to all 4 active validators"
      )
      tpsCap.shouldAllowTransaction(m2, 0).left.value should myInclude(
        "bandwidth of 256000,0 bytes over 1 seconds to all 4 active validators"
      )
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m4, 0).left.value should myInclude(
        "bandwidth of 256000,0 bytes over 1 seconds to all 4 active validators"
      )

      // we expire all events of m1 but have two more of m4, this means we have
      // m4: 500 Kbps, m3: 250 Kbps, m2: 500 Kbps
      // this means we are at 1250 Kbps, while the max-cap is 1000 Kbps
      // so (1000 - (1250 - (500+500))) / 2 = 375
      // where 1000 is target, 1250 - 1000 is the Kbps spent without the "leading spenders"
      // so the excess Kbps that can be distributed is 375 to the leading spenders each
      clock.advance(Duration.ofMillis(501))
      tpsCap.advanceWindow()
      tpsCap.shouldAllowTransaction(m1, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m2, 0).isRight shouldBe false
      tpsCap.shouldAllowTransaction(m3, 0).isRight shouldBe true
      tpsCap.shouldAllowTransaction(m4, 0).isRight shouldBe false
    }

    "exempt sequencers and mediators from rate limiting" in {
      val config = createIndividualConfig(perClientTpsCap = 1.0) // 1 transaction per second
      val (observationPeriodSeconds, clock, tpsCap) = mkCap(config)

      // initialize the cap
      tpsCap.addEvent(clock.now, m1, 1000L)
      clock.advance(Duration.ofSeconds(observationPeriodSeconds.toLong))

      // exceeds limit of 1 per second
      tpsCap.addEvent(clock.now, m1, 1000L)
      tpsCap.addEvent(clock.now, m1, 1000L)

      // way above limit for sequencer and mediator
      for (_ <- 1 to 10) {
        tpsCap.addEvent(clock.now, m6, 1000L)
        tpsCap.addEvent(clock.now, m5, 1000L)
      }

      // regular members should be rate limited
      tpsCap.shouldAllowTransaction(m1, 0).isLeft shouldBe true
      tpsCap.shouldAllowTransaction(m1, 0).left.value should include("transactions")

      // sequencers (m6) should never be rejected
      tpsCap.shouldAllowTransaction(m6, 0) shouldBe Right(())

      // mediators (m5) should never be rejected
      tpsCap.shouldAllowTransaction(m5, 0) shouldBe Right(())
    }
  }
}

object BlockSequencerThroughputCapTest {
  private val m1 = DefaultTestIdentities.participant1
  private val m2 = DefaultTestIdentities.participant2
  private val m3 = DefaultTestIdentities.participant3
  private val m4 = DefaultTestIdentities.participant4
  private val m5 = DefaultTestIdentities.mediatorId
  private val m6 = DefaultTestIdentities.sequencerId

  private val defaultGlobalTpsCap = 10.0
  private val defaultGlobalKbpsCap = 3000.0
  private val defaultPerClientTpsCap = 1.0
  private val defaultPerClientKbpsCap = 1000.0
  private val defaultObservationPeriodSeconds = 60
}
