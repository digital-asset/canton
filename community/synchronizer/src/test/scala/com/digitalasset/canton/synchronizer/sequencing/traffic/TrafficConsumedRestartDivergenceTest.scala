// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencing.traffic

import com.digitalasset.canton.config.RequireTypes.{NonNegativeLong, PositiveInt}
import com.digitalasset.canton.crypto.SyncCryptoClient
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.protocol.SynchronizerParameters
import com.digitalasset.canton.sequencing.TrafficControlParameters
import com.digitalasset.canton.sequencing.protocol.*
import com.digitalasset.canton.sequencing.traffic.EventCostCalculator.EventCostDetails
import com.digitalasset.canton.sequencing.traffic.{EventCostCalculator, TrafficConsumed}
import com.digitalasset.canton.synchronizer.sequencer.traffic.SequencerRateLimitError.AboveTrafficLimit
import com.digitalasset.canton.synchronizer.sequencing.traffic.store.memory.InMemoryTrafficConsumedStore
import com.digitalasset.canton.time.PositiveFiniteDuration
import com.digitalasset.canton.topology.{DefaultTestIdentities, Member, TestingTopology}
import com.digitalasset.canton.version.HasTestCloseContext
import com.digitalasset.canton.{BaseTest, HasExecutionContext}
import com.google.protobuf.ByteString
import org.scalatest.wordspec.AsyncWordSpec

import java.util.UUID

/** Regression test for Octane finding 8b13aaca: a discarded, wrong-cost event used to advance a
  * sequencer node's in-memory traffic state without saving it. A node that restarts afterwards
  * forgets that update, so it and a node that stayed up can compute a later, correctly-costed
  * event's traffic differently -- flipping accept/reject between two equally honest nodes.
  *
  * `nodeThatStaysUp` and `nodeThatRestarts` model two such nodes. Before the fix, they disagreed;
  * with the fix, they agree.
  */
class TrafficConsumedRestartDivergenceTest
    extends AsyncWordSpec
    with BaseTest
    with HasExecutionContext
    with HasTestCloseContext
    with RateLimitManagerTesting {

  // baseRate = 1/3 byte/µs: over 4µs in one step, floor(4/3) = 1 byte; over two 2µs steps,
  // floor(2/3) + floor(2/3) = 0. One step keeps more than two. Cap set high enough to never bind.
  private val trafficConfig: TrafficControlParameters = TrafficControlParameters(
    maxBaseTrafficAmount = NonNegativeLong.tryCreate(1000000),
    maxBaseTrafficAccumulationDuration = PositiveFiniteDuration.tryOfSeconds(3),
  )

  private val ddp = DefaultTestIdentities.defaultDynamicSynchronizerParameters
    .tryUpdate(trafficControlParameters = Some(trafficConfig))

  override lazy val cryptoClient = TestingTopology()
    .copy(synchronizerParameters =
      List(
        SynchronizerParameters.WithValidity(
          validFrom = CantonTimestamp.MinValue,
          validUntil = None,
          parameter = ddp,
        )
      )
    )
    .build(loggerFactory)
    .forOwnerAndSynchronizer(DefaultTestIdentities.participant1)

  private val sender: Member = DefaultTestIdentities.participant1.member

  private val t0 = CantonTimestamp.ofEpochMicro(1000) // shared starting point, already in the DB
  private val t1 = CantonTimestamp.ofEpochMicro(1002) // the wrong-cost (discarded) event
  private val t2 = CantonTimestamp.ofEpochMicro(1004) // the later, ordinary event

  private def mkEnvelope(content: String): ClosedEnvelope =
    ClosedUncompressedEnvelope.create(
      ByteString.copyFromUtf8(content),
      Recipients.cc(DefaultTestIdentities.participant1, DefaultTestIdentities.mediatorId),
      Seq.empty,
      testedProtocolVersion,
    )

  private def mkSubmission(cost: NonNegativeLong, content: String) =
    SubmissionRequest.tryCreate(
      DefaultTestIdentities.participant1,
      MessageId.fromUuid(UUID.randomUUID()),
      Batch(List(mkEnvelope(content)), testedProtocolVersion),
      maxSequencingTime = CantonTimestamp.MaxValue,
      Option.empty[AggregationRule],
      Some(SequencingSubmissionCost(cost, testedProtocolVersion)),
      testedProtocolVersion,
    )

  private def mkEventCostCalculator(correctCost: NonNegativeLong): EventCostCalculator = {
    val calculator = mock[EventCostCalculator]
    val details = EventCostDetails(
      trafficConfig.readVsWriteScalingFactor,
      groupToMembersSize = Map.empty,
      envelopes = Nil,
      correctCost,
    )
    when(
      calculator.computeEventCost(
        any[Batch[ClosedEnvelope]],
        any[PositiveInt],
        any[Map[GroupRecipient, Set[Member]]],
        any[NonNegativeLong],
        same(testedProtocolVersion),
      )
    ).thenReturn(details)
    calculator
  }

  /** Consumes traffic for one event and saves the result, like production does -- only if there's a
    * receipt to save (there isn't one for a discarded event).
    */
  private def consumeAndPersistLikeProduction(
      rlm: SequencerRateLimitManagerImpl,
      store: com.digitalasset.canton.synchronizer.sequencing.traffic.store.TrafficConsumedStore,
      request: SubmissionRequest,
      sequencingTime: CantonTimestamp,
  ) =
    rlm
      .validateRequestAndConsumeTraffic(
        request,
        sequencingTime,
        SyncCryptoClient
          .getSnapshotForTimestamp(cryptoClient, sequencingTime, None, warnIfApproximate = false)
          .futureValueUS
          .ipsSnapshot,
        submissionTimestampO = None,
        latestSequencerEventTimestamp = None,
        warnIfApproximate = false,
        orderingSequencerId = DefaultTestIdentities.sequencerId,
      )
      .value
      .map { result =>
        result match {
          case Right(Some(receipt)) =>
            store.store(Seq(receipt.toTrafficConsumed(sender, sequencingTime))).futureValueUS
          case Left(err: AboveTrafficLimit) =>
            store.store(Seq(err.trafficState.toTrafficConsumed(sender))).futureValueUS
          case _ => () // no receipt: nothing to save
        }
        result
      }
      .failOnShutdown

  "a sequencer that restarts between a discarded incorrect-cost event and a later correctly-costed " +
    "one" should {
      "reach the same accept/reject verdict for that later event as a peer that stayed up" in {
        // Separate stores: real sequencer nodes each have their own database.
        def freshlySeededStore() = {
          val store = new InMemoryTrafficConsumedStore(loggerFactory)
          store.store(Seq(TrafficConsumed.init(sender, t0))).futureValueUS
          store
        }
        val liveNodeStore = freshlySeededStore()

        // Both nodes agree the correct cost is 1, so event 2 (cost 1) is genuinely correct on both
        // -- only their traffic state can differ. Event 1 submits cost 0 (always affordable, so it
        // reaches the cost check) to get discarded as wrong-cost.
        val nodeThatStaysUp =
          mkRateLimiter(
            defaultTrafficPurchasedManager,
            liveNodeStore,
            mkEventCostCalculator(correctCost = NonNegativeLong.tryCreate(1)),
          )

        for {
          // Event 1: wrong cost, no submission timestamp, so it's always IncorrectEventCost.Error
          // (never merely outdated) and gets discarded.
          incorrectCostResult <- consumeAndPersistLikeProduction(
            nodeThatStaysUp,
            liveNodeStore,
            mkSubmission(NonNegativeLong.zero, "bad-cost"),
            t1,
          )
        } yield {
          incorrectCostResult.left.map(_.getClass.getSimpleName) shouldBe Left(
            "Error" // SequencerRateLimitError.IncorrectEventCost.Error
          )

          // Models a restart: a fresh instance, store seeded only up to t0, same as the start.
          val restartedNodeStore = freshlySeededStore()
          val nodeThatRestarts =
            mkRateLimiter(
              defaultTrafficPurchasedManager,
              restartedNodeStore,
              mkEventCostCalculator(correctCost = NonNegativeLong.tryCreate(1)),
            )
          val restartedNodeResult = consumeAndPersistLikeProduction(
            nodeThatRestarts,
            restartedNodeStore,
            mkSubmission(NonNegativeLong.tryCreate(1), "ordinary"),
            t2,
          ).futureValue

          // Event 2: ordinary, correctly costed. Run last so nodeThatRestarts can't see its effect.
          val liveNodeResult = consumeAndPersistLikeProduction(
            nodeThatStaysUp,
            liveNodeStore,
            mkSubmission(NonNegativeLong.tryCreate(1), "ordinary"),
            t2,
          ).futureValue

          // With the fix, both nodes deliver event 2.
          withClue(s"live node: $liveNodeResult, restarted node: $restartedNodeResult") {
            liveNodeResult.isRight shouldBe true
            restartedNodeResult.isRight shouldBe true
          }
        }
      }
    }
}
