// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.traffic

import com.digitalasset.canton.config
import com.digitalasset.canton.config.RequireTypes.NonNegativeLong
import com.digitalasset.canton.data.CantonTimestamp
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UseH2}
import com.digitalasset.canton.integration.tests.TrafficBalanceSupport
import com.digitalasset.canton.integration.util.{TestUtils, TrafficControlUtils}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.topology.transaction.TopologyChangeOp
import com.digitalasset.canton.topology.{Member, ParticipantId}
import com.digitalasset.canton.version.ProtocolVersion

/** Checks that `traffic_state_of_members_at_timestamp` handles onboarding, revoked and disabled
  * members. The rest of the command is covered in the traffic control and sequencer pruning tests.
  * A separate suite as it changes the members for good.
  */
trait TrafficStateAtTimestampIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with TrafficBalanceSupport {

  override def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P3_S1M1
      .withSetup { implicit env =>
        import env.*
        participants.local.foreach { participant =>
          participant.start()
          participant.health.wait_for_running()
          participant.synchronizers.connect_local(sequencer1, daName)
        }
      }
      .withTrafficControl(
        TestUtils.waitForTargetTimeOnSynchronizerNode(wallClock.now, logger),
        // A non-zero base traffic rate, so that extrapolating the base traffic changes the state
        trafficControlParameters = TrafficControlUtils.predictableTraffic.copy(
          maxBaseTrafficAmount = NonNegativeLong.tryCreate(1000000L),
          maxBaseTrafficAccumulationDuration = config.PositiveFiniteDuration.ofHours(10L),
        ),
        topUpAllMembers = true,
        disableCommitments = true,
      )

  "traffic_state_of_members_at_timestamp" should {

    // Purchasing traffic for an unregistered member is rejected below PV37
    "return an onboarding member only when asked to" onlyRunWithOrGreaterThan ProtocolVersion.v37 in {
      implicit env =>
        import env.*
        def latestTimestamp(): CantonTimestamp = sequencer1.traffic_control
          .traffic_state_of_members(Seq(participant1.id))
          .trafficStates(participant1.id)
          .timestamp
          .immediatePredecessor
        val onboarding: Member = ParticipantId("onboarding-participant")
        val tsBefore = latestTimestamp()
        sendTopUp(onboarding, NonNegativeLong.tryCreate(7000))
        eventually() {
          sequencer1.traffic_control
            .traffic_state_of_members(Seq(onboarding), includeOnboardingMembers = true)
            .trafficStates should contain key onboarding
        }
        participant1.health.ping(participant2)
        val ts = latestTimestamp()
        loggerFactory.suppressWarningsAndErrors(eventually(retryOnTestFailuresOnly = false) {
          def at(requested: Seq[Member], include: Boolean, timestamp: CantonTimestamp = ts) =
            sequencer1.traffic_control
              .traffic_state_of_members_at_timestamp(requested, timestamp, include)
              .trafficStates
          at(Seq(onboarding), include = true)(onboarding).extraTrafficPurchased.value shouldBe 7000L
          at(Seq.empty, include = true).keySet should contain(onboarding)
          at(Seq(onboarding), include = false) shouldBe empty
          at(Seq.empty, include = false).keySet should not contain onboarding
          // Before the purchase it was not onboarding
          at(Seq(onboarding), include = true, tsBefore) shouldBe empty
        })
    }

    "still return a revoked participant at a later timestamp" in { implicit env =>
      import env.*
      def latestTimestamp(): CantonTimestamp = sequencer1.traffic_control
        .traffic_state_of_members(Seq(participant1.id))
        .trafficStates(participant1.id)
        .timestamp
        .immediatePredecessor

      participant3.topology.synchronizer_trust_certificates.propose(
        participant3.id,
        daId,
        store = Some(daId),
        change = TopologyChangeOp.Remove,
        // the sequencer removes the participant as soon as it sees the revocation
        synchronize = None,
      )
      participant3.synchronizers.disconnect(daName)
      // Wait until the revocation is effective, so that it precedes the timestamps read below
      eventually() {
        sequencer1.traffic_control
          .traffic_state_of_all_members()
          .trafficStates
          .keySet should not contain participant3.id
      }
      participant1.health.ping(participant2)
      val tsAfterRevocation = latestTimestamp()
      participant1.health.ping(participant2)
      val tsLater = latestTimestamp()
      tsLater should be > tsAfterRevocation

      // The head block is persisted just after traffic, so a very recent timestamp is briefly "in the
      // future", which fails the command, and logs, until persistence catches up
      loggerFactory.suppressWarningsAndErrors(eventually(retryOnTestFailuresOnly = false) {
        def at(member: Member, timestamp: CantonTimestamp) =
          sequencer1.traffic_control
            .traffic_state_of_members_at_timestamp(Seq(member), timestamp)
            .trafficStates(member)
        val atAfter = at(participant3.id, tsAfterRevocation)
        val atLater = at(participant3.id, tsLater)
        // Sanity check: the base traffic of a member that is still active changes between the
        // timestamps, so extrapolating would show
        at(participant1.id, tsLater).baseTrafficRemainder should not be
          at(participant1.id, tsAfterRevocation).baseTrafficRemainder
        // Not extrapolated past the revocation
        atLater shouldBe atAfter.copy(timestamp = atLater.timestamp)
        // All members include it
        sequencer1.traffic_control
          .traffic_state_of_members_at_timestamp(Seq.empty, tsLater)
          .trafficStates
          .keySet should contain(participant3.id)
      })
    }

    "return a disabled member" in { implicit env =>
      import env.*
      sequencer1.repair.disable_member(participant2.id)
      val ts = sequencer1.traffic_control
        .traffic_state_of_members(Seq(participant1.id))
        .trafficStates(participant1.id)
        .timestamp
        .immediatePredecessor
      loggerFactory.suppressWarningsAndErrors(eventually(retryOnTestFailuresOnly = false) {
        val all = sequencer1.traffic_control
          .traffic_state_of_members_at_timestamp(Seq.empty, ts)
          .trafficStates
          .keySet
        all should contain(participant2.id)
        all should not contain sequencer1.id
      })
    }
  }
}

class TrafficStateAtTimestampIntegrationTestH2 extends TrafficStateAtTimestampIntegrationTest {
  registerPlugin(new UseH2(loggerFactory))
  registerPlugin(new UseBftSequencer(loggerFactory))
}
