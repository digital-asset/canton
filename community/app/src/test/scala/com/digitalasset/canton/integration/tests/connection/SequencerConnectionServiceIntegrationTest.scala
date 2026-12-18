// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.connection

import com.digitalasset.canton.SequencerAlias
import com.digitalasset.canton.admin.api.client.data.{
  GrpcSequencerConnection,
  SequencerConnection,
  SequencerConnectionPoolDelays,
  SequencerConnectionValidation,
  SequencerConnections,
  SubmissionRequestAmplification,
}
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, PositiveInt}
import com.digitalasset.canton.console.InstanceReference
import com.digitalasset.canton.integration.bootstrap.NetworkTopologyDescription.MediatorSequencersConfiguration
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.plugins.{UseBftSequencer, UsePostgres}
import com.digitalasset.canton.integration.tests.bftsequencer.AwaitsBftSequencerAuthenticationDisseminationQuorum
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.logging.SuppressingLogger.LogEntryOptionality.OptionalMany
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.sequencing.client.pool.{
  SequencerConnectionPool,
  SequencerSubscriptionPool,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.SequencingParameters
import com.digitalasset.canton.time.PositiveFiniteDuration
import org.slf4j.event.Level.INFO

import scala.concurrent.duration.DurationInt
import scala.jdk.DurationConverters.ScalaDurationOps

sealed trait SequencerConnectionServiceIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment
    with AwaitsBftSequencerAuthenticationDisseminationQuorum {

  override def environmentDefinition: EnvironmentDefinition =
    // even though the test only needs to work with 2 sequencers, we need 4 sequencers
    // in order to be able to crash one and things still work with the BFT orderer
    EnvironmentDefinition.P2S4M1_Config
      .addConfigTransforms(ConfigTransforms.setSequencerInfoTimeout(2.second))
      .withNetworkBootstrap { implicit env =>
        import env.*
        new NetworkBootstrapper(
          NetworkTopologyDescription(
            daName,
            synchronizerOwners = Seq[InstanceReference](sequencer1, mediator1),
            synchronizerThreshold = PositiveInt.one,
            sequencers = Seq(sequencer1, sequencer2, sequencer3, sequencer4),
            mediators = Seq(mediator1),
            overrideMediatorToSequencers = Some(
              Map(
                mediator1 -> MediatorSequencersConfiguration(
                  Seq(sequencer1, sequencer2),
                  trustThreshold = PositiveInt.one,
                  livenessMargin = NonNegativeInt.zero,
                )
              )
            ),
          )
        )
      }

  "SequencerConnectionService" must {
    "Allow modifying the pool configuration" in { implicit env =>
      import env.*

      val connectionsConfig = Seq(sequencer1, sequencer2)
        .map(s =>
          s.config.publicApi.clientConfig
            .asSequencerConnection(SequencerAlias.tryCreate(s.name), sequencerId = None)
            .value
        )
        .map(SequencerConnection.fromInternal)

      // Before connecting participants to sequencers, ensure a dissemination quorum
      waitUntilAllBftSequencersAuthenticateDisseminationQuorum()

      clue("connect participant1 to all sequencers") {
        participant1.synchronizers.connect_bft(
          connections = connectionsConfig,
          sequencerTrustThreshold = PositiveInt.one,
          sequencerLivenessMargin = NonNegativeInt.zero,
          submissionRequestAmplification = SubmissionRequestAmplification.NoAmplification,
          synchronizerAlias = daName,
          physicalSynchronizerId = Some(daId),
          validation = SequencerConnectionValidation.Disabled,
          // Set delay before a failing connection starts logging warnings ridiculously long
          // so that it does not interfere with the test
          sequencerConnectionPoolDelays =
            SequencerConnectionPoolDelays.default.withWarnValidationDelay(1.day),
        )
      }

      participant1.health.ping(participant1.id)

      mediator1.sequencer_connection.get().value.sequencerTrustThreshold shouldBe PositiveInt.one

      clue("reconfigure mediator's trust threshold") {
        loggerFactory.assertLogsSeq(
          SuppressionRule.LevelAndAbove(INFO) && (SuppressionRule
            .forLogger[SequencerConnectionPool] || SuppressionRule
            .forLogger[SequencerSubscriptionPool])
        )(
          mediator1.sequencer_connection.modify_connections {
            _.withSequencerTrustThreshold(PositiveInt.two).valueOrFail("set trust threshold to 2")
          },
          forExactly(2, _)(_.infoMessage should include("Configuration updated")),
        )

        mediator1.sequencer_connection.get().value.sequencerTrustThreshold shouldBe PositiveInt.two

        // The mediator is still functional
        participant1.health.ping(participant1.id)
      }

      clue("reconfigure mediator's connections to use a single connection") {
        mediator1.sequencer_connection.modify_connections { old =>
          SequencerConnections.tryMany(
            connectionsConfig.drop(1),
            sequencerTrustThreshold = PositiveInt.one,
            old.sequencerLivenessMargin,
            old.submissionRequestAmplification,
            old.sequencerConnectionPoolDelays,
            old.subscriptionLivenessLimits,
          )
        }

        // The configuration has changed
        mediator1.sequencer_connection
          .get()
          .value
          .connections
          .forgetNE
          .loneElement shouldBe connectionsConfig(1)

        // The mediator is still functional
        participant1.health.ping(participant1.id)
      }

      clue("fail to reconfigure mediator's connections if validation fails") {
        sequencer1.stop()

        assertThrowsAndLogsCommandFailures(
          mediator1.sequencer_connection.modify_connections { old =>
            SequencerConnections.tryMany(
              connectionsConfig,
              sequencerTrustThreshold = PositiveInt.two,
              old.sequencerLivenessMargin,
              old.submissionRequestAmplification,
              old.sequencerConnectionPoolDelays,
              old.subscriptionLivenessLimits,
            )
          },
          _.commandFailureMessage should include(
            "FAILED_PRECONDITION/TimeoutError(Connection pool failed to initialize"
          ),
        )

        // Wrap the configuration check and the eventually block in a single unordered log
        // assertion to continuously suppress background warnings while the sequencer is down.
        loggerFactory.assertLogsUnorderedOptional(
          {
            // The configuration has not changed
            mediator1.sequencer_connection
              .get()
              .value
              .connections
              .forgetNE
              .loneElement shouldBe connectionsConfig(1)

            // The mediator is still functional
            // We possibly need to retry, because if participant1 has a single subscription on sequencer2, it will not detect
            // that sequencer1 is down until it first sends to it, and could therefore still pick it for the first send.
            // An alternative would be to use amplification.
            eventually(timeUntilSuccess = 3.minute) {
              participant1.health.maybe_ping(participant1.id, timeout = 10.seconds) shouldBe defined
            }
          },
          (
            OptionalMany,
            _.warningMessage should include regex
              raw"Request failed for server-.*\. Is the server running\? Did you configure the server address as 0\.0\.0\.0\?" +
              raw" Are you using the right TLS settings\?",
          ),
          (
            OptionalMany,
            _.warningMessage should include regex raw"Response message for request.*timed out at",
          ),
        )
      }
    }

    "Fail to modify a sequencer connection with an unknown alias" in { implicit env =>
      import env.*

      val unknownAlias = SequencerAlias.tryCreate("unknown-sequencer")

      val connectionsBefore = mediator1.sequencer_connection.get().value

      assertThrowsAndLogsCommandFailures(
        mediator1.sequencer_connection.modify(identity, unknownAlias),
        _.commandFailureMessage should include(
          "not found in the sequencer connections"
        ),
      )

      mediator1.sequencer_connection.get().value shouldBe connectionsBefore
    }

    "Modify a sequencer connection selected by sequencer id" in { implicit env =>
      import env.*

      val sequencer2Alias = SequencerAlias.tryCreate(sequencer2.name)

      clue("fail to modify a sequencer connection with an unknown sequencer id") {
        val connectionsBefore = mediator1.sequencer_connection.get().value
        connectionsBefore.aliasToConnection(sequencer2Alias).sequencerId shouldBe None

        assertThrowsAndLogsCommandFailures(
          mediator1.sequencer_connection.modify(identity, sequencer2.id),
          _.commandFailureMessage should include(
            s"Sequencer id ${sequencer2.id} not found in the sequencer connections"
          ),
        )

        mediator1.sequencer_connection.get().value shouldBe connectionsBefore
      }

      clue("set the sequencer id of the connection selected by sequencer alias") {
        mediator1.sequencer_connection.modify(_.withSequencerId(sequencer2.id), sequencer2Alias)

        mediator1.sequencer_connection
          .get()
          .value
          .aliasToConnection(sequencer2Alias)
          .sequencerId shouldBe Some(sequencer2.id)
      }

      clue("modify the connection selected by sequencer id") {
        val connectionsBefore = mediator1.sequencer_connection.get().value
        val connectionBefore = connectionsBefore.aliasToConnection(sequencer2Alias) match {
          case grpc: GrpcSequencerConnection => grpc
          case other => fail(s"Unexpected sequencer connection: $other")
        }
        val newConnection = connectionBefore.copy(sequencerId = None)

        mediator1.sequencer_connection.modify(_ => newConnection, sequencer2.id)

        mediator1.sequencer_connection.get().value shouldBe connectionsBefore
          .modify(sequencer2.id, _ => newConnection)
          .value
      }

      participant1.health.ping(participant1.id)
    }
  }
}

class SequencerConnectionServiceIntegrationTestDefault
    extends SequencerConnectionServiceIntegrationTest {
  registerPlugin(new UsePostgres(loggerFactory))
  registerPlugin(
    new UseBftSequencer(
      loggerFactory,
      sequencingParameters = Some(
        SequencingParameters.create(
          pbftViewChangeTimeout = PositiveFiniteDuration.tryCreate(1.second.toJava),
          segmentLength = SequencingParameters.DefaultSegmentLength,
          blacklistLeaderSelectionPolicyConfig =
            SequencingParameters.DefaultLeaderSelectionPolicyConfig,
        )(testedProtocolVersion)
      ),
    )
  )
}
