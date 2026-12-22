// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.sequencer.bftordering

import com.digitalasset.canton.config.CantonRequireTypes.InstanceName
import com.digitalasset.canton.integration.plugins.UseBftSequencer
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  EnvironmentDefinition,
  SharedEnvironment,
}
import com.digitalasset.canton.logging.SuppressionRule
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.EndpointId
import org.slf4j.event.Level

import scala.concurrent.duration.DurationInt

class BftSelfConnectionIntegrationTest extends CommunityIntegrationTest with SharedEnvironment {

  override protected def environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P0_S1M1

  private val bftPlugin = new UseBftSequencer(loggerFactory)
  registerPlugin(bftPlugin)

  "a configured self endpoint" should {
    "stop reconnecting until removed and re-added" in { implicit env =>
      import env.*

      val endpoints = bftPlugin.p2pEndpoints.get.valueOrFail("Missing P2P endpoints")
      val endpoint = endpoints(InstanceName.tryCreate("sequencer1"))
      val endpointId = EndpointId(
        endpoint.address,
        endpoint.port,
        endpoint.tlsConfig.exists(_.enabled),
      )

      loggerFactory.assertLogsSeq(
        SuppressionRule.Level(Level.INFO) ||
          (SuppressionRule.Level(Level.WARN) && SuppressionRule.LoggerNameContains(
            "P2PGrpcConnectionState"
          ))
      )(
        {
          sequencer1.bft.add_peer_endpoint(endpoint)
          try {
            def countEndpointMessages(text: String): Int =
              loggerFactory.fetchRecordedLogEntries.count(entry =>
                entry.message.contains(text) && entry.message.contains(endpoint.port.toString)
              )
            def channelCount: Int = countEndpointMessages("Creating a gRPC channel to")
            def pauseCount: Int = countEndpointMessages("Not reconnecting to P2P endpoint")

            // Observe a real dial, self-detection, and the disconnect's suppressed reconnect.
            eventually() {
              channelCount should be >= 1
              countEndpointMessages("the endpoint resolves to this node") should be >= 1
              pauseCount should be >= 1
            }
            val pausedCount = channelCount
            // A duplicate add leaves the configured endpoint paused.
            sequencer1.bft.add_peer_endpoint(endpoint)
            always(3.seconds, pollIntervalMs = 100) {
              channelCount shouldBe pausedCount
            }
            sequencer1.bft.list_configured_peer_endpoints().map(_._1.port) should contain(
              endpoint.port
            )
            val initialPauseCount = pauseCount
            // A genuine remove and re-add starts a new dial, which must pause again.
            sequencer1.bft.remove_peer_endpoint(endpointId)
            sequencer1.bft.add_peer_endpoint(endpoint)
            eventually() {
              channelCount should be > pausedCount
              pauseCount should be > initialPauseCount
            }
            val retriedCount = channelCount
            always(3.seconds, pollIntervalMs = 100) {
              channelCount shouldBe retriedCount
            }
          } finally {
            sequencer1.bft.remove_peer_endpoint(endpointId)
          }
          sequencer1.bft
            .list_configured_peer_endpoints()
            .map(_._1.port) should not contain endpoint.port
        },
        _ => succeed,
      )
    }
  }
}
