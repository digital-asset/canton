// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.integration.tests.sequencer

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.config.{
  PerAttributeRateLimitConfig,
  PerClientIpRateLimitConfig,
  RateLimitConfig,
  RateLimitersConfig,
}
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
}
import monocle.macros.syntax.lens.*

/** The sequencer public api is the only api that installs
  * [[com.digitalasset.canton.networking.grpc.ratelimiting.IpAwareRateLimitInterceptor]], see
  * [[com.digitalasset.canton.synchronizer.server.DynamicGrpcServer]]. This covers that a node
  * starts with the section configured, that the limiter is built from it, and that ordinary traffic
  * passes through the limiter untouched.
  *
  * The rejection of a request is covered by
  * [[SequencerPublicApiRateLimitRejectionIntegrationTest]].
  */
class SequencerPublicApiRateLimitingIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment {

  // high enough that nothing a healthy synchronizer does comes near it, so the test cannot become
  // flaky on a loaded CI runner, while every request still goes through the limiter
  private val ample = 1000000.0

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2S1M1_Manual
      .addConfigTransform(
        ConfigTransforms.updateAllSequencerConfigs_(
          _.focus(_.publicApi.rateLimiting).replace(
            Some(
              RateLimitersConfig(
                default = PerClientIpRateLimitConfig(
                  ratePerSecond = ample,
                  // the per client IP dimension is off by default, so it is enabled here to cover
                  // the client IP resolution and the CIDR overrides on a real server
                  perClientIp = PerAttributeRateLimitConfig(
                    limit = RateLimitConfig(ratePerSecond = ample),
                    attributeOverrides = Map(
                      "127.0.0.0/8" -> RateLimitConfig(ratePerSecond = ample)
                    ),
                  ),
                ),
                global = PerClientIpRateLimitConfig(ratePerSecond = ample),
              )
            )
          )
        )
      )
      .withSetup { implicit env =>
        import env.*
        nodes.local.start()
        new NetworkBootstrapper(
          NetworkTopologyDescription(
            daName.unwrap,
            synchronizerOwners = Seq(sequencer1),
            synchronizerThreshold = PositiveInt.one,
            sequencers = Seq(sequencer1),
            mediators = Seq(mediator1),
          )
        )(env).bootstrap()
      }

  "Sequencer public api rate limiting" should {

    "build the interceptor from the config and leave ordinary traffic alone" in { implicit env =>
      import env.*

      // the node started and bootstrapped above, so the section parsed, passed config validation,
      // and the limiter was built before the server was bound
      sequencer1.underlying.value.rateLimiter shouldBe defined

      participant1.synchronizers.connect_local(sequencer1, daName)
      participant1.health.ping(participant1)
    }

  }
}
