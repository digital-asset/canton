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
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.integration.bootstrap.{
  NetworkBootstrapper,
  NetworkTopologyDescription,
}
import com.digitalasset.canton.integration.{
  CommunityIntegrationTest,
  ConfigTransforms,
  EnvironmentDefinition,
  SharedEnvironment,
  TestConsoleEnvironment,
}
import com.digitalasset.canton.networking.grpc.ClientChannelBuilder
import com.digitalasset.canton.sequencer.api.v30.SequencerConnect.{
  RegisterOnboardingTopologyTransactionsRequest,
  VerifyActiveRequest,
}
import com.digitalasset.canton.sequencer.api.v30.SequencerConnectServiceGrpc
import com.digitalasset.canton.validation.ProtoUnvalidatedSeq
import io.grpc.{Status, StatusRuntimeException}
import monocle.macros.syntax.lens.*

/** Covers that the limiter installed by
  * [[com.digitalasset.canton.synchronizer.server.DynamicGrpcServer]] actually rejects a request on
  * a real server.
  *
  * The interceptor is attached to each registered service, so the sequencer has to be initialized
  * for a limited method to exist at all. Only one method is limited, chosen so that nothing the
  * synchronizer itself does needs it.
  */
class SequencerPublicApiRateLimitRejectionIntegrationTest
    extends CommunityIntegrationTest
    with SharedEnvironment {

  // only a participant onboarding itself calls this, see ParticipantTopologyDispatcher, and no
  // participant connects in this suite, so neither the bootstrap nor the mediator needs it
  private val limitedMethod =
    SequencerConnectServiceGrpc.METHOD_REGISTER_ONBOARDING_TOPOLOGY_TRANSACTIONS.getFullMethodName

  // only GrpcSequencerConnectClient calls this, on behalf of a connecting participant, so it is
  // free for the same reason as the method above
  private val perClientIpLimitedMethod =
    SequencerConnectServiceGrpc.METHOD_VERIFY_ACTIVE.getFullMethodName

  override lazy val environmentDefinition: EnvironmentDefinition =
    EnvironmentDefinition.P2S1M1_Manual
      .addConfigTransform(
        ConfigTransforms.updateAllSequencerConfigs_(
          _.focus(_.publicApi.rateLimiting).replace(
            Some(
              RateLimitersConfig(
                // everything the synchronizer needs stays effectively unlimited
                default = PerClientIpRateLimitConfig(ratePerSecond = 1000000),
                global = PerClientIpRateLimitConfig(ratePerSecond = 1000000),
                // the method under test admits nothing at all, so the rejection does not depend on
                // how fast a loaded CI runner can send requests
                rateLimiters = Map(
                  limitedMethod -> PerClientIpRateLimitConfig(ratePerSecond = 0),
                  // this one stays unlimited as a method and admits nothing per client IP, so a
                  // rejection proves that a real client IP was resolved from the connection. With
                  // no IP, PerAttributeRateLimiter.markRun(None) admits everything and the call
                  // would go through.
                  perClientIpLimitedMethod -> PerClientIpRateLimitConfig(
                    ratePerSecond = 1000000,
                    perClientIp = PerAttributeRateLimitConfig(
                      enabled = true,
                      limit = RateLimitConfig(ratePerSecond = 0),
                    ),
                  ),
                ),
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

  private def rejectionOf[A](
      call: SequencerConnectServiceGrpc.SequencerConnectServiceBlockingStub => A
  )(implicit env: TestConsoleEnvironment): StatusRuntimeException = {
    import env.*

    val channel = ClientChannelBuilder
      .createChannelBuilderToTrustedServer(sequencer1.config.publicApi.clientConfig)(
        environment.executionContext
      )
      .build()

    try
      loggerFactory.suppressWarningsAndErrors(
        intercept[StatusRuntimeException](call(SequencerConnectServiceGrpc.blockingStub(channel)))
      )
    finally channel.shutdownNow().discard
  }

  "Sequencer public api rate limiting" should {

    "reject a request to a method whose limit admits nothing" in { implicit env =>
      val error = rejectionOf(
        _.registerOnboardingTopologyTransactions(
          // the limiter rejects the call before the service sees it, so an empty request is enough
          RegisterOnboardingTopologyTransactionsRequest(
            topologyTransactions = ProtoUnvalidatedSeq(Seq.empty)
          )
        )
      )

      // SERVER_OVERLOADED is a ContentionOnSharedResources error, which maps to ABORTED. The error
      // overrides the retry hint of that category and asks for a retry after 5 seconds.
      error.getStatus.getCode shouldBe Status.Code.ABORTED
      error.getStatus.getDescription should include("SERVER_OVERLOADED")
      error.getStatus.getDescription should include(s"limiter: $limitedMethod")
    }

    "reject a request whose per client IP limit admits nothing" in { implicit env =>
      val error = rejectionOf(_.verifyActive(VerifyActiveRequest()))

      error.getStatus.getCode shouldBe Status.Code.ABORTED
      // the limiter that rejected is named in the error, so this shows that the rejection came
      // from the per client IP limiter and not from the method limit, which admits a million
      // requests per second here. The per client IP limiter can only have rejected if an IP was
      // resolved from the connection, because it admits everything without one.
      error.getStatus.getDescription should include(
        s"limiter: per-client-ip $perClientIpLimitedMethod"
      )
    }
  }
}
