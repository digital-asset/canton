// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc

import com.digitalasset.canton.HasExecutionContext
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.crypto.SynchronizerCryptoClient
import com.digitalasset.canton.sequencing.authentication.AuthenticationTokenManagerConfig
import com.digitalasset.canton.synchronizer.metrics.SequencerMetrics
import com.digitalasset.canton.synchronizer.sequencer.AuthenticationServices
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.SequencerNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  AuthenticationInitialState,
  PlainTextP2PEndpoint,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.PekkoP2PGrpcNetworking.PekkoP2PGrpcNetworkManager
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.{
  PekkoActorContext,
  PekkoEnv,
  PekkoModuleSystem,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.memory.InMemoryP2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.Module.ModuleControl
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PAddress,
  P2PConnectionEventListener,
}
import com.digitalasset.canton.synchronizer.sequencing.authentication.MemberAuthenticationService
import com.digitalasset.canton.synchronizer.sequencing.authentication.grpc.SequencerAuthenticationServerInterceptor
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.BftOrderingMessage
import com.digitalasset.canton.synchronizer.sequencing.service.GrpcSequencerAuthenticationService
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.topology.DefaultTestIdentities
import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.Executors
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

class PekkoP2PGrpcNetworkManagerTest
    extends AnyWordSpec
    with BftSequencerBaseTest
    with HasExecutionContext {
  "PekkoP2PGrpcNetworkManager" should {
    "handle weird url characters not allowed in pekko paths" in {

      val psId =
        DefaultTestIdentities.physicalSynchronizerId.copy(protocolVersion = testedProtocolVersion)
      val sequencer1 = DefaultTestIdentities.sequencerId
      val thisNode = SequencerNodeId.toBftNodeId(sequencer1)
      val state = new P2PGrpcConnectionState(thisNode, loggerFactory)
      val store = new InMemoryP2PEndpointsStore(Set.empty)
      val executor = Executors.newSingleThreadExecutor()
      val inputModule = mock[ModuleRef[BftOrderingMessage]]
      val events = mock[P2PConnectionEventListener]
      val clock = new SimClock(loggerFactory = loggerFactory)
      val connectionManager = new P2PGrpcConnectionManager(
        pvv = testedProtocolVersionValidation,
        thisNode = thisNode,
        p2pConnectionManagementConfig = P2PConnectionManagementConfig(),
        p2pGrpcConnectionState = state,
        p2pEndpointsStore = store,
        authenticationInitialState = Some(
          AuthenticationInitialState(
            psId = psId,
            sequencerId = sequencer1,
            authenticationServices = AuthenticationServices(
              mock[SynchronizerCryptoClient],
              mock[MemberAuthenticationService],
              mock[GrpcSequencerAuthenticationService],
              mock[SequencerAuthenticationServerInterceptor],
            ),
            authTokenConfig = AuthenticationTokenManagerConfig(),
            serverToClientAuthenticationEndpoint = None,
            clock = clock,
          )
        ),
        serverToClientAuthenticationEndpoint = None,
        p2pConnectionEventListener = events,
        p2pNetworkIn = inputModule,
        metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
        clock = clock,
        transportMetricsConfig = P2PTransportMetricsConfig(),
        longRunningExecutor = executor,
        timeouts = timeouts,
        loggerFactory = loggerFactory,
      )
      val config = BftBlockOrdererConfig()
      val manager = new PekkoP2PGrpcNetworkManager(
        connectionManager,
        config,
        timeouts,
        loggerFactory,
        SequencerMetrics.noop(getClass.getName).bftOrdering,
      )

      val attacker = BftNodeId("attacker")
      val port = Port.tryCreate(12345)
      val weirdAddress =
        P2PAddress.NodeId(attacker, Some(PlainTextP2PEndpoint("[::ffff:127.0.0.1]", port)))
      val bftOrderingMetrics = SequencerMetrics.noop(getClass.getName).bftOrdering

      val setupResult = scala.concurrent.Promise[org.scalatest.Assertion]()
      val behaviour = Behaviors.setup[ModuleControl[PekkoEnv, Unit]] { context =>
        val isOrdererHealthy = new AtomicBoolean(true)
        val moduleSystem = new PekkoModuleSystem(
          underlyingRootActorContext = context,
          exitOnFatalFailures = true,
          isOrdererHealthy = isOrdererHealthy,
          metrics = bftOrderingMetrics,
          loggerFactory = loggerFactory,
        )
        val pekkoContext = PekkoActorContext[Unit](
          moduleSystem = moduleSystem,
          underlying = context,
          moduleNameForMetrics = "foo",
          exitOnFatalFailures = true,
          isOrdererHealthy = isOrdererHealthy,
          outstandingMessages = new AtomicInteger(0),
          loggerFactory = loggerFactory,
        )
        val _ = setupResult.complete(scala.util.Try {
          noException should be thrownBy {
            manager.createNetworkRef(pekkoContext, weirdAddress)
          }
        })
        Behaviors.ignore
      }
      val system = ActorSystem(behaviour, "PekkoP2PGrpcNetworkManagerTest")
      try {
        setupResult.future.futureValue
      } finally {
        system.terminate()
        val _ = system.whenTerminated.futureValue
      }
    }
  }
}
