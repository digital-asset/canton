// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p

import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName, MetricsContext}
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.config.RequireTypes.{NonNegativeInt, Port, PositiveInt}
import com.digitalasset.canton.discard.Implicits.DiscardOps
import com.digitalasset.canton.lifecycle.UnlessShutdown
import com.digitalasset.canton.logging.{
  NamedLoggerFactory,
  NamedLogging,
  SuppressionRule,
  TracedLogger,
}
import com.digitalasset.canton.synchronizer.block.BlockFormat
import com.digitalasset.canton.synchronizer.metrics.{
  BftOrderingMetrics,
  SequencerHistograms,
  SequencerMetrics,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest.FakeSigner
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.admin.SequencerBftAdminData.{
  PeerConnectionStatus,
  PeerEndpointHealth,
  PeerEndpointHealthStatus,
  PeerNetworkStatus,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcConnectionManager.PeerSender
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  P2PEndpoint,
  PlainTextP2PEndpoint,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication.P2PAddAuthTokenHeaderGrpcServerInterceptor
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.{
  P2PGrpcConnectionManager,
  P2PGrpcConnectionState,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.PekkoEnv
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  DefaultSendBlacklistTtl,
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.P2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.memory.GenericInMemoryP2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.{
  ProgrammableUnitTestContext,
  ProgrammableUnitTestEnv,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  EpochNumber,
  WorkflowId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.availability.BatchId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.{
  Membership,
  OrderingTopologyForTesting,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.{
  OrderingRequest,
  OrderingRequestBatch,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.*
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.Availability.RemoteDissemination
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.P2PNetworkOut.BftOrderingNetworkMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.P2PNetworkOutModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PAddress,
  P2PConnectionEventListener,
  P2PConnectionSetupId,
  P2PNetworkManager,
  P2PNetworkRef,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.{
  BftSequencerBaseTest,
  endpointToTestBftNodeId,
  endpointToTestSequencerId,
  fakeIgnoringModule,
  fakeModuleExpectingSilence,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.{
  BftOrderingMessage,
  BftOrderingMessageBody,
}
import com.digitalasset.canton.time.SimClock
import com.digitalasset.canton.tracing.{TraceContext, Traced}
import com.digitalasset.canton.version.ProtocolVersion
import com.google.protobuf.ByteString
import io.grpc.Context
import io.grpc.stub.CallStreamObserver
import org.mockito.captor.ArgCaptor
import org.scalatest.Assertions.fail
import org.scalatest.wordspec.AnyWordSpec
import org.slf4j.event.Level
import org.slf4j.event.Level.WARN
import shapeless.*
import shapeless.HList.*
import shapeless.syntax.std.traversable.*

import java.time.Instant
import java.util.concurrent.ExecutorService
import scala.collection.mutable
import scala.concurrent.duration.DurationInt
import scala.jdk.DurationConverters.ScalaDurationOps
import scala.util.{Failure, Random, Success, Try}

class P2PNetworkOutModuleTest extends AnyWordSpec with BftSequencerBaseTest {

  import P2PNetworkOutModuleTest.*

  implicit val pv: ProtocolVersion = testedProtocolVersion

  private val simClock = new SimClock(loggerFactory = loggerFactory)

  "p2p output" when {
    "ready" should {
      "connect to nodes and " +
        "initialize availability and " +
        "consensus once enough nodes are connected if starting from genesis" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val availabilitySpy =
            spy(fakeIgnoringModule[Availability.Message[ProgrammableUnitTestEnv]])
          val consensusSpy =
            spy(fakeIgnoringModule[Consensus.Message[ProgrammableUnitTestEnv]])
          val outputSpy =
            spy(fakeIgnoringModule[Output.Message[ProgrammableUnitTestEnv]])
          val pruningSpy =
            spy(fakeIgnoringModule[Pruning.Message])
          val (context, state, module, p2pNetworkManager) =
            setupWithDefaultDepsExpectingSilence(
              mempool = mempoolSpy,
              availability = availabilitySpy,
              consensus = consensusSpy,
              output = outputSpy,
              pruning = pruningSpy,
            )

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          import state.*

          // No other node is authenticated
          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections
          initialNodesConnecting shouldBe true
          maxNodesContemporarilyAuthenticated shouldBe 1
          mempoolStarted shouldBe true
          availabilityStarted shouldBe false
          consensusStarted shouldBe false
          outputStarted shouldBe true
          pruningStarted shouldBe true
          verify(mempoolSpy, times(1)).asyncSend(Mempool.Start)
          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
          verify(outputSpy, times(1)).asyncSend(Output.Start)
          verify(pruningSpy, times(1)).asyncSend(Pruning.Start)
          verify(availabilitySpy, never).asyncSend(
            any[Availability.Message[ProgrammableUnitTestEnv]]
          )(any[TraceContext], any[MetricsContext])
          verify(consensusSpy, never).asyncSend(any[Consensus.Message[ProgrammableUnitTestEnv]])(
            any[TraceContext],
            any[MetricsContext],
          )

          // One node authenticates -> weak quorum reached
          val firstSetupId = connect(p2pNetworkManager, otherInitialEndpointsTupled._1)
          authenticate(p2pNetworkManager, otherInitialEndpointsTupled._1)

          context.selfMessages should contain theSameElementsInOrderAs
            Seq[P2PNetworkOut.Network](
              P2PNetworkOut.Network.Connected(
                firstSetupId,
                Some(otherInitialEndpointsTupled._1.id),
              ),
              P2PNetworkOut.Network
                .Authenticated(
                  endpointToTestBftNodeId(otherInitialEndpointsTupled._1),
                  Some(otherInitialEndpointsTupled._1),
                ),
            )
          context.extractSelfMessages().foreach(module.receive)
          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections.toMap
            .updated(
              Some(otherInitialEndpointsTupled._1.id),
              Some(endpointToTestBftNodeId(otherInitialEndpointsTupled._1)),
            )
          initialNodesConnecting shouldBe true
          maxNodesContemporarilyAuthenticated shouldBe 2
          mempoolStarted shouldBe true
          availabilityStarted shouldBe true
          consensusStarted shouldBe false
          outputStarted shouldBe true
          pruningStarted shouldBe true
          verify(availabilitySpy, times(1)).asyncSend(Availability.Start)
          verify(consensusSpy, never).asyncSend(Consensus.Start)

          // One more nodes authenticated -> strong quorum reached
          val secondSetupId = connect(p2pNetworkManager, otherInitialEndpointsTupled._2)
          authenticate(p2pNetworkManager, otherInitialEndpointsTupled._2)

          context.selfMessages should contain theSameElementsInOrderAs
            Seq[P2PNetworkOut.Network](
              P2PNetworkOut.Network.Connected(
                secondSetupId,
                Some(otherInitialEndpointsTupled._2.id),
              ),
              P2PNetworkOut.Network.Authenticated(
                endpointToTestBftNodeId(otherInitialEndpointsTupled._2),
                Some(otherInitialEndpointsTupled._2),
              ),
            )
          context.extractSelfMessages().foreach(module.receive)
          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 3))
          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections.toMap
            .updated(
              Some(otherInitialEndpointsTupled._1.id),
              Some(endpointToTestBftNodeId(otherInitialEndpointsTupled._1)),
            )
            .updated(
              Some(otherInitialEndpointsTupled._2.id),
              Some(endpointToTestBftNodeId(otherInitialEndpointsTupled._2)),
            )
          initialNodesConnecting shouldBe true
          maxNodesContemporarilyAuthenticated shouldBe 3
          mempoolStarted shouldBe true
          availabilityStarted shouldBe true
          consensusStarted shouldBe true
          outputStarted shouldBe true
          pruningStarted shouldBe true
          verify(availabilitySpy, times(1)).asyncSend(Availability.Start)
          verify(consensusSpy, times(1)).asyncSend(Consensus.Start)
        }

      "initialize availability and consensus immediately if NOT starting from genesis" in {
        val mempoolSpy =
          spy(fakeIgnoringModule[Mempool.Message])
        val availabilitySpy =
          spy(fakeIgnoringModule[Availability.Message[ProgrammableUnitTestEnv]])
        val consensusSpy =
          spy(fakeIgnoringModule[Consensus.Message[ProgrammableUnitTestEnv]])
        val outputSpy =
          spy(fakeIgnoringModule[Output.Message[ProgrammableUnitTestEnv]])
        val pruningSpy =
          spy(fakeIgnoringModule[Pruning.Message])
        val (_, state, _, _) =
          setupWithDefaultDepsExpectingSilence(
            mempool = mempoolSpy,
            availability = availabilitySpy,
            consensus = consensusSpy,
            output = outputSpy,
            pruning = pruningSpy,
            isGenesis = false,
          )

        import state.*

        // No other node is authenticated
        p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections
        initialNodesConnecting shouldBe true
        maxNodesContemporarilyAuthenticated shouldBe 1
        mempoolStarted shouldBe true
        availabilityStarted shouldBe true
        consensusStarted shouldBe true
        outputStarted shouldBe true
        pruningStarted shouldBe true
        verify(mempoolSpy, times(1)).asyncSend(Mempool.Start)
        verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
        verify(availabilitySpy, times(1)).asyncSend(Availability.Start)
        verify(consensusSpy, times(1)).asyncSend(Consensus.Start)
        verify(outputSpy, times(1)).asyncSend(Output.Start)
        verify(pruningSpy, times(1)).asyncSend(Pruning.Start)
      }
    }

    "is requested to multicast a network message and " +
      "all nodes are authenticated" should {
        "send the message to all nodes" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          connect(p2pNetworkManager, otherInitialEndpointsTupled._1)
          authenticate(p2pNetworkManager, otherInitialEndpointsTupled._1)
          connect(p2pNetworkManager, otherInitialEndpointsTupled._2)
          authenticate(p2pNetworkManager, otherInitialEndpointsTupled._2)
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating all nodes

          val authenticatedEndpoints =
            Set(otherInitialEndpointsTupled._1, otherInitialEndpointsTupled._2)
          val nodes = authenticatedEndpoints.map(endpointToTestBftNodeId)

          val networkMessageBody = BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)
          module.receive(
            P2PNetworkOut.Multicast(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              nodes,
            )
          )

          authenticatedEndpoints.foreach(
            verify(sendActionSpy, times(1)).apply(
              _,
              BftOrderingMessage(
                "",
                Some(networkMessageBody),
                selfNode,
                sentAt = None,
              ),
            )
          )
        }
      }

    "is requested to multicast a network message and " +
      "only some nodes are authenticated" should {
        "send the message only to authenticated nodes" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          Seq(otherInitialEndpointsTupled._1, otherInitialEndpointsTupled._2).foreach { e =>
            connect(p2pNetworkManager, e)
            authenticate(p2pNetworkManager, e)
          }
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating all nodes

          val node = endpointToTestBftNodeId(otherInitialEndpointsTupled._1)

          val networkMessageBody = BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)
          module.receive(
            P2PNetworkOut.Multicast(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              Set(node),
            )
          )

          val networkSend =
            BftOrderingMessage(
              "",
              Some(networkMessageBody),
              selfNode,
              sentAt = None,
            )
          verify(sendActionSpy, times(1)).apply(
            otherInitialEndpointsTupled._1,
            networkSend,
          )
          verify(sendActionSpy, times(1)).apply(
            any[P2PEndpoint],
            any[BftOrderingMessage],
          )
        }
      }

    "is requested to multicast a network message to self" should {
      "forward it directly to the P2P network in module" in {
        val sendActionSpy =
          spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
        val p2pNetworkInSpy = spy(fakeIgnoringModule[BftOrderingMessage])
        val (context, _, module, _) = setupWithIgnoringDefaultDeps(sendActionSpy, p2pNetworkInSpy)

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        val networkMessageBody = BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)
        module.receive(
          P2PNetworkOut.Multicast(
            P2PNetworkOut.BftOrderingNetworkMessage.Empty,
            Set(selfNode),
          )
        )

        verify(sendActionSpy, never).apply(
          any[P2PEndpoint],
          any[BftOrderingMessage],
        )
        verify(p2pNetworkInSpy, times(1)).asyncSend(
          BftOrderingMessage(
            traceContext = "",
            Some(networkMessageBody),
            selfNode,
            sentAt = None,
          )
        )
      }
    }

    "is sending a network message" should {
      "check if the message is oversized" in {
        val sendActionSpy =
          spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
        val p2pNetworkInSpy = spy(fakeIgnoringModule[BftOrderingMessage])
        val (context, _, module, _) = setupWithIgnoringDefaultDeps(sendActionSpy, p2pNetworkInSpy)

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        val membership = Membership(
          selfNode,
          OrderingTopologyForTesting(
            bftNodeIds.toSet,
            maxRequestPayloadBytes = NonNegativeInt.tryCreate(120),
          ),
          leaders = bftNodeIds,
          blacklistedNodes = Seq.empty,
        )
        module.receive(P2PNetworkOut.Network.TopologyUpdate(membership))

        // serialized size == 105 bytes
        val smallOrderingRequest: Traced[OrderingRequest] = Traced(
          OrderingRequest(BlockFormat.SendTag, messageId = "", ByteString.copyFromUtf8("small"))
        )
        val batch1 = OrderingRequestBatch.create(Seq(smallOrderingRequest), EpochNumber.First)
        val batchId1 = BatchId.from(batch1, logger)
        val remoteBatch1 = RemoteDissemination.RemoteBatch.create(batchId1, batch1, selfNode)
        val networkMessage1 = BftOrderingNetworkMessage.AvailabilityMessage(remoteBatch1.fakeSign)
        assertNoLogs(module.receive(P2PNetworkOut.Multicast(networkMessage1, Set(selfNode))))

        // serialized size == 124 bytes
        val largeOrderingRequest: Traced[OrderingRequest] = Traced(
          OrderingRequest(
            BlockFormat.SendTag,
            messageId = "",
            ByteString.copyFromUtf8("veryLargeOrderingRequest"),
          )
        )
        val batch2 = OrderingRequestBatch.create(Seq(largeOrderingRequest), EpochNumber.First)
        val batchId2 = BatchId.from(batch2, logger)
        val remoteBatch2 = RemoteDissemination.RemoteBatch.create(batchId2, batch2, selfNode)
        val networkMessage2 = BftOrderingNetworkMessage.AvailabilityMessage(remoteBatch2.fakeSign)
        loggerFactory.assertLogs(SuppressionRule.LevelAndAbove(WARN))(
          module.receive(P2PNetworkOut.Multicast(networkMessage2, Set(selfNode))),
          log => {
            log.level shouldBe Level.WARN
            log.message should include("Sending RemoteBatch w/ size")
            log.message should include("is larger than max allowed")
            log.message should include("message will likely be dropped by the receiving peer.")
          },
        )
      }
    }

    "is requested to send a network message to a number of random authenticated peers among a set of possible recipients" should {

      "do it" when {
        "at least one of the possible recipients is authenticated" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          Seq(
            otherInitialEndpointsTupled._1,
            otherInitialEndpointsTupled._2,
            otherInitialEndpointsTupled._3,
          ).foreach { e =>
            connect(p2pNetworkManager, e)
            authenticate(p2pNetworkManager, e)
          }
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating all nodes

          val otherNodeEndpoint1 = otherInitialEndpointsTupled._1
          val otherNodeId1 = endpointToTestBftNodeId(otherNodeEndpoint1)
          val otherNodeEndpoint2 = otherInitialEndpointsTupled._2
          val otherNodeId2 = endpointToTestBftNodeId(otherNodeEndpoint2)
          val possibleRecipients =
            Seq(otherNodeId1, otherNodeId2, endpointToTestBftNodeId(anotherEndpoint))

          val networkMessageBody = BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)
          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              firstChoiceRecipientsPool = possibleRecipients,
              secondChoiceRecipientsPool = None,
              howManyRecipients = PositiveInt.tryCreate(2),
            )
          )

          verify(sendActionSpy, times(1)).apply(
            eqTo(otherNodeEndpoint1),
            eqTo(
              BftOrderingMessage(
                "",
                Some(networkMessageBody),
                sentBy = selfNode,
                sentAt = None,
              )
            ),
          )
          verify(sendActionSpy, times(1)).apply(
            eqTo(otherNodeEndpoint2),
            eqTo(
              BftOrderingMessage(
                "",
                Some(networkMessageBody),
                sentBy = selfNode,
                sentAt = None,
              )
            ),
          )
        }
      }

      "do nothing" when {
        "none among the possible recipients is authenticated" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, _) = setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val possibleRecipients =
            Seq(
              endpointToTestBftNodeId(otherInitialEndpointsTupled._1),
              endpointToTestBftNodeId(otherInitialEndpointsTupled._2),
              endpointToTestBftNodeId(anotherEndpoint),
            )

          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              firstChoiceRecipientsPool = possibleRecipients,
              secondChoiceRecipientsPool = None,
              howManyRecipients = PositiveInt.tryCreate(2),
            )
          )

          verify(sendActionSpy, never).apply(
            any[P2PEndpoint],
            any[BftOrderingMessage],
          )
        }
      }

      "blacklist peers" when {
        "they get retried for a given workflow" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)
          val onRecipientDecisionSpy = spyLambda((_: Seq[BftNodeId]) => ())

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val possibleRecipients = Seq(
            endpointToTestBftNodeId(otherInitialEndpointsTupled._1),
            endpointToTestBftNodeId(otherInitialEndpointsTupled._2),
            endpointToTestBftNodeId(otherInitialEndpointsTupled._3),
          )

          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              possibleRecipients,
              secondChoiceRecipientsPool = None,
              Some(WorkflowId("test-workflow")),
              nodesThatFailed = Seq.empty,
              Some(onRecipientDecisionSpy),
              howManyRecipients = PositiveInt.tryCreate(2),
            )
          )

          // The `onRecipientDecision` callback is also called when there's no authenticated peer
          verify(onRecipientDecisionSpy, times(1)).apply(Seq.empty)

          reset(onRecipientDecisionSpy)

          Seq(
            otherInitialEndpointsTupled._1,
            otherInitialEndpointsTupled._2,
            otherInitialEndpointsTupled._3,
          ).foreach { e =>
            connect(p2pNetworkManager, e)
            authenticate(p2pNetworkManager, e)
          }
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating

          val networkMessageBody = BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)
          val p2pEndpointCaptor = ArgCaptor[P2PEndpoint]
          var initial = true
          for (
            nodesThatTimedOutF <- Seq[() => Seq[BftNodeId]](
              // First send request successful
              () => Seq.empty,
              // Same nodes blacklisted at second send request that were sent to successfully at first send request
              () => p2pEndpointCaptor.values.map(endpointToTestBftNodeId),
              // Third send request successful
              () => Seq.empty,
            )
          ) {
            module.receive(
              P2PNetworkOut.SendToRandomAuthenticated(
                P2PNetworkOut.BftOrderingNetworkMessage.Empty,
                possibleRecipients,
                secondChoiceRecipientsPool = None,
                Some(WorkflowId("test-workflow")),
                nodesThatTimedOutF.apply(),
                Some(onRecipientDecisionSpy),
                howManyRecipients = PositiveInt.tryCreate(2),
              )
            )
            // After blacklisting the 2 recipients in the first send we are left with only 1 viable recipient
            val sendsCount = if (initial) 2 else 1
            verify(sendActionSpy, times(sendsCount)).apply(
              if (initial)
                // Any endpoint in the candidate pool, and we capture them to blacklist them in the next send request
                p2pEndpointCaptor.capture
              else
                // Any other endpoint
                argThat((e: P2PEndpoint) => !p2pEndpointCaptor.values.contains(e)),
              eqTo(
                BftOrderingMessage(
                  "",
                  Some(networkMessageBody),
                  sentBy = selfNode,
                  sentAt = None,
                )
              ),
            )
            // The notification callback is always called
            verify(onRecipientDecisionSpy, times(1)).apply(any[Seq[BftNodeId]])

            reset(sendActionSpy)
            reset(onRecipientDecisionSpy)
            initial = false
          }

          // Nodes that were sent to successfully at the first send request are blacklisted for the workflow
          module.state.workflowBlacklists
            .get(WorkflowId("test-workflow"))
            .map(_.keys.toSet) shouldBe Some(
            p2pEndpointCaptor.values.map(endpointToTestBftNodeId).toSet
          )
        }
      }

      "fall back to second choice recipients and then blacklisted nodes" in {
        val sendActionSpy =
          spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
        val (context, _, module, p2pNetworkManager) =
          setupWithIgnoringDefaultDeps(sendActionSpy)

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        val endpoint1 = otherInitialEndpointsTupled._1
        val bftNodeId1 = endpointToTestBftNodeId(endpoint1)
        connect(p2pNetworkManager, endpoint1)
        authenticate(p2pNetworkManager, endpoint1)
        context.extractSelfMessages().foreach(module.receive) // Simulate authenticating

        val endpoint2 = otherInitialEndpointsTupled._2
        val bftNodeId2 = endpointToTestBftNodeId(endpoint2)

        val endpoint3 = otherInitialEndpointsTupled._3
        val bftNodeId3 = endpointToTestBftNodeId(endpoint3)

        Seq(endpoint2, endpoint3).foreach { e =>
          connect(p2pNetworkManager, e)
          authenticate(p2pNetworkManager, e)
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating
        }

        val firstChoiceRecipientsPool = Seq(bftNodeId1, bftNodeId2)
        val secondChoiceRecipientsPool = Some(Seq(endpointToTestBftNodeId(endpoint3)))

        // Blacklist a first choice and a second choice immediately
        module.receive(
          P2PNetworkOut.SendToRandomAuthenticated(
            P2PNetworkOut.BftOrderingNetworkMessage.Empty,
            firstChoiceRecipientsPool,
            secondChoiceRecipientsPool,
            Some(WorkflowId("test-workflow")),
            nodesThatFailed = Seq(bftNodeId1, bftNodeId3),
            howManyRecipients = PositiveInt.tryCreate(3),
          )
        )

        Seq(endpoint1, endpoint2, endpoint3).foreach { e =>
          verify(sendActionSpy, times(1)).apply(
            e,
            BftOrderingMessage(
              "",
              Some(BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)),
              sentBy = selfNode,
              sentAt = None,
            ),
          )
        }
        succeed
      }

      "ignore blacklists" when {
        "they cause the candidate selection pool to be empty" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val endpoint1 = otherInitialEndpointsTupled._1
          val bftNodeId1 = endpointToTestBftNodeId(endpoint1)
          connect(p2pNetworkManager, endpoint1)
          authenticate(p2pNetworkManager, endpoint1)
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating

          val firstChoiceRecipientsPool = Seq(endpointToTestBftNodeId(endpoint1))

          // Blacklist the first choice immediately without second choice,
          //  blacklist should be ignored since it is the only candidate
          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              firstChoiceRecipientsPool,
              secondChoiceRecipientsPool = None,
              Some(WorkflowId("test-workflow")),
              nodesThatFailed = Seq(bftNodeId1),
              howManyRecipients = PositiveInt.tryCreate(2),
            )
          )

          verify(sendActionSpy, times(1)).apply(
            endpoint1,
            BftOrderingMessage(
              "",
              Some(BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)),
              sentBy = selfNode,
              sentAt = None,
            ),
          )
          reset(sendActionSpy)

          val endpoint2 = otherInitialEndpointsTupled._2
          val bftNodeId2 = endpointToTestBftNodeId(endpoint2)
          connect(p2pNetworkManager, endpoint2)
          authenticate(p2pNetworkManager, endpoint2)
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating

          val secondChoiceRecipientsPool = Seq(bftNodeId2)

          loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.INFO))(
            // Blacklist the second choice immediately, both blacklists should be ignored
            module.receive(
              P2PNetworkOut.SendToRandomAuthenticated(
                P2PNetworkOut.BftOrderingNetworkMessage.Empty,
                firstChoiceRecipientsPool,
                secondChoiceRecipientsPool = Some(secondChoiceRecipientsPool),
                Some(WorkflowId("test-workflow")),
                nodesThatFailed = Seq(bftNodeId2),
                howManyRecipients = PositiveInt.tryCreate(2),
              )
            ),
            _.exists(
              _.infoMessage.contains(
                "Not enough authenticated and whitelisted nodes available"
              )
            ) shouldBe true,
          )

          verify(sendActionSpy, times(1)).apply(
            endpoint1,
            BftOrderingMessage(
              "",
              Some(BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)),
              sentBy = selfNode,
              sentAt = None,
            ),
          )
          verify(sendActionSpy, times(1)).apply(
            endpoint2,
            BftOrderingMessage(
              "",
              Some(BftOrderingMessageBody(BftOrderingMessageBody.Message.Empty)),
              sentBy = selfNode,
              sentAt = None,
            ),
          )
        }
      }

      "do not send" when {
        "no authenticated nodes are in either pool" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val firstChoiceRecipientsPool = Seq(
            endpointToTestBftNodeId(otherInitialEndpointsTupled._1)
          )
          val secondChoiceRecipientsPool = Some(
            Seq(endpointToTestBftNodeId(otherInitialEndpointsTupled._2))
          )

          // Authenticate another node
          val endpoint3 = otherInitialEndpointsTupled._3
          connect(p2pNetworkManager, endpoint3)
          authenticate(p2pNetworkManager, endpoint3)
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating

          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              firstChoiceRecipientsPool,
              secondChoiceRecipientsPool,
              Some(WorkflowId("test-workflow")),
              nodesThatFailed = Seq.empty,
              howManyRecipients = PositiveInt.tryCreate(2),
            )
          )

          verify(sendActionSpy, never).apply(
            any[P2PEndpoint],
            any[BftOrderingMessage],
          )
        }
      }

      "remove blacklists" when {
        "they expire" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          Seq(otherInitialEndpointsTupled._1, otherInitialEndpointsTupled._2).foreach { e =>
            connect(p2pNetworkManager, e)
            authenticate(p2pNetworkManager, e)
          }
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating all nodes

          val possibleRecipients = Seq(
            endpointToTestBftNodeId(otherInitialEndpointsTupled._1),
            endpointToTestBftNodeId(otherInitialEndpointsTupled._2),
          )

          for (
            nodesThatTimedOut <- Seq(
              Seq.empty,
              Seq(endpointToTestBftNodeId(otherInitialEndpointsTupled._1)),
            )
          ) {
            module.receive(
              P2PNetworkOut.SendToRandomAuthenticated(
                P2PNetworkOut.BftOrderingNetworkMessage.Empty,
                possibleRecipients,
                secondChoiceRecipientsPool = None,
                Some(WorkflowId("test-workflow")),
                nodesThatFailed = nodesThatTimedOut,
              )
            )
          }

          simClock.advance(DefaultSendBlacklistTtl.plus(1.second).toJava)

          // Trigger expiration check by sending a new message
          module.receive(
            P2PNetworkOut.SendToRandomAuthenticated(
              P2PNetworkOut.BftOrderingNetworkMessage.Empty,
              possibleRecipients,
              secondChoiceRecipientsPool = None,
              Some(WorkflowId("test-workflow")),
              nodesThatFailed = Seq.empty,
            )
          )

          module.state.workflowBlacklists.get(WorkflowId("test-workflow")) shouldBe Some(
            Map.empty
          )
        }
      }

      "clean all blacklist info" when {
        "requested to end a workflow" in {
          val sendActionSpy =
            spyLambda((_: P2PEndpoint, _: BftOrderingMessage) => ())
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(sendActionSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          Seq(otherInitialEndpointsTupled._1, otherInitialEndpointsTupled._2).foreach { e =>
            connect(p2pNetworkManager, e)
            authenticate(p2pNetworkManager, e)
          }
          context.extractSelfMessages().foreach(module.receive) // Simulate authenticating all nodes

          val possibleRecipients = Seq(
            endpointToTestBftNodeId(otherInitialEndpointsTupled._1),
            endpointToTestBftNodeId(otherInitialEndpointsTupled._2),
          )

          for (
            nodesThatTimedOut <- Seq(
              Seq.empty,
              Seq(endpointToTestBftNodeId(otherInitialEndpointsTupled._1)),
            )
          )
            module.receive(
              P2PNetworkOut.SendToRandomAuthenticated(
                P2PNetworkOut.BftOrderingNetworkMessage.Empty,
                possibleRecipients,
                secondChoiceRecipientsPool = None,
                Some(WorkflowId("test-workflow")),
                nodesThatTimedOut,
              )
            )

          module.receive(
            P2PNetworkOut.EndWorkflow(WorkflowId("test-workflow"))
          )

          module.state.workflowBlacklists.get(WorkflowId("test-workflow")) shouldBe None
        }
      }
    }

    "it is requested to add an endpoint" should {

      "add and connect the new endpoint" when {
        "the endpoint is not already stored nor connected" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, state, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val newEndpoint = anotherEndpoint

          var endpointAdded = false
          module.receive(
            P2PNetworkOut.Admin.AddEndpoint(
              newEndpoint,
              added => endpointAdded = added,
            )
          )

          import state.*

          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections

          // Store and connect to endpoint
          context.runPipedMessagesThenVerifyAndReceiveOnModule(module) { message =>
            message shouldBe P2PNetworkOut.Internal.EndpointAdded(anotherEndpoint)
          }
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs otherInitialEndpoints.map(
            _ -> None
          ) :+ (anotherEndpoint -> None)

          endpointAdded shouldBe true
          state.configuredP2PEndpoints.keys should contain(newEndpoint.id)
          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections :+ Some(
            newEndpoint.id
          ) -> None

          authenticate(p2pNetworkManager, newEndpoint)
          context.extractSelfMessages().foreach(module.receive)

          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }

      "connect the endpoint" when {
        "it is already stored but not yet connected" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val p2pEndpointsStore =
            new InMemoryUnitTestP2PEndpointsStore(otherInitialEndpoints.toSet)
          val (context, state, module, _) =
            setupWithIgnoringDefaultDeps(
              mempool = mempoolSpy,
              p2pEndpointsStore = p2pEndpointsStore,
            )

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val newEndpoint = anotherEndpoint
          p2pEndpointsStore.addEndpoint(newEndpoint).apply() // Endpoint already in store

          var endpointAdded = false
          module.receive(
            P2PNetworkOut.Admin.AddEndpoint(
              newEndpoint,
              added => endpointAdded = added,
            )
          )

          context.runPipedMessages() should contain only P2PNetworkOut.Internal.EndpointAdded(
            anotherEndpoint
          )
          endpointAdded shouldBe false
          state.p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections

          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }

      "just store the endpoint" when {
        "it is not stored but it is connected" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, state, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          p2pNetworkManager.createNetworkRef(
            ctx,
            P2PAddress.Endpoint(anotherEndpoint),
          ) // Endpoint already connected

          connect(p2pNetworkManager, anotherEndpoint)
          authenticate(p2pNetworkManager, anotherEndpoint)
          context
            .extractSelfMessages()
            .foreach(module.receive) // Simulate authenticating the endpoint

          var endpointAdded = false
          module.receive(
            P2PNetworkOut.Admin.AddEndpoint(
              anotherEndpoint,
              added => endpointAdded = added,
            )
          )

          // The endpoint addition is always notified to the module, so that it can update its cache of
          //  configured endpoints, but no new connection is created since the endpoint is already known
          context.runPipedMessagesThenVerifyAndReceiveOnModule(module) { message =>
            message shouldBe P2PNetworkOut.Internal.EndpointAdded(anotherEndpoint)
          }
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs otherInitialEndpoints.map(
            _ -> None
          ) :+ (anotherEndpoint -> None)

          endpointAdded shouldBe true
          state.configuredP2PEndpoints.keys should contain(anotherEndpoint.id)
          state.p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections :+ Some(
            anotherEndpoint.id
          ) -> Some(endpointToTestBftNodeId(anotherEndpoint))

          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }

      "do nothing" when {
        "it is stored and connected" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, state, module, _) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          var endpointAdded = false
          module.receive(
            P2PNetworkOut.Admin.AddEndpoint(
              otherInitialEndpointsTupled._1,
              added => endpointAdded = added,
            )
          )

          context.runPipedMessagesThenVerifyAndReceiveOnModule(module) { message =>
            message shouldBe P2PNetworkOut.Internal.EndpointAdded(otherInitialEndpointsTupled._1)
          }
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs otherInitialEndpoints.map(_ -> None)

          endpointAdded shouldBe false
          state.p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections

          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }
    }

    "it is requested to remove an endpoint" should {

      "keep a shared peer's other configured endpoint pinned and reconnect it" in {
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val (context, _, module, manager) =
          setupWithIgnoringDefaultDeps(p2pConnectionState = connectionState)
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
        val removedEndpoint = otherInitialEndpointsTupled._1
        val retainedEndpoint = otherInitialEndpointsTupled._2
        val peer = endpointToTestBftNodeId(removedEndpoint)
        val otherPeer = endpointToTestBftNodeId(anotherEndpoint)

        // Both configured endpoints resolve to the same peer, so they share its authenticated
        //  connection. Removing one endpoint must not release the other endpoint's identity pin.
        connect(manager, removedEndpoint)
        authenticate(manager, removedEndpoint)
        connect(manager, retainedEndpoint)
        authenticate(manager, retainedEndpoint, customNode = Some(peer))
        context.extractSelfMessages().foreach(module.receive)
        manager.onShutdownOutgoingConnection = id => {
          val (_, affected) = connectionState.shutdownConnectionAndReturnPeerSender(
            Left(id),
            clearNetworkRefAssociations = true,
            closeNetworkRef = true,
            clearEndpointAssociations = true,
          )
          affected.filterNot(_ == id).foreach(manager.disconnect)
        }

        var removed = false
        module.receive(
          P2PNetworkOut.Admin.RemoveEndpoint(removedEndpoint.id, result => removed = result)
        )
        context.runPipedMessagesAndReceiveOnModule(module)
        removed shouldBe true
        connectionState.getBftNodeId(removedEndpoint.id) shouldBe None
        connectionState.getBftNodeId(retainedEndpoint.id) shouldBe Some(peer)
        connectionState.getNetworkRef(peer) shouldBe None

        // The peer transport is gone, but the retained endpoint stays pinned while it reconnects.
        //  A competing identity must not be able to claim it during that gap.
        connectionState.associateP2PEndpointIdToBftNodeId(
          retainedEndpoint.id,
          otherPeer,
        ) shouldBe Left(
          P2PConnectionState.Error
            .P2PEndpointIdAlreadyAssociated(retainedEndpoint.id, peer, otherPeer)
        )
        // Process the shared-connection disconnect notification.
        context.extractSelfMessages().foreach(module.receive)
        // With the shared node ref gone, the retained endpoint dials through its own ref
        //  (`isOutgoing` being true means there is a ref). The removed endpoint stays
        //  unpinned and is not accidentally reconnected.
        connectionState.isOutgoing(retainedEndpoint.id) shouldBe true
        connectionState.getBftNodeId(retainedEndpoint.id) shouldBe Some(peer)
        connectionState.isOutgoing(removedEndpoint.id) shouldBe false
        connectionState.getBftNodeId(removedEndpoint.id) shouldBe None
      }

      "dial every configured endpoint of a peer after its shared transport is cleaned up" in {
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val (context, _, module, manager) =
          setupWithIgnoringDefaultDeps(p2pConnectionState = connectionState)
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
        val endpoint1 = otherInitialEndpointsTupled._1
        val endpoint2 = otherInitialEndpointsTupled._2
        val peer = endpointToTestBftNodeId(endpoint1)

        connect(manager, endpoint1)
        authenticate(manager, endpoint1)
        connect(manager, endpoint2)
        authenticate(manager, endpoint2, customNode = Some(peer))
        // Both endpoints now share the authenticated peer connection; deliver their authentication
        //  events before simulating cleanup of that shared transport.
        context.extractSelfMessages().foreach(module.receive)

        connectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
          manager.senders(endpoint1.id)
        ) should contain allOf (endpoint1.id, endpoint2.id)
        manager.disconnect(endpoint1.id)
        manager.disconnect(endpoint2.id)
        context.extractSelfMessages().foreach(module.receive)

        // Transport cleanup removes the shared node ref but retains both identity bindings.
        //  Each configured endpoint must therefore get its own outgoing ref and reconnect.
        connectionState.getBftNodeId(endpoint1.id) shouldBe Some(peer)
        connectionState.getBftNodeId(endpoint2.id) shouldBe Some(peer)
        connectionState.isOutgoing(endpoint1.id) shouldBe true
        connectionState.isOutgoing(endpoint2.id) shouldBe true
      }

      "remove and disconnect it" when {
        "it has a runtime binding even if it is not stored" in {
          // Cover absent/present endpoint refs and no sender/incoming/outgoing senders. Even
          //  though the endpoint is absent from the store, explicit removal must clear all runtime
          //  state so a different peer can claim the endpoint afterward.
          Table(
            ("sender direction", "ref present"),
            ("no sender", false),
            ("no sender", true),
            ("incoming sender", true),
            ("outgoing sender", true),
          ).forEvery { (senderDirection, hasRef) =>
            val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
            val store = new InMemoryUnitTestP2PEndpointsStore(otherInitialEndpoints.toSet)
            val (context, _, module, manager) = setupWithIgnoringDefaultDeps(
              p2pConnectionState = connectionState,
              p2pEndpointsStore = store,
              connectToInitialNodes = false,
            )
            context.extractSelfMessages().discard
            implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
            manager.mirrorOperatorRemovalCleanup()

            val endpoint = anotherEndpoint
            val originalNode = endpointToTestBftNodeId(endpoint)
            val replacementNode = endpointToTestBftNodeId(otherInitialEndpointsTupled._2)
            val ref = mock[P2PNetworkRef[BftOrderingMessage]]
            if (hasRef)
              connectionState.addNetworkRefIfMissing(Left(endpoint.id))(() => fail())(() => ref)
            connectionState.associateP2PEndpointIdToBftNodeId(
              endpoint.id,
              originalNode,
            ) shouldBe Right(())
            senderDirection match {
              case "incoming sender" | "outgoing sender" =>
                val sender = mock[PeerSender]
                when(sender.isOutgoingConnection).thenReturn(senderDirection == "outgoing sender")
                connectionState.addSenderIfMissing(originalNode, sender) shouldBe true
              case "no sender" =>
              case other => fail(s"Unexpected sender direction: $other")
            }

            // Removing an endpoint absent from the store must still clear its runtime binding.
            var removed: Option[Boolean] = None
            module.receive(
              P2PNetworkOut.Admin.RemoveEndpoint(endpoint.id, result => removed = Some(result))
            )
            context.runPipedMessagesAndReceiveOnModule(module)
            context.extractSelfMessages().foreach(module.receive)
            removed shouldBe Some(false)
            connectionState.getBftNodeId(endpoint.id) shouldBe None
            connectionState.getNetworkRef(originalNode) shouldBe None
            connectionState.hasSender(Right(originalNode)) shouldBe false
            if (hasRef) verify(ref).close()
            connectionState.associateP2PEndpointIdToBftNodeId(
              endpoint.id,
              replacementNode,
            ) shouldBe Right(())
          }
        }

        "it is stored" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          var endpointRemoved = false
          val removedEndpoint = otherInitialEndpointsTupled._1

          authenticate(p2pNetworkManager, removedEndpoint)
          // Process authentication while the sender is live, before removal tears it down.
          context.extractSelfMessages().foreach(module.receive)

          module.receive(
            P2PNetworkOut.Admin.RemoveEndpoint(
              removedEndpoint.id,
              removed => endpointRemoved = removed,
            )
          )

          context.runPipedMessagesAndReceiveOnModule(module) // Delete endpoint

          val remainingEndpoints =
            Seq(otherInitialEndpointsTupled._2, otherInitialEndpointsTupled._3)
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs remainingEndpoints.map(_ -> None)
          context.extractSelfMessages().foreach(module.receive) // Disconnect endpoint
          endpointRemoved shouldBe true

          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
          verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
        }

        "it is authenticated, also clearing its in-memory association with the node ID" in {
          val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val (context, state, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(p2pConnectionState = p2pConnectionState)
          // Mirror `PekkoP2PGrpcNetworkManager.shutdownConnection`.
          p2pNetworkManager.mirrorOperatorRemovalCleanup()

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val removedEndpoint = otherInitialEndpointsTupled._1
          val removedBftNodeId = endpointToTestBftNodeId(removedEndpoint)
          val keptEndpoint = otherInitialEndpointsTupled._2
          val keptBftNodeId = endpointToTestBftNodeId(keptEndpoint)

          // Match the manager's authentication sequence for both endpoints
          Seq(removedEndpoint -> removedBftNodeId, keptEndpoint -> keptBftNodeId).foreach {
            case (endpoint, bftNodeId) =>
              p2pConnectionState
                .associateP2PEndpointIdToBftNodeId(endpoint.id, bftNodeId) shouldBe Right(())
              p2pConnectionState.addSenderIfMissing(bftNodeId, mock[PeerSender]) shouldBe true
              authenticate(p2pNetworkManager, endpoint)
          }
          context.extractSelfMessages().foreach(module.receive)
          p2pConnectionState.getBftNodeId(removedEndpoint.id) shouldBe Some(removedBftNodeId)

          var endpointRemoved = false
          module.receive(
            P2PNetworkOut.Admin.RemoveEndpoint(
              removedEndpoint.id,
              removed => endpointRemoved = removed,
            )
          )
          context.runPipedMessagesAndReceiveOnModule(module)
          context.extractSelfMessages().foreach(module.receive)

          endpointRemoved shouldBe true
          p2pNetworkManager.shutdownOutgoingConnectionRequests should contain only
            removedEndpoint.id
          state.configuredP2PEndpoints.keys should not contain removedEndpoint.id

          // The in-memory endpoint-to-node association is gone, as is any runtime state for the node
          p2pConnectionState.getBftNodeId(removedEndpoint.id) shouldBe None
          p2pConnectionState.isDefined(removedEndpoint.id) shouldBe false
          p2pConnectionState.getNetworkRef(removedBftNodeId) shouldBe None
          p2pConnectionState.hasSender(Right(removedBftNodeId)) shouldBe false
          p2pConnectionState.connections.flatMap(_._2) should not contain removedBftNodeId

          // Other peers are unaffected
          p2pConnectionState.getBftNodeId(keptEndpoint.id) shouldBe Some(keptBftNodeId)
          p2pConnectionState.hasSender(Right(keptBftNodeId)) shouldBe true
        }
      }

      "just disconnect the endpoint" when {
        "it is not stored anymore but still connected" in {
          val mempoolSpy = spy(fakeIgnoringModule[Mempool.Message])
          val p2pEndpointsStore = new InMemoryUnitTestP2PEndpointsStore(otherInitialEndpoints.toSet)
          val (context, state, module, _) =
            setupWithIgnoringDefaultDeps(
              mempool = mempoolSpy,
              p2pEndpointsStore = p2pEndpointsStore,
            )

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          p2pEndpointsStore
            .removeEndpoint(otherInitialEndpointsTupled._1.id)
            .apply() // Endpoint not in store anymore

          var endpointRemoved = false
          module.receive(
            P2PNetworkOut.Admin.RemoveEndpoint(
              otherInitialEndpointsTupled._1.id,
              removed => endpointRemoved = removed,
            )
          )

          context.runPipedMessages() should contain only P2PNetworkOut.Internal.EndpointRemoved(
            otherInitialEndpointsTupled._1.id
          )
          endpointRemoved shouldBe false
          state.p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections

          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }

      "just remove the endpoint" when {
        "it is stored but not connected" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, state, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy, connectToInitialNodes = false)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          var endpointRemoved = false
          module.receive(
            P2PNetworkOut.Admin.RemoveEndpoint(
              otherInitialEndpointsTupled._1.id,
              removed => endpointRemoved = removed,
            )
          )

          context.runPipedMessagesThenVerifyAndReceiveOnModule(module) { message =>
            message shouldBe P2PNetworkOut.Internal.EndpointRemoved(
              otherInitialEndpointsTupled._1.id
            )
          }
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs Seq(
            otherInitialEndpointsTupled._2,
            otherInitialEndpointsTupled._3,
          ).map(_ -> None)

          endpointRemoved shouldBe true
          state.configuredP2PEndpoints.keys should not contain otherInitialEndpointsTupled._1.id

          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
        }
      }

      "do nothing" when {
        "it is not stored nor connected anymore" in {
          val mempoolSpy =
            spy(fakeIgnoringModule[Mempool.Message])
          val (context, state, module, _) =
            setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          var endpointRemoved = false
          module.receive(
            P2PNetworkOut.Admin.RemoveEndpoint(
              anotherEndpoint.id,
              removed => endpointRemoved = removed,
            )
          )

          context.runPipedMessagesThenVerifyAndReceiveOnModule(module) { message =>
            message shouldBe P2PNetworkOut.Internal.EndpointRemoved(anotherEndpoint.id)
          }
          module.p2pEndpointsStore
            .listEndpoints()
            .apply() should contain theSameElementsInOrderAs otherInitialEndpoints.map(_ -> None)

          import state.*

          endpointRemoved shouldBe false
          p2pConnectionState.connections should contain theSameElementsAs initialKnownConnections

          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
          verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
        }
      }
    }

    "it is queried about configured endpoints" should {
      "return them" in {
        val mempoolSpy =
          spy(fakeIgnoringModule[Mempool.Message])
        val (context, _, module, _) =
          setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

        otherInitialEndpoints.foreach(module.p2pEndpointsStore.addEndpoint(_).apply())

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        var endpoints: Option[Seq[(P2PEndpoint, Option[BftNodeId])]] = None
        module.receive(
          P2PNetworkOut.Admin.ListConfiguredEndpoints(e => endpoints = Some(e))
        )

        context.runPipedMessages() shouldBe empty

        endpoints should contain(otherInitialEndpoints.map(_ -> None))
      }
    }

    "it is queried about endpoints status" should {

      "keep a surviving setup connected when another setup for the same endpoint is disconnected" in {
        val endpoint = otherInitialEndpointsTupled._1
        val (context, _, module, p2pNetworkManager) = setupWithIgnoringDefaultDeps()
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        // Two transports can be connecting to the same endpoint at once; losing one must not
        //  report the endpoint disconnected while the other setup is still active.
        val survivingSetupId = connect(p2pNetworkManager, endpoint)
        val failedSetupId = connect(p2pNetworkManager, endpoint)
        context.extractSelfMessages().foreach(module.receive)

        module.receive(
          P2PNetworkOut.Network.Disconnected(failedSetupId, endpoint.id)
        )

        var status: Option[PeerNetworkStatus] = None
        module.receive(
          P2PNetworkOut.Admin.GetStatus(s => status = Some(s), Some(Seq(endpoint.id)))
        )
        status.value.endpointStatuses should contain(
          PeerConnectionStatus.PeerEndpointStatus(
            endpoint.id,
            isOutgoingConnection = true,
            PeerEndpointHealth(PeerEndpointHealthStatus.Unauthenticated, description = None),
          )
        )

        module.receive(
          P2PNetworkOut.Network.Disconnected(survivingSetupId, endpoint.id)
        )
        status = None
        module.receive(
          P2PNetworkOut.Admin.GetStatus(s => status = Some(s), Some(Seq(endpoint.id)))
        )
        status.value.endpointStatuses should contain(
          PeerConnectionStatus.PeerEndpointStatus(
            endpoint.id,
            isOutgoingConnection = true,
            PeerEndpointHealth(PeerEndpointHealthStatus.Disconnected, description = None),
          )
        )
      }

      "refresh authenticated connectivity when a winning incoming setup was never tracked for its endpoint" in {
        val endpoint = otherInitialEndpointsTupled._1
        val bftNodeId = endpointToTestBftNodeId(endpoint)
        val mempoolSpy = spy(fakeIgnoringModule[Mempool.Message])
        val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val (context, _, module, _) =
          setupWithIgnoringDefaultDeps(
            mempool = mempoolSpy,
            p2pConnectionState = p2pConnectionState,
          )
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        val incomingWinnerSetupId = P2PConnectionSetupId()
        val outgoingDuplicateSetupId = P2PConnectionSetupId()
        val incomingWinner = mock[PeerSender]
        when(incomingWinner.isOutgoingConnection).thenReturn(false)
        p2pConnectionState
          .associateP2PEndpointIdToBftNodeId(endpoint.id, bftNodeId) shouldBe Right(())
        p2pConnectionState.addSenderIfMissing(bftNodeId, incomingWinner) shouldBe true

        // The incoming winner connects without advertising an endpoint. A duplicate outgoing
        //  setup later identifies the endpoint, but its setup ID is not the winner's setup ID.
        module.receive(
          P2PNetworkOut.Network.Connected(incomingWinnerSetupId, maybeP2pEndpointId = None)
        )
        module.receive(
          P2PNetworkOut.Network.Connected(outgoingDuplicateSetupId, Some(endpoint.id))
        )
        module.receive(
          P2PNetworkOut.Network.Authenticated(
            bftNodeId,
            Some(endpoint),
          )
        )
        // The peer is authenticated, so the count includes it as well as this node.
        verify(mempoolSpy).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))

        // Simulate teardown removing the winning sender before its disconnect event is handled.
        p2pConnectionState.shutdownConnectionAndReturnPeerSender(
          Right(bftNodeId),
          clearNetworkRefAssociations = true,
          closeNetworkRef = true,
          clearEndpointAssociations = true,
        )

        // This setup ID was never recorded under the endpoint because Connected had no endpoint.
        //  Despite that, sender removal must refresh the mempool count to self-only.
        module.receive(
          P2PNetworkOut.Network.Disconnected(incomingWinnerSetupId, endpoint.id)
        )

        verify(mempoolSpy).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
      }

      "refresh authenticated connectivity when an endpointless setup disconnects" in {
        val endpoint = otherInitialEndpointsTupled._1
        val bftNodeId = endpointToTestBftNodeId(endpoint)
        val mempoolSpy = spy(fakeIgnoringModule[Mempool.Message])
        val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val (context, _, module, _) =
          setupWithIgnoringDefaultDeps(
            mempool = mempoolSpy,
            p2pConnectionState = p2pConnectionState,
          )
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        val setupId = P2PConnectionSetupId()
        val sender = mock[PeerSender]
        when(sender.isOutgoingConnection).thenReturn(false)
        p2pConnectionState.addSenderIfMissing(bftNodeId, sender) shouldBe true
        // This incoming setup has no endpoint, but its authenticated sender still counts as a
        //  reachable peer.
        module.receive(P2PNetworkOut.Network.Connected(setupId, maybeP2pEndpointId = None))
        module.receive(P2PNetworkOut.Network.Authenticated(bftNodeId, None))
        verify(mempoolSpy).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))

        // An endpointless disconnect cannot update per-endpoint setup tracking, but it must still
        //  refresh the authenticated-node count after the sender is removed.
        p2pConnectionState.unassociateSenderAndReturnEndpointIds(sender) shouldBe empty
        module.receive(P2PNetworkOut.Network.NodeDisconnected(setupId))

        verify(mempoolSpy).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
      }

      "not report a retained endpoint association as authenticated without a live sender" in {
        val endpoint = otherInitialEndpointsTupled._1
        val bftNodeId = endpointToTestBftNodeId(endpoint)
        val (context, state, module, p2pNetworkManager) = setupWithIgnoringDefaultDeps()
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        connect(p2pNetworkManager, endpoint)
        p2pNetworkManager.connectionState
          .associateP2PEndpointIdToBftNodeId(endpoint.id, bftNodeId) shouldBe Right(())
        context.extractSelfMessages().foreach(module.receive)
        // A retained endpoint-to-node association alone is not evidence of an authenticated peer.
        module.receive(
          P2PNetworkOut.Network.Authenticated(
            bftNodeId,
            Some(endpoint),
          )
        )

        var status: Option[PeerNetworkStatus] = None
        module.receive(
          P2PNetworkOut.Admin.GetStatus(s => status = Some(s), Some(Seq(endpoint.id)))
        )
        status.value.endpointStatuses should contain(
          PeerConnectionStatus.PeerEndpointStatus(
            endpoint.id,
            isOutgoingConnection = true,
            PeerEndpointHealth(PeerEndpointHealthStatus.Unauthenticated, description = None),
          )
        )
        state.maxNodesContemporarilyAuthenticated shouldBe 1
      }

      "report the winning transport's direction in status and metrics for a configured endpoint" in {
        Table("outgoing sender", false, true).forEvery { isOutgoingConnection =>
          val metricsFactory = new InMemoryMetricsFactory
          val metrics = new SequencerMetrics(
            new SequencerHistograms(MetricName("test"))(new HistogramInventory),
            metricsFactory,
          ).bftOrdering
          val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(p2pConnectionState = p2pConnectionState, metrics = metrics)

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
          val endpoint = otherInitialEndpointsTupled._1
          val bftNodeId = endpointToTestBftNodeId(endpoint)
          val sequencerId = endpointToTestSequencerId(endpoint)
          val sender = mock[PeerSender]
          when(sender.isOutgoingConnection).thenReturn(isOutgoingConnection)

          // Match manager ordering: pin the endpoint, install the winning sender, then process its
          //  authentication event after startup has created the outgoing refs.
          p2pConnectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, bftNodeId)
          p2pConnectionState.addSenderIfMissing(bftNodeId, sender) shouldBe true
          authenticate(p2pNetworkManager, endpoint)
          context.extractSelfMessages().foreach(module.receive)

          var status: Option[PeerNetworkStatus] = None
          module.receive(
            P2PNetworkOut.Admin.GetStatus(s => status = Some(s), Some(Seq(endpoint.id)))
          )
          status should contain(
            PeerNetworkStatus(
              Seq(
                PeerConnectionStatus.PeerEndpointStatus(
                  endpoint.id,
                  isOutgoingConnection,
                  PeerEndpointHealth(
                    PeerEndpointHealthStatus.Authenticated(sequencerId),
                    description = None,
                  ),
                )
              )
            )
          )

          val direction = if (isOutgoingConnection) "->" else "<-"
          val endpointLabel =
            s"${endpoint.id.url} ($direction ${sequencerId.toProtoPrimitive})"
          val endpointStatusMetrics = metricsFactory.metrics.gauges.get(
            MetricName("test", "sequencer", "bftordering", "p2p", "endpoint-status")
          )
          endpointStatusMetrics
            .flatMap(
              _.get(MetricsContext(metrics.p2p.labels.endpoint -> endpointLabel))
            )
            .flatMap(gauge => Option(gauge.getValue)) shouldBe Some(2) // Authenticated
          endpointStatusMetrics
            .getOrElse(Map.empty)
            .keys
            .flatMap(_.labels.get(metrics.p2p.labels.endpoint))
            .filter(
              _.startsWith(s"${endpoint.id.url} (")
            ) should contain only endpointLabel
        }
      }

      "return it" in {
        val mempoolSpy =
          spy(fakeIgnoringModule[Mempool.Message])
        val (context, _, module, p2pNetworkManager) =
          setupWithIgnoringDefaultDeps(
            mempool = mempoolSpy,
            p2pEndpointsStore = new InMemoryUnitTestP2PEndpointsStore(
              (yetAnotherEndpoint +: otherInitialEndpoints).toSet
            ),
          )

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        // Peer 1 is connected and authenticated
        connect(p2pNetworkManager, otherInitialEndpointsTupled._1)
        authenticate(p2pNetworkManager, otherInitialEndpointsTupled._1)

        // Peer 2 is only connected
        connect(p2pNetworkManager, otherInitialEndpointsTupled._2)

        // Peer 3 is known but disconnected

        // Another peer is unknown

        // Yet another peer was authenticated but got disconnected
        connect(p2pNetworkManager, yetAnotherEndpoint)
        authenticate(p2pNetworkManager, yetAnotherEndpoint)
        disconnect(p2pNetworkManager, yetAnotherEndpoint)

        context.extractSelfMessages().foreach(module.receive) // Simulate authentication

        Table(
          "queried endpoint IDs" -> "expected status",
          Some(
            Seq(
              otherInitialEndpointsTupled._1.id,
              otherInitialEndpointsTupled._2.id,
              anotherEndpoint.id,
            )
          ) -> PeerNetworkStatus(
            Seq(
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._1.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(
                  PeerEndpointHealthStatus.Authenticated(
                    endpointToTestSequencerId(otherInitialEndpointsTupled._1)
                  ),
                  description = None,
                ),
              ),
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._2.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(PeerEndpointHealthStatus.Unauthenticated, description = None),
              ),
              PeerConnectionStatus.PeerEndpointStatus(
                anotherEndpoint.id,
                isOutgoingConnection = false,
                PeerEndpointHealth(PeerEndpointHealthStatus.UnknownEndpoint, description = None),
              ),
            )
          ),
          None -> PeerNetworkStatus(
            Seq(
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._1.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(
                  PeerEndpointHealthStatus.Authenticated(
                    endpointToTestSequencerId(otherInitialEndpointsTupled._1)
                  ),
                  description = None,
                ),
              ),
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._2.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(PeerEndpointHealthStatus.Unauthenticated, description = None),
              ),
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._3.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(PeerEndpointHealthStatus.Disconnected, description = None),
              ),
              PeerConnectionStatus.PeerEndpointStatus(
                yetAnotherEndpoint.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(PeerEndpointHealthStatus.Disconnected, description = None),
              ),
            )
          ),
        ) forEvery { (queriedEndpoints, expectedStatus) =>
          var status: Option[PeerNetworkStatus] = None
          module.receive(
            P2PNetworkOut.Admin.GetStatus(s => status = Some(s), queriedEndpoints)
          )
          status should contain(expectedStatus)
        }

        disconnect(p2pNetworkManager, otherInitialEndpointsTupled._2)
        context.extractSelfMessages().foreach(module.receive) // Process disconnection

        var status: Option[PeerNetworkStatus] = None
        module.receive(
          P2PNetworkOut.Admin
            .GetStatus(s => status = Some(s), Some(Seq(otherInitialEndpointsTupled._2.id)))
        )
        status should contain(
          PeerNetworkStatus(
            Seq(
              PeerConnectionStatus.PeerEndpointStatus(
                otherInitialEndpointsTupled._2.id,
                isOutgoingConnection = true,
                PeerEndpointHealth(PeerEndpointHealthStatus.Disconnected, description = None),
              )
            )
          )
        )

        verify(mempoolSpy, never).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
        verify(mempoolSpy, times(4)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 2))
      }
    }

    "an endpoint gets disconnected" should {

      "restore a missing ref on duplicate add even while an identity binding remains" in {
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val (context, _, module, manager) =
          setupWithIgnoringDefaultDeps(p2pConnectionState = connectionState)
        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
        val endpoint = otherInitialEndpointsTupled._1
        val peerNode = endpointToTestBftNodeId(endpoint)
        // Establish an authenticated peer connection so the endpoint uses the peer's shared ref.
        connect(manager, endpoint)
        authenticate(manager, endpoint)
        context.extractSelfMessages().foreach(module.receive)

        // Simulate transport cleanup: the live ref is removed, but the endpoint-to-peer binding
        //  remains so the configured endpoint can reconnect to the same identity.
        connectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
          manager.senders(endpoint.id)
        ) should contain only endpoint.id
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
        connectionState.getNetworkRef(peerNode) shouldBe None

        // Re-add an endpoint that is already in the store. The callback reports no insertion,
        //  but EndpointAdded still makes the module ensure connectivity using the stored endpoint.
        var added = true
        module.receive(P2PNetworkOut.Admin.AddEndpoint(endpoint, result => added = result))
        context.runPipedMessagesAndReceiveOnModule(module)
        added shouldBe false
        // `isOutgoing` is true when the endpoint has an outgoing ref, proving a dial can restart
        //  despite the retained identity binding.
        connectionState.isOutgoing(endpoint.id) shouldBe true
      }

      "re-establish an outgoing connection to it" when {
        "it is still configured and its transport has been cleaned up, " +
          "as it happens when a winning incoming connection is torn down by the peer" in {
            val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
            val (context, _, module, p2pNetworkManager) =
              setupWithIgnoringDefaultDeps(p2pConnectionState = p2pConnectionState)

            implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

            val p2pEndpoint = otherInitialEndpointsTupled._1

            // The peer connects to this node first and wins connection deduplication, so the
            //  surviving connection is incoming and has an associated peer sender.
            connect(p2pNetworkManager, p2pEndpoint)
            authenticate(p2pNetworkManager, p2pEndpoint)
            context.extractSelfMessages().foreach(module.receive)
            val peerSender = p2pNetworkManager.senders(p2pEndpoint.id)
            p2pConnectionState.isDefined(p2pEndpoint.id) shouldBe true

            // The peer's operator removes this node's endpoint, so the peer closes the incoming
            //  connection, removing the sender and ref but retaining the identity binding.
            p2pConnectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
              peerSender
            ) should contain only p2pEndpoint.id
            val peerNode = endpointToTestBftNodeId(p2pEndpoint)
            p2pConnectionState.getBftNodeId(p2pEndpoint.id) shouldBe Some(peerNode)
            p2pConnectionState.getNetworkRef(peerNode) shouldBe None
            disconnect(p2pNetworkManager, p2pEndpoint)

            // The endpoint remains configured and pinned, but transport cleanup removed its node
            //  ref. Processing Disconnected must trigger a new outgoing connection without
            //  re-reading the endpoint store.
            context.extractSelfMessages().foreach(module.receive) // Process the disconnection
            context.runPipedMessages() shouldBe empty

            // The peer won't redial, so this node must have re-established outgoing connectivity to it
            p2pConnectionState.getBftNodeId(p2pEndpoint.id) shouldBe Some(peerNode)
            p2pConnectionState.isOutgoing(p2pEndpoint.id) shouldBe true
          }
      }

      "not reconnect to it" when {

        "it resolves to this node until it is removed and re-added" in {
          val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val (context, _, module, manager) =
            setupWithIgnoringDefaultDeps(p2pConnectionState = connectionState)
          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
          val endpoint = otherInitialEndpointsTupled._1
          // Make the fake manager remove the ref as the real transport teardown would.
          manager.mirrorOperatorRemovalCleanup()

          val generation = module.getEndpointConfigurationGeneration(endpoint.id)
          generation should not be empty
          module.onSelfConnection(endpoint.id, generation)
          // Process the self-connection event and the disconnect emitted by teardown.
          context.extractSelfMessages().foreach(module.receive)
          context.extractSelfMessages().foreach(module.receive)
          connectionState.isDefined(endpoint.id) shouldBe false

          // Neither a duplicate disconnect nor a duplicate add may restart the paused endpoint.
          module.receive(P2PNetworkOut.Network.Disconnected(P2PConnectionSetupId(), endpoint.id))
          module.receive(P2PNetworkOut.Admin.AddEndpoint(endpoint, _ => ()))
          context.runPipedMessagesAndReceiveOnModule(module)
          connectionState.isDefined(endpoint.id) shouldBe false
          module.getEndpointConfigurationGeneration(endpoint.id) shouldBe generation

          // Removal and re-addition create a fresh generation and allow a new connection.
          module.receive(P2PNetworkOut.Admin.RemoveEndpoint(endpoint.id, _ => ()))
          context.runPipedMessagesAndReceiveOnModule(module)
          module.receive(P2PNetworkOut.Admin.AddEndpoint(endpoint, _ => ()))
          context.runPipedMessagesAndReceiveOnModule(module)
          connectionState.isDefined(endpoint.id) shouldBe true
          module.getEndpointConfigurationGeneration(endpoint.id) should not be generation

          // A delayed result from the old configuration must not tear down the new one.
          val shutdowns = manager.shutdownOutgoingConnectionRequests.size
          module.onSelfConnection(endpoint.id, generation)
          context.extractSelfMessages().foreach(module.receive)
          manager.shutdownOutgoingConnectionRequests.size shouldBe shutdowns
          connectionState.isDefined(endpoint.id) shouldBe true
        }

        "a stale incoming self-connection result arrives after removal and re-addition" in {
          val resultQueuedBeforeRemoval =
            "result queued before removal, delivered after re-addition"
          val resultProducedAfterReadd = "result produced and delivered after re-addition"
          Table("scenario", resultQueuedBeforeRemoval, resultProducedAfterReadd)
            .forEvery { scenario =>
              val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
              val (context, _, module, manager) =
                setupWithIgnoringDefaultDeps(p2pConnectionState = connectionState)
              implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context
              val endpoint = otherInitialEndpointsTupled._1
              val connectionManager = new P2PGrpcConnectionManager(
                testedProtocolVersionValidation,
                selfNode,
                P2PConnectionManagementConfig(),
                connectionState,
                mock[P2PEndpointsStore[PekkoEnv]],
                authenticationInitialState = None,
                serverToClientAuthenticationEndpoint = None,
                module,
                mock[ModuleRef[BftOrderingMessage]],
                SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
                mock[com.digitalasset.canton.time.Clock],
                P2PTransportMetricsConfig(enabled = false),
                mock[ExecutorService],
                timeouts,
                loggerFactory,
              )(directExecutionContext, metricsContext)
              val observer = mock[CallStreamObserver[BftOrderingMessage]]

              // Create a real receiver while the original endpoint generation is current.
              val receiver = Context
                .current()
                .withValue(
                  P2PAddAuthTokenHeaderGrpcServerInterceptor.peerEndpointContextKey,
                  Some(endpoint),
                )
                .call(() =>
                  connectionManager
                    .createServerSidePeerReceiver(mock[ModuleRef[BftOrderingMessage]], observer)
                )
                .value match {
                case UnlessShutdown.Outcome(peerReceiver) => peerReceiver
                case UnlessShutdown.AbortedDueToShutdown => fail("Receiver setup aborted")
              }
              // Process the Connected notification emitted when the incoming receiver was created.
              context.extractSelfMessages().foreach(module.receive)

              val generation = module.getEndpointConfigurationGeneration(endpoint.id)
              def authenticateSelf(): Unit =
                loggerFactory.assertLogsSeq(SuppressionRule.Level(Level.WARN))(
                  receiver.onNext(BftOrderingMessage("", None, selfNode, sentAt = None)),
                  _.exists(
                    _.warningMessage.contains("the endpoint resolves to this node")
                  ) shouldBe true,
                )

              // In the result-queued-before-removal scenario, self-identification queues messages
              //  before removal, but the test holds them until after re-addition. This bypasses
              //  mailbox ordering to exercise the generation guard; it does not demonstrate that
              //  this exact ordering occurs in production.
              val delayedMessages =
                if (scenario == resultQueuedBeforeRemoval) {
                  authenticateSelf()
                  context.extractSelfMessages()
                } else Seq.empty

              // Mirror transport teardown so removal clears the original ref before re-addition.
              manager.mirrorOperatorRemovalCleanup()

              // Replace the endpoint configuration while the old receiver or its event is pending.
              module.receive(P2PNetworkOut.Admin.RemoveEndpoint(endpoint.id, _ => ()))
              // Complete the piped store removal and deliver EndpointRemoved to clear the old generation.
              context.runPipedMessagesAndReceiveOnModule(module)
              module.receive(P2PNetworkOut.Admin.AddEndpoint(endpoint, _ => ()))
              // Complete the piped store add and deliver EndpointAdded to create the new generation.
              context.runPipedMessagesAndReceiveOnModule(module)
              module.getEndpointConfigurationGeneration(endpoint.id) should not be generation

              // Record teardown requests after removal: any later request would target
              //  the replacement.
              val shutdowns = manager.shutdownOutgoingConnectionRequests.size

              // In the result-produced-after-re-addition scenario, the receiver created before
              //  removal identifies itself now and queues a result with the old generation.
              if (scenario == resultProducedAfterReadd)
                authenticateSelf()
              // Deliver the old receiver's messages after the replacement is configured in both scenarios.
              (delayedMessages ++ context.extractSelfMessages()).foreach(module.receive)

              verify(observer).onError(any[Throwable])
              manager.shutdownOutgoingConnectionRequests.size shouldBe shutdowns
              connectionState.isDefined(endpoint.id) shouldBe true
            }
        }

        "it is not configured anymore, as it happens when its operator removed it" in {
          val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val p2pEndpointsStore = new InMemoryUnitTestP2PEndpointsStore(otherInitialEndpoints.toSet)
          val (context, _, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(
              p2pEndpointsStore = p2pEndpointsStore,
              p2pConnectionState = p2pConnectionState,
            )

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          val p2pEndpoint = otherInitialEndpointsTupled._1

          // The operator of this node removes the endpoint; the removal is processed by the module,
          //  so that its cache of configured endpoints is updated as well
          var endpointRemoved = false
          module.receive(
            P2PNetworkOut.Admin
              .RemoveEndpoint(p2pEndpoint.id, removed => endpointRemoved = removed)
          )
          context.runPipedMessagesAndReceiveOnModule(module)
          endpointRemoved shouldBe true

          // Its runtime state is then cleaned up
          p2pConnectionState
            .shutdownConnectionAndReturnPeerSender(
              Left(p2pEndpoint.id),
              clearNetworkRefAssociations = true,
              closeNetworkRef = true,
              clearEndpointAssociations = true,
            )
            ._1 shouldBe None
          p2pConnectionState.isDefined(p2pEndpoint.id) shouldBe false
          disconnect(p2pNetworkManager, p2pEndpoint)

          context.extractSelfMessages().foreach(module.receive) // Process the disconnection
          context.runPipedMessages() shouldBe empty

          p2pConnectionState.isDefined(p2pEndpoint.id) shouldBe false
        }

        "it was never configured, as it happens when a node merely connected to this one " +
          "and advertised its endpoint for connection deduplication" in {
            val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
            val (context, _, module, _) =
              setupWithIgnoringDefaultDeps(p2pConnectionState = p2pConnectionState)

            implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

            // `anotherEndpoint` is not configured on this node, so a disconnection notified for it
            //  must not make this node start connecting to it
            p2pConnectionState.isDefined(anotherEndpoint.id) shouldBe false

            module.receive(
              P2PNetworkOut.Network.Disconnected(P2PConnectionSetupId(), anotherEndpoint.id)
            )
            context.runPipedMessages() shouldBe empty

            p2pConnectionState.isDefined(anotherEndpoint.id) shouldBe false
          }
      }
    }

    "connecting to initial nodes" should {

      "not consider an endpoint connected by a node ID persisted by a previous incarnation, " +
        "so that protocol modules are not started below their quorum of authenticated nodes" in {
          val p2pEndpointsStore = new InMemoryUnitTestP2PEndpointsStore(otherInitialEndpoints.toSet)
          val (ep1, ep2, ep3) = otherInitialEndpointsTupled
          // Simulate a restart after ep1 and ep2 had authenticated in a previous incarnation
          p2pEndpointsStore.associate(ep1, endpointToTestBftNodeId(ep1)).apply() shouldBe true
          p2pEndpointsStore.associate(ep2, endpointToTestBftNodeId(ep2)).apply() shouldBe true

          val p2pConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val consensusSpy = spy(fakeIgnoringModule[Consensus.Message[ProgrammableUnitTestEnv]])
          val (context, state, module, p2pNetworkManager) =
            setupWithIgnoringDefaultDeps(
              consensus = consensusSpy,
              p2pEndpointsStore = p2pEndpointsStore,
              p2pConnectionState = p2pConnectionState,
            )

          implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

          // ep1 and ep2 have an open gRPC channel but have not authenticated in this incarnation
          connect(p2pNetworkManager, ep1)
          connect(p2pNetworkManager, ep2)
          context.extractSelfMessages().foreach(module.receive)

          var status: Option[PeerNetworkStatus] = None
          module.receive(
            P2PNetworkOut.Admin.GetStatus(s => status = Some(s), Some(Seq(ep1.id, ep2.id)))
          )
          status should contain(
            PeerNetworkStatus(
              Seq(ep1, ep2).map(p2pEndpoint =>
                PeerConnectionStatus.PeerEndpointStatus(
                  p2pEndpoint.id,
                  isOutgoingConnection = true,
                  PeerEndpointHealth(PeerEndpointHealthStatus.Unauthenticated, description = None),
                )
              )
            )
          )

          // Only ep3 actually authenticates, which is below the strong quorum of a 4-node topology
          connect(p2pNetworkManager, ep3)
          authenticate(p2pNetworkManager, ep3)
          context.extractSelfMessages().foreach(module.receive)

          state.maxNodesContemporarilyAuthenticated shouldBe 2 // Only this node and ep3
          state.consensusStarted shouldBe false
          verify(consensusSpy, never).asyncSend(Consensus.Start)

          // The stored identity is not a runtime pin after restart: a different identity can be
          //  associated in this incarnation until a new runtime binding is established.
          p2pConnectionState.getBftNodeId(ep1.id) shouldBe None
          p2pConnectionState.associateP2PEndpointIdToBftNodeId(
            ep1.id,
            endpointToTestBftNodeId(ep2),
          ) shouldBe Right(())
        }
    }

    "it is sent a topology update" should {
      "send an update to the mempool" in {
        val mempoolSpy =
          spy(fakeIgnoringModule[Mempool.Message])
        val (context, _, module, _) =
          setupWithIgnoringDefaultDeps(mempool = mempoolSpy)

        implicit val ctx: ProgrammableUnitTestContext[P2PNetworkOut.Message] = context

        module.receive(P2PNetworkOut.Network.TopologyUpdate(aMembership))

        verify(mempoolSpy, times(1)).asyncSend(Mempool.P2PConnectivityUpdate(aMembership, 1))
      }
    }
  }

  private def setupWithIgnoringDefaultDeps(
      sendAction: (P2PEndpoint, BftOrderingMessage) => Unit = (_, _) => (),
      p2pNetworkIn: ModuleRef[BftOrderingMessage] = fakeModuleExpectingSilence,
      mempool: ModuleRef[Mempool.Message] = fakeIgnoringModule,
      availability: ModuleRef[Availability.Message[ProgrammableUnitTestEnv]] = fakeIgnoringModule,
      consensus: ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]] = fakeIgnoringModule,
      output: ModuleRef[Output.Message[ProgrammableUnitTestEnv]] = fakeIgnoringModule,
      pruning: ModuleRef[Pruning.Message] = fakeIgnoringModule,
      p2pEndpointsStore: P2PEndpointsStore[ProgrammableUnitTestEnv] =
        new InMemoryUnitTestP2PEndpointsStore(
          otherInitialEndpoints.toSet
        ),
      isGenesis: Boolean = true,
      connectToInitialNodes: Boolean = true,
      p2pConnectionState: P2PGrpcConnectionState = new P2PGrpcConnectionState(
        selfNode,
        loggerFactory,
      ),
      metrics: BftOrderingMetrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
  ): (
      ProgrammableUnitTestContext[P2PNetworkOut.Message],
      P2PNetworkOutModule.State,
      P2PNetworkOutModule[ProgrammableUnitTestEnv, FakeP2PNetworkManager],
      FakeP2PNetworkManager,
  ) =
    setupWithDefaultDepsExpectingSilence(
      mempool,
      availability,
      consensus,
      output,
      pruning,
      sendAction,
      p2pNetworkIn,
      p2pEndpointsStore,
      isGenesis,
      connectToInitialNodes,
      p2pConnectionState,
      metrics,
    )

  private def setupWithDefaultDepsExpectingSilence(
      mempool: ModuleRef[Mempool.Message],
      availability: ModuleRef[Availability.Message[ProgrammableUnitTestEnv]],
      consensus: ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]],
      output: ModuleRef[Output.Message[ProgrammableUnitTestEnv]],
      pruning: ModuleRef[Pruning.Message],
      sendAction: (P2PEndpoint, BftOrderingMessage) => Unit = (_, _) => (),
      p2pNetworkIn: ModuleRef[BftOrderingMessage] = fakeModuleExpectingSilence,
      p2pEndpointsStore: P2PEndpointsStore[ProgrammableUnitTestEnv] =
        new InMemoryUnitTestP2PEndpointsStore(
          otherInitialEndpoints.toSet
        ),
      isGenesis: Boolean = true,
      connectToInitialNodes: Boolean = true,
      p2pConnectionState: P2PGrpcConnectionState = new P2PGrpcConnectionState(
        selfNode,
        loggerFactory,
      ),
      metrics: BftOrderingMetrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
  ): (
      ProgrammableUnitTestContext[P2PNetworkOut.Message],
      P2PNetworkOutModule.State,
      P2PNetworkOutModule[ProgrammableUnitTestEnv, FakeP2PNetworkManager],
      FakeP2PNetworkManager,
  ) = {
    val state =
      new P2PNetworkOutModule.State(
        p2pConnectionState,
        aMembership,
      )
    implicit val context: ProgrammableUnitTestContext[P2PNetworkOut.Message] =
      new ProgrammableUnitTestContext[P2PNetworkOut.Message](resolveAwaits = true)
    val (module, p2pNetworkManager) =
      createModule(
        sendAction,
        p2pNetworkIn,
        mempool,
        availability,
        consensus,
        output,
        pruning,
        state,
        p2pConnectionState,
        p2pEndpointsStore,
        isGenesis,
        metrics,
      )
    module.ready(context.self)(TraceContext.createNew("p2p-network-out-module-test"))
    context.selfMessages should contain only P2PNetworkOut.Start
    if (connectToInitialNodes)
      context.extractSelfMessages().foreach(module.receive) // Start connecting to initial nodes
    (context, state, module, p2pNetworkManager)
  }

  private def createModule(
      sendAction: (P2PEndpoint, BftOrderingMessage) => Unit,
      p2pNetworkIn: ModuleRef[BftOrderingMessage],
      mempool: ModuleRef[Mempool.Message],
      availability: ModuleRef[Availability.Message[ProgrammableUnitTestEnv]],
      consensus: ModuleRef[Consensus.Message[ProgrammableUnitTestEnv]],
      output: ModuleRef[Output.Message[ProgrammableUnitTestEnv]],
      pruning: ModuleRef[Pruning.Message],
      state: P2PNetworkOutModule.State,
      p2pConnectionState: P2PGrpcConnectionState,
      p2pEndpointsStore: P2PEndpointsStore[ProgrammableUnitTestEnv],
      isGenesis: Boolean,
      metrics: BftOrderingMetrics,
  ): (
      P2PNetworkOutModule[ProgrammableUnitTestEnv, FakeP2PNetworkManager],
      FakeP2PNetworkManager,
  ) = {
    val dependencies = P2PNetworkOutModuleDependencies(
      (p2pConnectionEventListener, _) =>
        new FakeP2PNetworkManager(p2pConnectionEventListener, p2pConnectionState, sendAction),
      p2pNetworkIn,
      mempool,
      availability,
      consensus,
      output,
      pruning,
    )
    simClock.reset()
    val module =
      new P2PNetworkOutModule[ProgrammableUnitTestEnv, FakeP2PNetworkManager](
        selfNode,
        isGenesis,
        state,
        new Random(4),
        simClock,
        p2pEndpointsStore,
        metrics,
        dependencies,
        P2PNetworkOutModuleTest.this.loggerFactory,
        P2PNetworkOutModuleTest.this.timeouts,
      )(MetricsContext.Empty)
    (module, module.p2pNetworkManager)
  }

  private def connect(
      fakeClientP2PNetworkManager: FakeP2PNetworkManager,
      endpoint: P2PEndpoint,
  ): P2PConnectionSetupId = {
    val setupId = P2PConnectionSetupId()
    fakeClientP2PNetworkManager.setupIds.put(endpoint.id, setupId).discard
    fakeClientP2PNetworkManager
      .nodeActions(endpoint.id)
      .onConnect(setupId, Some(endpoint.id))
    setupId
  }

  private def disconnect(
      fakeClientP2PNetworkManager: FakeP2PNetworkManager,
      endpoint: P2PEndpoint,
  ): Unit = fakeClientP2PNetworkManager.disconnect(endpoint.id)

  private def authenticate(
      fakeClientP2PNetworkManager: FakeP2PNetworkManager,
      endpoint: P2PEndpoint,
      customNode: Option[BftNodeId] = None,
  ): Unit = {
    if (!fakeClientP2PNetworkManager.setupIds.contains(endpoint.id))
      connect(fakeClientP2PNetworkManager, endpoint)
    val bftNodeId = customNode.getOrElse(endpointToTestBftNodeId(endpoint))
    val connectionState = fakeClientP2PNetworkManager.connectionState
    connectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, bftNodeId) shouldBe Right(())
    if (!connectionState.hasSender(Right(bftNodeId))) {
      val sender = mock[PeerSender]
      when(sender.isOutgoingConnection).thenReturn(true)
      connectionState.addSenderIfMissing(bftNodeId, sender) shouldBe true
      fakeClientP2PNetworkManager.senders.put(endpoint.id, sender).discard
    }
    fakeClientP2PNetworkManager
      .nodeActions(endpoint.id)
      .onNodeId(bftNodeId, Some(endpoint))
  }

  private class FakeP2PNetworkManager(
      p2pConnectionEventListener: P2PConnectionEventListener,
      val connectionState: P2PGrpcConnectionState,
      asyncP2PSendAction: (P2PEndpoint, BftOrderingMessage) => Unit,
  ) extends P2PNetworkManager[ProgrammableUnitTestEnv, BftOrderingMessage]
      with NamedLogging {

    override val timeouts: ProcessingTimeout = P2PNetworkOutModuleTest.this.timeouts
    override val loggerFactory: NamedLoggerFactory = P2PNetworkOutModuleTest.this.loggerFactory

    val nodeActions: mutable.Map[P2PEndpoint.Id, P2PConnectionEventListener] =
      mutable.Map.empty
    val setupIds: mutable.Map[P2PEndpoint.Id, P2PConnectionSetupId] = mutable.Map.empty
    val senders: mutable.Map[P2PEndpoint.Id, PeerSender] = mutable.Map.empty
    override def createNetworkRef[ActorContextT](
        context: ProgrammableUnitTestContext[ActorContextT],
        p2pAddress: P2PAddress,
    )(implicit traceContext: TraceContext): P2PNetworkRef[BftOrderingMessage] = {
      p2pAddress.maybeP2PEndpoint
        .map(_.id)
        .foreach(nodeActions.put(_, p2pConnectionEventListener).discard)

      new P2PNetworkRef[BftOrderingMessage]() {
        override def asyncP2PSend(
            recipientBftNodeId: BftNodeId,
            createMsg: Option[Instant] => BftOrderingMessage,
        )(implicit
            traceContext: TraceContext,
            metricsContext: MetricsContext,
        ): Unit =
          p2pAddress.maybeP2PEndpoint.foreach(asyncP2PSendAction(_, createMsg(None)))

        override protected def timeouts: ProcessingTimeout =
          P2PNetworkOutModuleTest.this.timeouts

        override protected def logger: TracedLogger = P2PNetworkOutModuleTest.this.logger
      }
    }

    val shutdownOutgoingConnectionRequests: mutable.ArrayBuffer[P2PEndpoint.Id] =
      mutable.ArrayBuffer.empty

    // Opt-in, so that tests can mirror the production manager's runtime state cleanup
    var onShutdownOutgoingConnection: P2PEndpoint.Id => Unit = _ => ()

    def mirrorOperatorRemovalCleanup(): Unit =
      onShutdownOutgoingConnection = id =>
        connectionState
          .shutdownConnectionAndReturnPeerSender(
            Left(id),
            clearNetworkRefAssociations = true,
            closeNetworkRef = true,
            clearEndpointAssociations = true,
          )
          .discard

    override def shutdownConnection(
        p2pEndpointId: P2PEndpoint.Id
    )(implicit traceContext: TraceContext): Unit = {
      shutdownOutgoingConnectionRequests.append(p2pEndpointId)
      disconnect(p2pEndpointId)
      onShutdownOutgoingConnection(p2pEndpointId)
    }

    override def shutdownSelfConnection(
        p2pEndpointId: P2PEndpoint.Id
    )(implicit traceContext: TraceContext): Unit = shutdownConnection(p2pEndpointId)

    def disconnect(p2pEndpointId: P2PEndpoint.Id)(implicit
        traceContext: TraceContext
    ): Unit = {
      senders.remove(p2pEndpointId).foreach { sender =>
        connectionState.unassociateSenderAndReturnEndpointIds(sender).discard
      }
      nodeActions
        .get(p2pEndpointId)
        .foreach(
          _.onDisconnect(
            setupIds.getOrElse(p2pEndpointId, P2PConnectionSetupId()),
            p2pEndpointId,
          )
        )
    }
  }
}

object P2PNetworkOutModuleTest {

  final class InMemoryUnitTestP2PEndpointsStore(
      initialEndpoints: Set[P2PEndpoint]
  ) extends GenericInMemoryP2PEndpointsStore[ProgrammableUnitTestEnv](initialEndpoints) {
    override protected def createFuture[T](action: String)(
        value: () => Try[T]
    ): ProgrammableUnitTestEnv#FutureUnlessShutdownT[T] = () =>
      value() match {
        case Success(value) => value
        case Failure(exception) => fail(exception)
      }
    override def close(): Unit = ()
  }

  private lazy val selfNode: BftNodeId =
    endpointToTestBftNodeId(PlainTextP2PEndpoint(s"host0", Port.tryCreate(5000)))

  private lazy val otherInitialEndpoints =
    (1 to 3)
      .map(i => PlainTextP2PEndpoint(s"host$i", Port.tryCreate(5000 + i)))

  private lazy val otherInitialEndpointIds =
    otherInitialEndpoints.map(_.id)

  private lazy val initialKnownConnections =
    otherInitialEndpointIds.map(Some(_) -> None)

  private lazy val anotherEndpoint =
    PlainTextP2PEndpoint("host4", Port.tryCreate(5004))

  private lazy val yetAnotherEndpoint =
    PlainTextP2PEndpoint("host5", Port.tryCreate(5005))

  @SuppressWarnings(Array("org.wartremover.warts.OptionPartial"))
  private lazy val otherInitialEndpointsTupled =
    otherInitialEndpoints
      .toHList[P2PEndpoint :: P2PEndpoint :: P2PEndpoint :: HNil]
      .get
      .tupled

  private lazy val bftNodeIds = selfNode +: otherInitialEndpoints.map(endpointToTestBftNodeId)
  private def aMembership(implicit pv: ProtocolVersion) =
    Membership(
      selfNode,
      OrderingTopologyForTesting(bftNodeIds.toSet),
      leaders = bftNodeIds,
      blacklistedNodes = Seq.empty,
    )
}
