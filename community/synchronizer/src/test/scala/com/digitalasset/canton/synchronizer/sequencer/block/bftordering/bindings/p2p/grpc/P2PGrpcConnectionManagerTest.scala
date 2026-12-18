// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc

import com.daml.metrics.api.testing.InMemoryMetricsFactory
import com.daml.metrics.api.{HistogramInventory, MetricName}
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.config.RequireTypes.{Port, PositiveInt}
import com.digitalasset.canton.crypto.Fingerprint
import com.digitalasset.canton.lifecycle.{PromiseUnlessShutdown, UnlessShutdown}
import com.digitalasset.canton.synchronizer.metrics.{
  BftOrderingMetrics,
  SequencerHistograms,
  SequencerMetrics,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.BftSequencerBaseTest
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.canton.topology.SequencerNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcConnectionManager.{
  OutgoingConnectionAttemptId,
  P2POutgoingConnectionStatus,
  PeerSender,
  State,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.{
  P2PEndpoint,
  PlainTextP2PEndpoint,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.authentication.P2PAddAuthTokenHeaderGrpcServerInterceptor
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.pekko.PekkoModuleSystem.PekkoEnv
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.BftBlockOrdererConfig.{
  P2PConnectionManagementConfig,
  P2PTransportMetricsConfig,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.P2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.data.memory.InMemoryP2PEndpointsStore
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  ModuleRef,
  P2PAddress,
  P2PConnectionEventListener,
  P2PConnectionSetupId,
  P2PNetworkRef,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.BftOrderingMessage
import com.digitalasset.canton.time.Clock
import com.digitalasset.canton.topology.{Namespace, SequencerId}
import com.digitalasset.canton.tracing.TraceContext
import io.grpc.stub.CallStreamObserver
import io.grpc.{Context, ManagedChannel}
import org.mockito.invocation.InvocationOnMock
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.AtomicReference

class P2PGrpcConnectionManagerTest extends AnyWordSpec with BftSequencerBaseTest {

  private val selfNode = BftNodeId("self")
  private val peerNode = BftNodeId("peer")
  private val endpoint = PlainTextP2PEndpoint("peer", Port.tryCreate(1234))
  private val address = P2PAddress.NodeId(peerNode).id

  "endpoint identity protection" should {
    "notify a node-level disconnection when an incoming sender without any endpoint is cleaned up" in {
      val state = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(
        state,
        listener,
        metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
      )
      val sender = newSender(outgoing = false)
      state.addSenderIfMissing(peerNode, sender) shouldBe true

      manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)

      verify(listener).onNodeDisconnect(eqTo(sender.connectionSetupId))(any[TraceContext])
      verify(listener, never).onDisconnect(any[P2PConnectionSetupId], any[P2PEndpoint.Id])(
        any[TraceContext]
      )
    }

    "reject an incoming self-connection without an endpoint without pausing a configured endpoint" in {
      val sequencerId =
        SequencerId.tryCreate("self", Namespace(Fingerprint.tryFromString("namespace")))
      val nodeId = SequencerNodeId.toBftNodeId(sequencerId)
      val state = new P2PGrpcConnectionState(nodeId, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(
        state,
        listener,
        metrics = SequencerMetrics.noop(getClass.getSimpleName).bftOrdering,
        thisNode = nodeId,
      )
      val observer = mock[CallStreamObserver[BftOrderingMessage]]
      val receiver = manager
        .createServerSidePeerReceiver(mock[ModuleRef[BftOrderingMessage]], observer)
        .value match {
        case UnlessShutdown.Outcome(peerReceiver) => peerReceiver
        case UnlessShutdown.AbortedDueToShutdown => fail("Receiver setup aborted")
      }

      receiver.onNext(BftOrderingMessage("", None, nodeId, None))
      verify(observer).onError(any[Throwable])
      verify(listener, never).onSelfConnection(any[P2PEndpoint.Id], any[Option[java.util.UUID]])(
        any[TraceContext]
      )
      state.getSender(Right(nodeId)) shouldBe None
      state.getBftNodeId(endpoint.id) shouldBe None
    }

    "retain a binding after incoming cleanup, report a conflict, and permit replacement after removal" in {
      Table("send failure", false, true).forEvery { sendFailure =>
        val metricsFactory = new InMemoryMetricsFactory
        val metrics = new SequencerMetrics(
          new SequencerHistograms(MetricName("test"))(new HistogramInventory),
          metricsFactory,
        ).bftOrdering
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val store = new InMemoryP2PEndpointsStore(Set(endpoint))
        val manager = newManager(connectionState, listener, metrics, store)
        val originalNode = SequencerNodeId.toBftNodeId(
          SequencerId.tryCreate("original", Namespace(Fingerprint.tryFromString("namespace")))
        )
        val otherNode = SequencerNodeId.toBftNodeId(
          SequencerId.tryCreate("other", Namespace(Fingerprint.tryFromString("namespace")))
        )

        def incoming() = {
          val observer = mock[CallStreamObserver[BftOrderingMessage]]
          val result = Context
            .current()
            .withValue(
              P2PAddAuthTokenHeaderGrpcServerInterceptor.peerEndpointContextKey,
              Some(endpoint),
            )
            .call(() =>
              manager.createServerSidePeerReceiver(mock[ModuleRef[BftOrderingMessage]], observer)
            )
            .value
          val receiver = result match {
            case UnlessShutdown.Outcome(peerReceiver) => peerReceiver
            case UnlessShutdown.AbortedDueToShutdown => fail("Receiver setup aborted")
          }
          receiver -> observer
        }

        // Establish an incoming sender and ref, then exercise both transport cleanup paths.
        val (originalReceiver, _) = incoming()
        originalReceiver.onNext(BftOrderingMessage("", None, originalNode, None))
        val sender = connectionState.getSender(Right(originalNode)).value
        val ref = mock[P2PNetworkRef[BftOrderingMessage]]
        connectionState.addNetworkRefIfMissing(Right(originalNode))(() => fail())(() => ref)

        // A conflicting claim must not disturb the original live sender or its ref.
        val (liveClaimReceiver, liveClaimObserver) = incoming()
        assertWarns(
          liveClaimReceiver.onNext(BftOrderingMessage("", None, otherNode, None)),
          entry => entry.message should include("Detected identity equivocation"),
        )
        verify(liveClaimObserver).onError(any[Throwable])
        connectionState.getSender(Right(originalNode)) shouldBe Some(sender)
        connectionState.getNetworkRef(originalNode) shouldBe Some(ref)

        if (sendFailure)
          manager.handleSendFailure(
            Right(originalNode),
            sender,
            new RuntimeException("send failed"),
          )
        else originalReceiver.onCompleted()
        verify(ref).close()
        connectionState.getSender(Right(originalNode)) shouldBe None
        connectionState.getNetworkRef(originalNode) shouldBe None
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(originalNode)

        // A different identity is rejected even though no sender or ref remains.
        val (claimReceiver, claimObserver) = incoming()
        assertWarns(
          claimReceiver.onNext(BftOrderingMessage("", None, otherNode, None)),
          entry => entry.message should include("Detected identity equivocation"),
        )
        verify(claimObserver).onError(any[Throwable])
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(originalNode)
        val markers = metricsFactory.metrics.meters
          .get(metrics.security.noncompliant.behavior.info.name)
          .toList
          .flatMap(_.values)
          .flatMap(_.markers)
        val labels = metrics.security.noncompliant.labels
        markers.map { case (context, count) => context.labels -> count.get() } shouldBe List(
          Map(
            labels.Endpoint -> endpoint.id.url,
            labels.Sequencer -> (otherNode: String),
            labels.violationType.Key -> labels.violationType.values.AuthIdentityEquivocation.toString,
          ) -> 2L
        )

        // The original identity can reconnect; operator removal then allows the replacement.
        val (reconnectedReceiver, _) = incoming()
        reconnectedReceiver.onNext(BftOrderingMessage("", None, originalNode, None))
        connectionState.getSender(Right(originalNode)) should not be empty
        removeByOperator(manager, Left(endpoint.id))
        connectionState.getBftNodeId(endpoint.id) shouldBe None
        val (replacementReceiver, _) = incoming()
        replacementReceiver.onNext(BftOrderingMessage("", None, otherNode, None))
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(otherNode)
        connectionState.getSender(Right(otherNode)) should not be empty
      }
    }

    "close a pinned endpoint's own ref without a node-level ref when the manager is closed" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      val ref = mock[P2PNetworkRef[BftOrderingMessage]]
      connectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, peerNode) shouldBe Right(())
      connectionState.addNetworkRefIfMissing(Left(endpoint.id))(() => fail())(() => ref)
      connectionState.getNetworkRef(peerNode) shouldBe None

      manager.close()

      verify(ref).close()
    }

    "retain the binding when an actor tears down or a self-resolving endpoint is stopped, until operator removal" in {
      Table("actor teardown", true, false).forEvery { actorTeardown =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val manager = newManager(connectionState, mock[P2PConnectionEventListener])
        val ref = installPeerConnectionAndAssociateEndpoint(
          connectionState,
          newSender(outgoing = !actorTeardown),
        )
        manager.shutdownConnection(
          Left(endpoint.id),
          clearNetworkRefAssociations = true,
          closeNetworkRefs = !actorTeardown,
          expectedNetworkRefO = Option.when(actorTeardown)(ref),
          clearEndpointAssociations = false,
        )
        if (!actorTeardown) verify(ref).close()
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
        connectionState.getNetworkRef(peerNode) shouldBe None
        connectionState.getSender(address) shouldBe None
        removeByOperator(manager, Left(endpoint.id))
        connectionState.getBftNodeId(endpoint.id) shouldBe None
      }
    }

  }

  "actor-driven connection setup" should {

    "not restore endpoint associations when the ref is removed before the conditional association update" in {
      val realConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val connectionState = spy(realConnectionState)
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      val oldRef =
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
      val peerAddress = P2PAddress.NodeId(peerNode, Some(endpoint))

      org.mockito.Mockito
        .doAnswer { (_: InvocationOnMock) =>
          // The manager has started processing setup. Remove the ref immediately before the
          //  conditional association update, as concurrent operator endpoint removal could do.
          removeByOperator(manager, Left(endpoint.id))
          realConnectionState.associateP2PEndpointIdToBftNodeId(peerAddress, oldRef)
        }
        .when(connectionState)
        .associateP2PEndpointIdToBftNodeId(peerAddress, oldRef)

      manager.getPeerSenderOrStartConnection(peerAddress, oldRef) shouldBe None

      // Conditional association must not recreate a mapping without a ref. In particular,
      //  EndpointAdded must see isDefined=false so it can enable sending to this endpoint again.
      connectionState.getBftNodeId(endpoint.id) shouldBe None
      connectionState.getNetworkRef(peerNode) shouldBe None
      connectionState.isDefined(endpoint.id) shouldBe false
      connectionState.connections shouldBe empty
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(Map.empty)
      verify(oldRef).close()

      val replacementSender = newSender(outgoing = true)
      val replacementRef =
        installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
      manager.getPeerSenderOrStartConnection(peerAddress, replacementRef) shouldBe Some(
        replacementSender
      )
      connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
      verify(replacementRef, never).close()
    }

    "stop an outgoing connection attempt registered between the outgoing connections snapshot and ref removal" in {
      Table(
        ("incoming cleanup", "replace ref"),
        (false, false),
        (true, false),
        (false, true),
        (true, true),
      ).forEvery { (incomingCleanup, replaceRef) =>
        val realConnectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val connectionState = spy(realConnectionState)
        val manager = newManager(connectionState, mock[P2PConnectionEventListener])
        val sender = newSender(outgoing = !incomingCleanup)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
        val outgoingConnectionAttemptId =
          OutgoingConnectionAttemptId(owningNetworkRefO = Some(ref))
        val replacementRef = mock[P2PNetworkRef[BftOrderingMessage]]
        val replacementOutgoingConnectionAttempt = P2POutgoingConnectionStatus.Connecting(
          OutgoingConnectionAttemptId(owningNetworkRefO = Some(replacementRef))
        )
        when(ref.close()).thenAnswer {
          if (replaceRef) {
            // Ref removal has finished, but outgoing cleanup has not. Bind a genuine replacement
            //  outgoing connection attempt to its new ref; the final scan must preserve it.
            connectionState.addNetworkRefIfMissing(address)(() => fail())(() => replacementRef)
            connectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, peerNode) shouldBe Right(
              ()
            )
            manager.stateRef.set(
              State(
                UnlessShutdown.Outcome(Map(endpoint.id -> replacementOutgoingConnectionAttempt))
              )
            )
          }
        }

        var raceHookRan = false
        def registerOutgoingConnectionAttempt(): Unit = {
          raceHookRan = true
          // Teardown has already read its empty outgoing snapshot, but has not removed the ref.
          //  An actor that already passed its ownership check can still register here.
          connectionState.isDefined(endpoint.id) shouldBe true
          manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
            Map.empty
          )
          manager.stateRef.set(
            State(
              UnlessShutdown.Outcome(
                Map(
                  endpoint.id -> P2POutgoingConnectionStatus.Connecting(outgoingConnectionAttemptId)
                )
              )
            )
          )
        }

        // Exercise both teardown entry points. Each reads the outgoing connections snapshot before
        //  calling the state cleanup method intercepted below. The spy inserts registration just
        //  before delegating to real cleanup, deterministically reproducing the race without threads.
        //  Use doAnswer so installing the interception does not itself execute cleanup on the spy.
        if (incomingCleanup) {
          // Remote completion of an incoming stream identifies the connection by its sender.
          org.mockito.Mockito
            .doAnswer { (_: InvocationOnMock) =>
              registerOutgoingConnectionAttempt()
              realConnectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(sender)
            }
            .when(connectionState)
            .shutdownAndCleanupActiveConnectionAndReturnEndpointIds(sender)
          manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)
        } else {
          // Operator endpoint removal identifies the connection by its endpoint and closes its ref.
          org.mockito.Mockito
            .doAnswer { (_: InvocationOnMock) =>
              registerOutgoingConnectionAttempt()
              realConnectionState.shutdownConnectionAndReturnPeerSender(
                Left(endpoint.id),
                clearNetworkRefAssociations = true,
                closeNetworkRef = true,
                expectedNetworkRefO = None,
                clearEndpointAssociations = true,
              )
            }
            .when(connectionState)
            .shutdownConnectionAndReturnPeerSender(
              Left(endpoint.id),
              clearNetworkRefAssociations = true,
              closeNetworkRef = true,
              expectedNetworkRefO = None,
              clearEndpointAssociations = true,
            )
          removeByOperator(manager, Left(endpoint.id))
        }

        raceHookRan shouldBe true
        // PostStop cannot help once the ref is removed. Teardown must find and stop the outgoing
        //  connection attempt missed by its original snapshot, before notifying disconnection.
        connectionState.getNetworkRef(peerNode) shouldBe Option.when(replaceRef)(replacementRef)
        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          if (replaceRef) Map(endpoint.id -> replacementOutgoingConnectionAttempt) else Map.empty
        )
        val (_, publish) = manager.stateRef
          .get()
          .attemptTransitionToConnectingWithChannel(
            endpoint.id,
            mock[ManagedChannel],
            authenticationContextO = None,
            Some(outgoingConnectionAttemptId),
          )
        publish.result shouldBe false
      }
    }

    "stop registration by an actor already processing initialization when its ref is removed" in {
      val connectionState = spy(new P2PGrpcConnectionState(selfNode, loggerFactory))
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      val ref =
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
      when(connectionState.getSender(Left(endpoint.id))).thenAnswer {
        // Initialize has passed the ref-ownership check. Remove the ref and finish teardown before
        //  returning "no sender", making registration happen after teardown's final outgoing connections scan.
        removeByOperator(manager, Left(endpoint.id))
        None
      }

      manager.getPeerSenderOrStartConnection(P2PAddress.Endpoint(endpoint), ref) shouldBe None

      // Registration's post-CAS ownership check must stop the orphaned outgoing connection attempt
      //  without creating a real gRPC channel or relying on a subsequent actor message.
      connectionState.connections shouldBe empty
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map.empty
      )
    }

    "reject channel publication from an outgoing connection attempt replaced before channel creation" in {
      val oldOutgoingConnectionAttemptId = OutgoingConnectionAttemptId()
      val replacementOutgoingConnectionAttempt = P2POutgoingConnectionStatus.Connecting()
      val state = State(
        UnlessShutdown.Outcome(Map(endpoint.id -> replacementOutgoingConnectionAttempt))
      )
      val (unchangedState, publish) = state.attemptTransitionToConnectingWithChannel(
        endpoint.id,
        mock[ManagedChannel],
        authenticationContextO = None,
        Some(oldOutgoingConnectionAttemptId),
      )
      publish.result shouldBe false
      unchangedState shouldBe state
    }

    "reject sender lookup or connection setup from a removed ref while allowing its genuine replacement" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      val oldRef =
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
      removeByOperator(manager, Left(endpoint.id))

      // Simulate the manager call that a queued Initialize/Send would make if processed after ref
      //  removal but before Close. This test calls the manager directly, not through an actor,
      //  so it verifies stale-ref rejection rather than actor mailbox ordering. The call must not
      //  restore endpoint associations or start an outgoing connection attempt.
      manager.getPeerSenderOrStartConnection(
        P2PAddress.NodeId(peerNode, Some(endpoint)),
        oldRef,
      ) shouldBe None
      connectionState.connections shouldBe empty
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(Map.empty)

      val replacementSender = newSender(outgoing = true)
      val replacementRef =
        installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
      manager.getPeerSenderOrStartConnection(P2PAddress.Endpoint(endpoint), oldRef) shouldBe None
      manager.getPeerSenderOrStartConnection(
        P2PAddress.NodeId(peerNode),
        replacementRef,
      ) shouldBe Some(replacementSender)
      connectionState.getSender(address) shouldBe Some(replacementSender)
    }
  }

  "connection shutdown" should {

    "cancel every affected endpoint's worker while preserving replacements" in {

      // Both endpoints resolve to one peer and share a network ref, but each has its own pending
      //  outgoing connection attempt. Removing the first endpoint must stop both outgoing connection
      //  attempts, unless a replacement outgoing connection attempt is installed after ref cleanup.
      Table("replace second endpoint", false, true).forEvery { replaceSecond =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val sender = newSender(outgoing = true)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
        val secondEndpoint = PlainTextP2PEndpoint("second", Port.tryCreate(1235))
        // Associating the second endpoint with the same peer makes it reuse the installed ref.
        connectionState.associateP2PEndpointIdToBftNodeId(
          secondEndpoint.id,
          peerNode,
        ) shouldBe Right(())

        val firstChannel = mock[ManagedChannel]
        val secondChannel = mock[ManagedChannel]
        val firstWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
        val secondWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
        val firstStatus =
          P2POutgoingConnectionStatus.ConnectingOnChannel(
            firstChannel,
            authenticationContextO = None,
            Some(firstWorker),
          )
        val secondStatus =
          P2POutgoingConnectionStatus.ConnectingOnChannel(
            secondChannel,
            authenticationContextO = None,
            Some(secondWorker),
          )
        // Seed pending workers directly to control the race without real channels or scheduling.
        //  Their unresolved futures model workers that have not yet observed a disconnect request.
        manager.stateRef.set(
          State(
            UnlessShutdown.Outcome(
              Map(endpoint.id -> firstStatus, secondEndpoint.id -> secondStatus)
            )
          )
        )
        // A new outgoing connection attempt for the second endpoint, with its own channel,
        //  worker, and attemptId.
        //  Installed during ref.close() when replaceSecond is true; shutdown must preserve it.
        val replacementStatus = P2POutgoingConnectionStatus.ConnectingOnChannel(
          mock[ManagedChannel],
          authenticationContextO = None,
          connectWorkerO = Some(PromiseUnlessShutdown.unsupervised[Unit]().futureUS),
        )
        when(ref.close()).thenAnswer {
          // Shutdown removes the shared ref and only the requested endpoint's binding.
          //  This callback is the race window before it stops outgoing connection attempts.
          connectionState.isDefined(endpoint.id) shouldBe false
          connectionState.getBftNodeId(secondEndpoint.id) shouldBe Some(peerNode)
          // Model the shared actor as belonging to the second endpoint. Its late PostStop cannot
          //  cancel that endpoint's worker: the ownership check rejects the already-removed ref.
          manager.shutdownConnection(
            Left(secondEndpoint.id),
            clearNetworkRefAssociations = true,
            closeNetworkRefs = false,
            expectedNetworkRefO = Some(ref),
            clearEndpointAssociations = false,
          )
          if (replaceSecond) {
            // A concurrent reconnect installs a new ref and outgoing connection attempt for the
            //  second endpoint. Shutdown saved the old outgoing connection attempt IDs and must
            //  preserve this replacement.
            connectionState.addNetworkRefIfMissing(Left(secondEndpoint.id))(() => fail())(() =>
              mock[P2PNetworkRef[BftOrderingMessage]]
            )
            manager.stateRef.set(
              State(
                UnlessShutdown.Outcome(
                  Map(endpoint.id -> firstStatus, secondEndpoint.id -> replacementStatus)
                )
              )
            )
          }
        }

        // Request shutdown through only the first endpoint. It must handle all endpoints affected
        //  by shared-ref cleanup rather than relying on the shared actor to cancel the second.
        removeByOperator(manager, Left(endpoint.id))

        // Cancellation is cooperative: old workers become DisconnectingFromChannel until their
        //  next retry check. A replacement must retain its ConnectingOnChannel status and identity.
        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          Map(
            endpoint.id -> P2POutgoingConnectionStatus.DisconnectingFromChannel(
              firstChannel,
              authenticationContextO = None,
              firstWorker,
              firstStatus.attemptId,
            ),
            secondEndpoint.id -> (if (replaceSecond) replacementStatus
                                  else
                                    P2POutgoingConnectionStatus.DisconnectingFromChannel(
                                      secondChannel,
                                      authenticationContextO = None,
                                      secondWorker,
                                      secondStatus.attemptId,
                                    )),
          )
        )
        // Check whether each worker would actually retry. The old workers must already be stopped,
        //  independently of later disconnection notifications or endpoint removal.
        val (_, firstRetry) =
          manager.stateRef.get().attemptTransitionToRetryConnecting(endpoint.id, firstChannel)
        firstRetry.result shouldBe false
        val (_, secondRetry) = manager.stateRef
          .get()
          .attemptTransitionToRetryConnecting(
            secondEndpoint.id,
            if (replaceSecond) replacementStatus.channel else secondChannel,
          )
        secondRetry.result shouldBe replaceSecond
        // The shared sender's setup ID is reported for both affected endpoints, allowing each
        //  configured endpoint to reconnect. Each endpoint's pending outgoing attempt has a
        //  separate setup ID, which must also be reported to balance its own onConnect without
        //  consuming another setup's notification.
        verify(ref).close()
        verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(endpoint.id))(
          any[TraceContext]
        )
        verify(listener).onDisconnect(
          eqTo(firstStatus.attemptId.connectionSetupId),
          eqTo(endpoint.id),
        )(
          any[TraceContext]
        )
        verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(secondEndpoint.id))(
          any[TraceContext]
        )
        verify(listener).onDisconnect(
          eqTo(secondStatus.attemptId.connectionSetupId),
          eqTo(secondEndpoint.id),
        )(
          any[TraceContext]
        )
      }
    }

    "stop an outgoing connection attempt saved before channel creation even if it advances during ref cleanup" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      val ref =
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
      val initialOutgoingConnectionAttempt = P2POutgoingConnectionStatus.Connecting()
      // Prepared upfront, but not registered: cleanup initially captures a pre-channel Connecting.
      val channel = mock[ManagedChannel]
      val worker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
      manager.stateRef.set(
        State(UnlessShutdown.Outcome(Map(endpoint.id -> initialOutgoingConnectionAttempt)))
      )
      when(ref.close()).thenAnswer {
        // Simulate channel creation after the outgoing connection attempt's ID was saved,
        //  before that outgoing connection attempt is stopped.
        val (withChannel, _) = manager.stateRef
          .get()
          .attemptTransitionToConnectingWithChannel(
            endpoint.id,
            channel,
            authenticationContextO = None,
          )
        val (withWorker, _) = withChannel.attemptTransitionToConnectingWithChannelAndWorker(
          endpoint.id,
          channel,
          worker,
        )
        manager.stateRef.set(withWorker)
      }

      manager.shutdownConnection(
        Left(endpoint.id),
        clearNetworkRefAssociations = true,
        closeNetworkRefs = true,
        clearEndpointAssociations = false,
      )

      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(
          endpoint.id -> P2POutgoingConnectionStatus.DisconnectingFromChannel(
            channel,
            authenticationContextO = None,
            worker,
            initialOutgoingConnectionAttempt.attemptId,
          )
        )
      )
    }

    "preserve a replacement installed between ref cleanup and stopping outgoing connection attempts" in {
      Table("has old outgoing channel", false, true).forEvery { hasOldChannel =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val manager = newManager(connectionState, mock[P2PConnectionEventListener])
        val ref =
          installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
        val oldChannel = mock[ManagedChannel]
        val oldWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
        if (hasOldChannel)
          manager.stateRef.set(
            State(
              UnlessShutdown.Outcome(
                Map(
                  endpoint.id -> P2POutgoingConnectionStatus.ConnectingOnChannel(
                    oldChannel,
                    authenticationContextO = None,
                    Some(oldWorker),
                  )
                )
              )
            )
          )

        val replacementSender = newSender(outgoing = true)
        val replacementChannel = mock[ManagedChannel]
        val replacementWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
        val replacementStatus = P2POutgoingConnectionStatus.ConnectingOnChannel(
          replacementChannel,
          authenticationContextO = None,
          Some(replacementWorker),
        )
        when(ref.close()).thenAnswer {
          // Actor teardown removes the ref but retains its endpoint identity binding.
          connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
          connectionState.getNetworkRef(peerNode) shouldBe None
          // Install the replacement before shutdown stops the original outgoing connection attempt.
          installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
          manager.stateRef.set(
            State(UnlessShutdown.Outcome(Map(endpoint.id -> replacementStatus)))
          )
        }

        // This call cleans up the ref (running the callback above), then tries to stop the outgoing
        //  connection attempt whose ID was saved before cleanup. The attemptId check rejects
        //  the replacement outgoing connection attempt.
        manager.shutdownConnection(
          Left(endpoint.id),
          clearNetworkRefAssociations = true,
          closeNetworkRefs = true,
          expectedNetworkRefO = Some(ref),
          clearEndpointAssociations = false,
        )

        // The stopping step preserved both the replacement ref and its outgoing connection attempt.
        connectionState.getSender(address) shouldBe Some(replacementSender)
        connectionState.isDefined(endpoint.id) shouldBe true
        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          Map(endpoint.id -> replacementStatus)
        )
        val (_, retry) =
          manager.stateRef.get().attemptTransitionToRetryConnecting(endpoint.id, replacementChannel)
        retry.result shouldBe true
        verify(ref).close()
        verify(replacementChannel, never).shutdown()
      }
    }

    "stop the outgoing worker whose attemptId was saved before ref cleanup if it is still current" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val manager = newManager(connectionState, mock[P2PConnectionEventListener])
      // Register the peer's ref, sender, and endpoint association, plus a pending outgoing worker.
      val ref =
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = true))
      val channel = mock[ManagedChannel]
      val worker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
      manager.stateRef.set(
        State(
          UnlessShutdown.Outcome(
            Map(
              endpoint.id -> P2POutgoingConnectionStatus.ConnectingOnChannel(
                channel,
                authenticationContextO = None,
                Some(worker),
              )
            )
          )
        )
      )

      // Remember the original outgoing connection attempt's identity for the assertions below.
      //  Unlike the preceding race test, nothing installs a replacement during ref cleanup.
      val outgoingConnectionAttemptId =
        manager.stateRef.get().p2pOutgoingConnectionsStatus.toOption.value(endpoint.id).attemptId
      // Shutdown saves this same attemptId before ref cleanup, then checks it before stopping
      //  the worker. The outgoing connection attempt is still current, so the guard must allow this.
      manager.shutdownConnection(
        Left(endpoint.id),
        clearNetworkRefAssociations = true,
        closeNetworkRefs = true,
        expectedNetworkRefO = Some(ref),
        clearEndpointAssociations = false,
      )

      // Ref cleanup is complete, but stopping the worker is cooperative: its channel and future
      //  remain recorded as disconnecting until the worker observes the request.
      connectionState.connections should contain only Some(endpoint.id) -> Some(peerNode)
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(
          endpoint.id ->
            P2POutgoingConnectionStatus.DisconnectingFromChannel(
              channel,
              authenticationContextO = None,
              worker,
              outgoingConnectionAttemptId,
            )
        )
      )
      // Simulate the worker's next retry check: it must stop rather than reconnect the removed peer.
      val (_, retry) =
        manager.stateRef.get().attemptTransitionToRetryConnecting(endpoint.id, channel)
      retry.result shouldBe false
    }
  }

  "outgoing setup cleanup" should {

    "preserve a replacement outgoing attempt after an old sender completes" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val replacementSender = newSender(outgoing = true)
      val ref = installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
      // The old sender's completion arrives only after a new sender and attempt occupy the endpoint.
      val oldSender = newSender(outgoing = true)
      val replacementChannel = mock[ManagedChannel]
      val replacementStatus =
        P2POutgoingConnectionStatus.ConnectedOnChannel(
          replacementChannel,
          authenticationContextO = None,
        )
      manager.stateRef.set(
        State(UnlessShutdown.Outcome(Map(endpoint.id -> replacementStatus)))
      )

      manager.shutdownOutgoingConnectionDueToRemoteCompletion(endpoint.id, oldSender)

      // Balance the old setup without stopping or unregistering its replacement.
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(endpoint.id -> replacementStatus)
      )
      connectionState.getSender(address) shouldBe Some(replacementSender)
      verify(ref, never).close()
      verify(replacementChannel, never).shutdownNow()
      verify(listener).onDisconnect(eqTo(oldSender.connectionSetupId), eqTo(endpoint.id))(
        any[TraceContext]
      )
    }

    "preserve a replacement outgoing attempt after an old sender fails" in {
      // The actor can address the same outgoing sender by endpoint or by node.
      Table("node address", false, true).forEvery { nodeAddress =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val replacementSender = newSender(outgoing = true)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
        val oldSender = newSender(outgoing = true, Some(endpoint.id))
        val replacementChannel = mock[ManagedChannel]
        val replacementStatus =
          P2POutgoingConnectionStatus.ConnectedOnChannel(
            replacementChannel,
            authenticationContextO = None,
          )
        manager.stateRef.set(State(UnlessShutdown.Outcome(Map(endpoint.id -> replacementStatus))))

        // Deliver a late failure from the old sender after installing its replacement.
        manager.handleSendFailure(
          if (nodeAddress) address else Left(endpoint.id),
          oldSender,
          new RuntimeException("late failure"),
        )

        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          Map(endpoint.id -> replacementStatus)
        )
        connectionState.getSender(address) shouldBe Some(replacementSender)
        connectionState.getNetworkRef(peerNode) shouldBe Some(ref)
        verify(replacementChannel, never).shutdownNow()
        verify(ref, never).close()
        verify(listener).onDisconnect(eqTo(oldSender.connectionSetupId), eqTo(endpoint.id))(
          any[TraceContext]
        )
      }
    }

    "pair the setup notification when shutdown happens before sender registration" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val ref = mock[P2PNetworkRef[BftOrderingMessage]]
      connectionState.addNetworkRefIfMissing(Left(endpoint.id))(() => fail())(() => ref)
      val channel = mock[ManagedChannel]
      val outgoingConnection = P2POutgoingConnectionStatus.ConnectingOnChannel(
        channel,
        authenticationContextO = None,
        connectWorkerO = None,
      )
      manager.stateRef.set(
        State(UnlessShutdown.Outcome(Map(endpoint.id -> outgoingConnection)))
      )

      val setupId = outgoingConnection.attemptId.connectionSetupId
      listener.onConnect(setupId, Some(endpoint.id))
      manager.shutdownConnection(
        Left(endpoint.id),
        clearNetworkRefAssociations = true,
        closeNetworkRefs = true,
        clearEndpointAssociations = false,
      )

      verify(listener).onDisconnect(eqTo(setupId), eqTo(endpoint.id))(any[TraceContext])
    }

    "disconnect a losing duplicate setup without removing the registered winner" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val winningSender = newSender(outgoing = false)
      installPeerConnectionAndAssociateEndpoint(connectionState, winningSender)

      val losingSetupId = P2PConnectionSetupId()
      val losingAttemptId = OutgoingConnectionAttemptId(id = losingSetupId.id)
      val losingSender =
        newSender(outgoing = true, connectionSetupId = losingSetupId)
      manager.stateRef.set(
        State(
          UnlessShutdown.Outcome(
            Map(endpoint.id -> P2POutgoingConnectionStatus.Connecting(losingAttemptId))
          )
        )
      )
      listener.onConnect(winningSender.connectionSetupId, Some(endpoint.id))
      listener.onConnect(losingSetupId, Some(endpoint.id))

      manager.shutdownOutgoingConnectionDueToRemoteCompletion(endpoint.id, losingSender)

      connectionState.getSender(address) shouldBe Some(winningSender)
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(Map.empty)
      verify(listener).onDisconnect(eqTo(losingSetupId), eqTo(endpoint.id))(any[TraceContext])
      verify(listener, never).onDisconnect(
        eqTo(winningSender.connectionSetupId),
        eqTo(endpoint.id),
      )(any[TraceContext])
    }
  }

  "incoming cleanup" should {

    "not stop an outgoing winner when a duplicate incoming sender was never registered" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val outgoingWinner = newSender(outgoing = true)
      val ref = installPeerConnectionAndAssociateEndpoint(connectionState, outgoingWinner)
      val channel = mock[ManagedChannel]
      val outgoingStatus =
        P2POutgoingConnectionStatus.ConnectedOnChannel(channel, authenticationContextO = None)
      manager.stateRef.set(
        State(UnlessShutdown.Outcome(Map(endpoint.id -> outgoingStatus)))
      )
      val incomingDuplicate =
        newSender(outgoing = false, maybeP2PEndpointId = Some(endpoint.id))
      listener.onConnect(outgoingStatus.attemptId.connectionSetupId, Some(endpoint.id))
      listener.onConnect(incomingDuplicate.connectionSetupId, Some(endpoint.id))

      manager.shutdownIncomingConnectionDueToRemoteCompletion(incomingDuplicate)

      connectionState.getSender(address) shouldBe Some(outgoingWinner)
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(endpoint.id -> outgoingStatus)
      )
      verify(channel, never).shutdown()
      verify(listener).onDisconnect(
        eqTo(incomingDuplicate.connectionSetupId),
        eqTo(endpoint.id),
      )(any[TraceContext])
      verify(listener, never).onDisconnect(
        eqTo(outgoingStatus.attemptId.connectionSetupId),
        eqTo(endpoint.id),
      )(any[TraceContext])
      verify(ref, never).close()
    }

    "notify the advertised endpoint when a rejected sender was never registered" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val sender = newSender(outgoing = false, maybeP2PEndpointId = Some(endpoint.id))
      listener.onConnect(sender.connectionSetupId, Some(endpoint.id))

      manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)

      verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(endpoint.id))(
        any[TraceContext]
      )
    }

    "stop an outgoing connection attempt initially in Connecting with no registered channel, but preserve replacements" in {
      // These cases describe what happens to the outgoing connection attempt while the incoming
      //  ref closes, after its associations are removed but before outgoing attempts are stopped:
      //  - unchanged: the original outgoing connection attempt still has no registered channel.
      //  - channel created: that same outgoing connection attempt registers a channel and worker.
      //  - replaced: a new connection/ref and a different outgoing connection attempt are installed.
      Table("during ref cleanup", "unchanged Connecting", "channel created", "replaced").forEvery {
        phase =>
          val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
          val manager = newManager(connectionState, mock[P2PConnectionEventListener])
          val sender = newSender(outgoing = false)
          val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
          val initialOutgoingConnectionAttempt = P2POutgoingConnectionStatus.Connecting()
          val replacementOutgoingConnectionAttempt = P2POutgoingConnectionStatus.Connecting()
          val channel = mock[ManagedChannel]
          val worker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
          // Start with an incoming connection and a simultaneous outgoing connection attempt in
          //  Connecting. The mock channel is prepared above, but is not yet registered in this state.
          manager.stateRef.set(
            State(UnlessShutdown.Outcome(Map(endpoint.id -> initialOutgoingConnectionAttempt)))
          )
          when(ref.close()).thenAnswer {
            // Incoming cleanup has saved the original outgoing connection attempt's ID and removed
            //  the incoming ref. Use close() to deterministically simulate activity in this race window.
            connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
            connectionState.getNetworkRef(peerNode) shouldBe None
            phase match {
              case "channel created" =>
                // Advance the original outgoing connection attempt without changing its attemptId.
                val (withChannel, _) =
                  manager.stateRef
                    .get()
                    .attemptTransitionToConnectingWithChannel(
                      endpoint.id,
                      channel,
                      authenticationContextO = None,
                    )
                val (withWorker, _) = withChannel.attemptTransitionToConnectingWithChannelAndWorker(
                  endpoint.id,
                  channel,
                  worker,
                )
                manager.stateRef.set(withWorker)
              case "replaced" =>
                // Install a replacement with a distinct attemptId, which old cleanup must not stop.
                installPeerConnectionAndAssociateEndpoint(
                  connectionState,
                  newSender(outgoing = false),
                )
                manager.stateRef.set(
                  State(
                    UnlessShutdown.Outcome(Map(endpoint.id -> replacementOutgoingConnectionAttempt))
                  )
                )
              case _ => ()
            }
          }

          // Remote completion removes the incoming connection and calls ref.close(), executing the
          //  body registered by when(ref.close()).thenAnswer above. It then stops outgoing connection
          //  attempts only if their saved attemptId still matches.
          manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)

          // An unchanged Connecting entry is removed immediately. An original worker that registered
          //  a channel is asked to disconnect cooperatively. A replacement remains untouched.
          //  Check the outgoing connection state because the ref.close() stub changes those attempts
          //  while incoming cleanup is in progress; removing the incoming ref alone is not enough.
          val expectedStatuses = phase match {
            case "channel created" =>
              Map(
                endpoint.id -> P2POutgoingConnectionStatus.DisconnectingFromChannel(
                  channel,
                  authenticationContextO = None,
                  worker,
                  initialOutgoingConnectionAttempt.attemptId,
                )
              )
            case "replaced" => Map(endpoint.id -> replacementOutgoingConnectionAttempt)
            case _ => Map.empty
          }
          manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
            expectedStatuses
          )
          if (phase == "unchanged Connecting") {
            // A removed endpoint's stopped outgoing connection attempt must not publish its channel later.
            val (_, publish) = manager.stateRef
              .get()
              .attemptTransitionToConnectingWithChannel(
                endpoint.id,
                channel,
                authenticationContextO = None,
              )
            publish.result shouldBe false
          }
          // The identity binding survives regardless of whether a replacement ref was installed.
          connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
          verify(ref).close()
      }
    }

    "cancel the pending outgoing worker even when actor teardown no longer owns the ref" in {
      Table("send failure", false, true).forEvery { sendFailure =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val sender = newSender(outgoing = false)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
        val channel = mock[ManagedChannel]
        val worker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
        manager.stateRef.set(
          State(
            UnlessShutdown.Outcome(
              Map(
                endpoint.id -> P2POutgoingConnectionStatus.ConnectingOnChannel(
                  channel,
                  authenticationContextO = None,
                  Some(worker),
                )
              )
            )
          )
        )
        when(ref.close()).thenAnswer {
          connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
          connectionState.getNetworkRef(peerNode) shouldBe None
          // Simulate PostStop after incoming cleanup already removed the actor's ref.
          manager.shutdownConnection(
            Left(endpoint.id),
            clearNetworkRefAssociations = true,
            closeNetworkRefs = false,
            expectedNetworkRefO = Some(ref),
            clearEndpointAssociations = false,
          )
        }

        val outgoingConnectionAttemptId =
          manager.stateRef.get().p2pOutgoingConnectionsStatus.toOption.value(endpoint.id).attemptId
        val outgoingSetupId = outgoingConnectionAttemptId.connectionSetupId
        val incomingSetupId = sender.connectionSetupId
        listener.onConnect(outgoingSetupId, Some(endpoint.id))
        listener.onConnect(incomingSetupId, Some(endpoint.id))
        if (sendFailure)
          manager.handleSendFailure(address, sender, new RuntimeException("send failed"))
        else manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)

        connectionState.connections should contain only Some(endpoint.id) -> Some(peerNode)
        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          Map(
            endpoint.id -> P2POutgoingConnectionStatus.DisconnectingFromChannel(
              channel,
              authenticationContextO = None,
              worker,
              outgoingConnectionAttemptId,
            )
          )
        )
        // The worker must stop rather than reconnect, even if endpoint removal now skips disconnect
        //  because the ref is gone and the disconnection notification has not been processed yet.
        val (stoppedState, retry) =
          manager.stateRef.get().attemptTransitionToRetryConnecting(endpoint.id, channel)
        retry.result shouldBe false
        stoppedState.p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(Map.empty)
        verify(ref).close()
        verify(listener).onDisconnect(eqTo(incomingSetupId), eqTo(endpoint.id))(
          any[TraceContext]
        )
        verify(listener).onDisconnect(eqTo(outgoingSetupId), eqTo(endpoint.id))(
          any[TraceContext]
        )
      }
    }

    "stop the outgoing attempts of displaced endpoint refs, preserving the authenticating endpoint's and replacements" in {
      // (sibling authenticates, node ref installed): the endpoints whose attempts must be stopped.
      Table("sibling authenticates", true, false).forEvery { siblingAuthenticates =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val secondEndpoint = PlainTextP2PEndpoint("second", Port.tryCreate(1235))
        val ref1 = mock[P2PNetworkRef[BftOrderingMessage]]
        val ref2 = mock[P2PNetworkRef[BftOrderingMessage]]
        val nodeRef = mock[P2PNetworkRef[BftOrderingMessage]]
        connectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, peerNode) shouldBe Right(())
        connectionState.associateP2PEndpointIdToBftNodeId(secondEndpoint.id, peerNode) shouldBe
          Right(())
        // Both endpoints are pinned to the node, which has no node ref yet, so each endpoint gets its
        //  own dialing ref (the "already present" action must not run).
        connectionState.addNetworkRefIfMissing(Left(endpoint.id))(() => fail())(() => ref1)
        connectionState.addNetworkRefIfMissing(Left(secondEndpoint.id))(() => fail())(() => ref2)
        def status(
            owner: P2PNetworkRef[BftOrderingMessage]
        ): (ManagedChannel, P2POutgoingConnectionStatus.ConnectingOnChannel) = {
          val channel = mock[ManagedChannel]
          channel -> P2POutgoingConnectionStatus.ConnectingOnChannel(
            channel,
            None,
            Some(PromiseUnlessShutdown.unsupervised[Unit]().futureUS),
            OutgoingConnectionAttemptId(owningNetworkRefO = Some(owner)),
          )
        }
        // When the sibling authenticates, only the first endpoint's ref is displaced; when a node
        //  ref is installed, the first endpoint already has a replacement attempt owned by it.
        val (channel1, status1) = status(if (siblingAuthenticates) ref1 else nodeRef)
        val (channel2, status2) = status(ref2)
        manager.stateRef.set(
          State(
            UnlessShutdown.Outcome(Map(endpoint.id -> status1, secondEndpoint.id -> status2))
          )
        )

        // Trigger the displacement: either the second endpoint's own attempt authenticates, closing
        //  the first endpoint's ref, or a node ref is installed, closing both endpoint refs.
        if (siblingAuthenticates)
          connectionState.associateP2PEndpointIdToBftNodeId(
            secondEndpoint.id,
            peerNode,
            outgoingAttemptCompleting = true,
          )
        else
          connectionState.addNetworkRefIfMissing(Right(peerNode))(() => fail())(() => nodeRef)

        // Refs: the sibling case consolidates onto the authenticating endpoint's ref (ref2), closing
        //  only ref1; installing a node ref replaces, and so closes, both endpoint refs.
        verify(ref1).close()
        if (siblingAuthenticates) verify(ref2, never).close() else verify(ref2).close()
        verify(nodeRef, never).close()

        // Attempts: an attempt is alive if it can still transition to
        //  retrying; a stopped attempt cannot.
        def alive(endpointId: P2PEndpoint.Id, channel: ManagedChannel) =
          manager.stateRef.get().attemptTransitionToRetryConnecting(endpointId, channel)._2.result
        // Stopped: the displaced sibling's attempt. Preserved: the authenticating endpoint's own
        //  attempt, or a replacement attempt owned by the new node ref.
        alive(endpoint.id, channel1) shouldBe !siblingAuthenticates
        alive(secondEndpoint.id, channel2) shouldBe siblingAuthenticates
        // Exactly the stopped attempt is reported as disconnected, balancing its earlier `onConnect`.
        val (stoppedEndpoint, stoppedStatus) =
          if (siblingAuthenticates) endpoint.id -> status1 else secondEndpoint.id -> status2
        verify(listener).onDisconnect(
          eqTo(stoppedStatus.attemptId.connectionSetupId),
          eqTo(stoppedEndpoint),
        )(any[TraceContext])
        verify(listener, times(1)).onDisconnect(any[P2PConnectionSetupId], any[P2PEndpoint.Id])(
          any[TraceContext]
        )
      }
    }

    "preserve a replacement outgoing worker installed while the old ref closes" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val sender = newSender(outgoing = false)
      val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
      val oldChannel = mock[ManagedChannel]
      val oldWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
      val oldStatus =
        P2POutgoingConnectionStatus.ConnectingOnChannel(
          oldChannel,
          authenticationContextO = None,
          Some(oldWorker),
        )
      manager.stateRef.set(
        State(
          UnlessShutdown.Outcome(Map(endpoint.id -> oldStatus))
        )
      )
      val replacementChannel = mock[ManagedChannel]
      val replacementWorker = PromiseUnlessShutdown.unsupervised[Unit]().futureUS
      val replacementStatus = P2POutgoingConnectionStatus.ConnectingOnChannel(
        replacementChannel,
        authenticationContextO = None,
        Some(replacementWorker),
      )
      when(ref.close()).thenAnswer {
        installPeerConnectionAndAssociateEndpoint(connectionState, newSender(outgoing = false))
        manager.stateRef.set(
          State(UnlessShutdown.Outcome(Map(endpoint.id -> replacementStatus)))
        )
      }

      manager.shutdownIncomingConnectionDueToRemoteCompletion(sender)
      manager.handleSendFailure(address, sender, new RuntimeException("late send failure"))

      connectionState.isDefined(endpoint.id) shouldBe true
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(endpoint.id -> replacementStatus)
      )
      val (_, retry) =
        manager.stateRef.get().attemptTransitionToRetryConnecting(endpoint.id, replacementChannel)
      retry.result shouldBe true
      verify(oldChannel, never).shutdown()
      verify(replacementChannel, never).shutdown()
      verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(endpoint.id))(
        any[TraceContext]
      )
      verify(listener).onDisconnect(
        eqTo(oldStatus.attemptId.connectionSetupId),
        eqTo(endpoint.id),
      )(
        any[TraceContext]
      )
    }
  }

  "send failure cleanup" should {

    "close an incoming ref regardless of remote-completion ordering and preserve its replacement" in {
      Table("remote completion first", false, true).forEvery { remoteCompletionFirst =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val sender = newSender(outgoing = false)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
        val failure = new RuntimeException("send failed")

        if (remoteCompletionFirst)
          connectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
            sender
          ) shouldBe Seq(
            endpoint.id
          )

        manager.handleSendFailure(address, sender, failure)
        connectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
          sender
        ) shouldBe empty
        connectionState.connections should contain only Some(endpoint.id) -> Some(peerNode)
        connectionState.getNetworkRef(peerNode) shouldBe None
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
        connectionState.getSender(address) shouldBe None
        verify(ref, times(1)).close()
        verify(sender.grpcStreamObserver).onError(failure)
        if (!remoteCompletionFirst)
          verify(listener).onDisconnect(any[P2PConnectionSetupId], eqTo(endpoint.id))(
            any[TraceContext]
          )
        else {
          // The endpoints were already cleaned up, so only a node-level notification remains.
          verify(listener).onNodeDisconnect(eqTo(sender.connectionSetupId))(any[TraceContext])
          verifyNoMoreInteractions(listener)
        }

        val replacementSender = newSender(outgoing = false)
        val replacementRef =
          installPeerConnectionAndAssociateEndpoint(connectionState, replacementSender)
        manager.handleSendFailure(address, sender, failure)
        connectionState.shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
          sender
        ) shouldBe empty
        connectionState.getNetworkRef(peerNode) shouldBe Some(replacementRef)
        connectionState.getSender(address) shouldBe Some(replacementSender)
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
        verify(replacementRef, never).close()
      }
    }

    "retain an outgoing ref and its endpoint association for retries" in {
      // Exercise both ways an actor can address the active outgoing sender.
      Table("node address", false, true).forEvery { nodeAddress =>
        val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
        val listener = mock[P2PConnectionEventListener]
        val manager = newManager(connectionState, listener)
        val channel = mock[ManagedChannel]
        when(channel.isShutdown).thenReturn(true)
        val status = P2POutgoingConnectionStatus.ConnectedOnChannel(
          channel,
          authenticationContextO = None,
        )
        val sender =
          newSender(outgoing = true, connectionSetupId = status.attemptId.connectionSetupId)
        val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
        manager.stateRef.set(State(UnlessShutdown.Outcome(Map(endpoint.id -> status))))

        manager.handleSendFailure(
          if (nodeAddress) address else Left(endpoint.id),
          sender,
          new RuntimeException("send failed"),
        )

        // Remove the failed sender and attempt, but keep the ref and association for retry.
        manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
          Map.empty
        )
        connectionState.getSender(address) shouldBe None
        connectionState.getNetworkRef(peerNode) shouldBe Some(ref)
        connectionState.getBftNodeId(endpoint.id) shouldBe Some(peerNode)
        verify(ref, never).close()
        verify(listener).onDisconnect(any[P2PConnectionSetupId], eqTo(endpoint.id))(
          any[TraceContext]
        )
      }
    }

    "stop only the sender's attempt and notify all associated endpoints for a node address" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val channel = mock[ManagedChannel]
      when(channel.isShutdown).thenReturn(true)
      val status = P2POutgoingConnectionStatus.ConnectedOnChannel(
        channel,
        authenticationContextO = None,
      )
      val sender =
        newSender(outgoing = true, connectionSetupId = status.attemptId.connectionSetupId)
      val ref = installPeerConnectionAndAssociateEndpoint(connectionState, sender)
      // Both endpoints share the sender, but the second endpoint has a distinct outgoing attempt.
      val secondEndpoint = PlainTextP2PEndpoint("second", Port.tryCreate(1235))
      connectionState.associateP2PEndpointIdToBftNodeId(secondEndpoint.id, peerNode) shouldBe Right(
        ()
      )
      val otherChannel = mock[ManagedChannel]
      val otherStatus = P2POutgoingConnectionStatus.ConnectedOnChannel(
        otherChannel,
        authenticationContextO = None,
      )
      manager.stateRef.set(
        State(UnlessShutdown.Outcome(Map(endpoint.id -> status, secondEndpoint.id -> otherStatus)))
      )

      // Resolve the failed attempt by setup ID, not by the node-addressed ref.
      manager.handleSendFailure(address, sender, new RuntimeException("send failed"))

      // The unrelated attempt survives, while both endpoints receive the sender's disconnect.
      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(
        Map(secondEndpoint.id -> otherStatus)
      )
      connectionState.getSender(address) shouldBe None
      connectionState.getNetworkRef(peerNode) shouldBe Some(ref)
      verify(otherChannel, never).shutdownNow()
      Seq(endpoint.id, secondEndpoint.id).foreach { endpointId =>
        verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(endpointId))(
          any[TraceContext]
        )
      }
    }

    "stop an unregistered sender's matching attempt for a node address" in {
      val connectionState = new P2PGrpcConnectionState(selfNode, loggerFactory)
      val listener = mock[P2PConnectionEventListener]
      val manager = newManager(connectionState, listener)
      val channel = mock[ManagedChannel]
      when(channel.isShutdown).thenReturn(true)
      val status =
        P2POutgoingConnectionStatus.ConnectedOnChannel(channel, authenticationContextO = None)
      val sender =
        newSender(outgoing = true, connectionSetupId = status.attemptId.connectionSetupId)
      // There is no sender association to look up: only the setup ID identifies the attempt.
      manager.stateRef.set(State(UnlessShutdown.Outcome(Map(endpoint.id -> status))))

      manager.handleSendFailure(address, sender, new RuntimeException("send failed"))

      manager.stateRef.get().p2pOutgoingConnectionsStatus shouldBe UnlessShutdown.Outcome(Map.empty)
      verify(listener).onDisconnect(eqTo(sender.connectionSetupId), eqTo(endpoint.id))(
        any[TraceContext]
      )
    }
  }

  private def removeByOperator(
      manager: P2PGrpcConnectionManager,
      addressId: P2PAddress.Id,
  ): Unit =
    manager.shutdownConnection(
      addressId,
      clearNetworkRefAssociations = true,
      closeNetworkRefs = true,
      clearEndpointAssociations = true,
    )

  private def installPeerConnectionAndAssociateEndpoint(
      connectionState: P2PGrpcConnectionState,
      sender: PeerSender,
  ): P2PNetworkRef[BftOrderingMessage] = {
    val ref = mock[P2PNetworkRef[BftOrderingMessage]]
    connectionState.addNetworkRefIfMissing(address)(() => fail())(() => ref)
    connectionState.associateP2PEndpointIdToBftNodeId(endpoint.id, peerNode) shouldBe Right(())
    connectionState.addSenderIfMissing(peerNode, sender) shouldBe true
    ref
  }

  private def newSender(
      outgoing: Boolean,
      maybeP2PEndpointId: Option[P2PEndpoint.Id] = None,
      connectionSetupId: P2PConnectionSetupId = P2PConnectionSetupId(),
  ): PeerSender =
    new PeerSender(
      mock[CallStreamObserver[BftOrderingMessage]],
      isOutgoingConnection = outgoing,
      flowControlEnabled = false,
      maxSendQueueSize = PositiveInt.one,
      dropNewest = false,
      readyAllowance = PositiveInt.one,
      installOnReadyHandlerO = Some(_ => ()),
      onBusyDuration = _ => (),
      onGrpcOnNext = _ => (),
      onAsyncSendError = (_, _) => fail("Unexpected asynchronous send"),
      targetBftNodeIdRef = new AtomicReference(Some(peerNode)),
      connectionSetupId = connectionSetupId,
      maybeP2PEndpointId = maybeP2PEndpointId,
    )

  private def newManager(
      state: P2PGrpcConnectionState,
      listener: P2PConnectionEventListener,
      metrics: BftOrderingMetrics = mock[BftOrderingMetrics],
      store: P2PEndpointsStore[PekkoEnv] = mock[P2PEndpointsStore[PekkoEnv]],
      thisNode: BftNodeId = selfNode,
  ): P2PGrpcConnectionManager =
    new P2PGrpcConnectionManager(
      pvv = testedProtocolVersionValidation,
      thisNode = thisNode,
      p2pConnectionManagementConfig = P2PConnectionManagementConfig(),
      p2pGrpcConnectionState = state,
      p2pEndpointsStore = store,
      authenticationInitialState = None,
      serverToClientAuthenticationEndpoint = None,
      p2pConnectionEventListener = listener,
      p2pNetworkIn = mock[ModuleRef[BftOrderingMessage]],
      metrics = metrics,
      clock = mock[Clock],
      transportMetricsConfig = P2PTransportMetricsConfig(enabled = false),
      longRunningExecutor = mock[ExecutorService],
      timeouts = timeouts,
      loggerFactory = loggerFactory,
    )(directExecutionContext, metricsContext)
}
