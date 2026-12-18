// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc

import cats.syntax.eq.*
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcConnectionManager.PeerSender
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.P2PEndpoint
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PConnectionState
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.core.modules.p2p.P2PConnectionState.P2PEndpointIdAssociationResult
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.BftNodeId
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  P2PAddress,
  P2PNetworkRef,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.Miscellaneous.{
  BeforeAndAfter,
  ResultWithLogs,
  objId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.utils.NamedLoggingUtils
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30.BftOrderingMessage
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.{AtomicUtil, SingleUseCell}
import org.slf4j.event.Level

import java.util.concurrent.atomic.AtomicReference

/** Unified central bookkeeping of all P2P gRPC connections in the BFT orderer.
  */
class P2PGrpcConnectionState(
    private val thisNode: BftNodeId, // Useful when debugging
    override val loggerFactory: NamedLoggerFactory,
    rejectConflictingEndpointAssociations: Boolean = true,
) extends P2PConnectionState
    with NamedLogging
    with NamedLoggingUtils
    with PrettyPrintingFromCompanion {

  import P2PGrpcConnectionState.*

  private val stateRef = new AtomicReference(State())

  // Registered once by the connection manager, which is built after this state: closing a displaced
  //  ref does not stop its already registered outgoing connection attempt, so the manager must
  //  cancel it for the given endpoints.
  private val displacedEndpointRefsListener =
    new SingleUseCell[(Seq[P2PEndpoint.Id], TraceContext) => Unit]

  private[grpc] def registerDisplacedEndpointRefsListener(
      listener: (Seq[P2PEndpoint.Id], TraceContext) => Unit
  ): Unit =
    if (displacedEndpointRefsListener.putIfAbsent(listener).isDefined)
      throw new IllegalStateException("A displaced endpoint refs listener is already registered")

  private def onEndpointRefsDisplaced(endpointIds: Seq[P2PEndpoint.Id])(implicit
      traceContext: TraceContext
  ): Unit =
    displacedEndpointRefsListener.get.foreach(_(endpointIds, traceContext))

  override def prettyCompanion: PrettyPrintingCompanion[P2PGrpcConnectionState] =
    P2PGrpcConnectionState

  override def connections(implicit
      traceContext: TraceContext
  ): Seq[(Option[P2PEndpoint.Id], Option[BftNodeId])] = {
    logger.debug(s"P2P connection state (`knownConnections`): $this")
    val state = stateRef.get()
    import state.*
    val endpoints = (
      // All active endpoints
      p2pEndpointIdToNetworkRef.map { case (p2pEndpointId, _) =>
        Some(p2pEndpointId) -> None
      } ++
        // All endpoint identity bindings, including those without a sender
        p2pEndpointIdToBftNodeId
          .map { case (p2pEndpointId, bftNodeId) =>
            Some(p2pEndpointId) -> Some(bftNodeId)
          }
    ).toMap.toSeq // Deduplicate endpoint IDs, keeping the identity binding when present
    val result =
      endpoints ++
        // All the BFT node IDs with a network ref but without an endpoint
        bftNodeIdToNetworkRef.keys
          .filterNot(p2pEndpointIdToBftNodeId.values.toSeq.contains)
          .map(bftNodeId => None -> Some(bftNodeId))
    logger.debug(s"Known connections: $result")
    result
  }

  override def isDefined(p2pEndpointId: P2PEndpoint.Id)(implicit
      traceContext: TraceContext
  ): Boolean =
    connections.flatMap(_._1).contains(p2pEndpointId)

  override def isOutgoing(p2pEndpointId: P2PEndpoint.Id): Boolean = {
    val state = stateRef.get()
    import state.*
    // Report the active transport's direction. Without a sender, treat an existing ref as an
    //  outgoing attempt, including during teardown when a ref can temporarily outlive its sender.
    p2pEndpointIdToBftNodeId
      .get(p2pEndpointId)
      .flatMap(bftNodeIdToPeerSender.get)
      .map(_.isOutgoingConnection)
      .getOrElse(p2pEndpointIdToNetworkRef.contains(p2pEndpointId))
  }

  override def hasSender(p2pAddressId: P2PAddress.Id)(implicit
      traceContext: TraceContext
  ): Boolean = {
    val state = stateRef.get()
    import state.*
    p2pAddressId match {
      case Right(bftNodeId) =>
        bftNodeIdToPeerSender.contains(bftNodeId)
      case Left(p2pEndpointId) =>
        p2pEndpointIdToBftNodeId.get(p2pEndpointId).exists(bftNodeIdToPeerSender.contains)
    }
  }

  override def getBftNodeId(p2pEndpointId: P2PEndpoint.Id): Option[BftNodeId] =
    stateRef.get().p2pEndpointIdToBftNodeId.get(p2pEndpointId)

  override def hasAuthenticatedSender(
      p2pEndpointId: Option[P2PEndpoint.Id],
      nodeId: BftNodeId,
  ): Boolean = {
    val state = stateRef.get()
    // A live sender is required (a retained binding or ref is not enough), and a given endpoint
    //  must still be bound to this node, so that a stale `Authenticated(node, endpoint)` event
    //  that was queued before the endpoint was rebound or removed doesn't count as authenticated.
    state.bftNodeIdToPeerSender.contains(nodeId) &&
    p2pEndpointId.forall(id => state.p2pEndpointIdToBftNodeId.get(id).contains(nodeId))
  }

  override def getNetworkRef(bftNodeId: BftNodeId): Option[P2PNetworkRef[BftOrderingMessage]] =
    stateRef.get().bftNodeIdToNetworkRef.get(bftNodeId)

  private[grpc] def ownsNetworkRef(
      addressId: P2PAddress.Id,
      networkRef: P2PNetworkRef[BftOrderingMessage],
  ): Boolean = stateRef.get().ownsNetworkRef(addressId, networkRef)

  def getSender(
      p2pAddressId: P2PAddress.Id
  ): Option[PeerSender] = {
    val state = stateRef.get()
    import state.*
    p2pAddressId match {
      case Right(bftNodeId) =>
        bftNodeIdToPeerSender.get(bftNodeId)
      case Left(p2pEndpointId) =>
        p2pEndpointIdToBftNodeId.get(p2pEndpointId).flatMap(bftNodeIdToPeerSender.get)
    }
  }

  //
  // All update operations ensure that:
  //
  // - A P2P endpoint ID is associated with a BFT node ID as soon as the association is known.
  // - Associating a P2P endpoint ID to this BFT node ID returns an error (self-association is
  //   rejected).
  // - All P2P endpoint IDs for a BFT node ID point to the same network reference to which
  //   the BFT node ID also points, replacing and closing duplicates as they are identified.
  // - No new sender is associated with a BFT node ID if one is already associated with it.
  // - No new network ref is associated with a P2P endpoint ID if one is already associated with it.
  // - No new network ref is associated with a BFT node ID if one is already associated with it.
  //

  override def associateP2PEndpointIdToBftNodeId(
      p2pAddress: P2PAddress
  )(implicit traceContext: TraceContext): P2PEndpointIdAssociationResult[Unit] = {
    val maybeP2PEndpoint = p2pAddress.maybeP2PEndpoint
    val maybeBftNodeId = p2pAddress.maybeBftNodeId
    maybeP2PEndpoint
      .flatMap(e => maybeBftNodeId.map(_ -> e))
      .fold(Right(()): Either[P2PConnectionState.Error, Unit]) { case (bftNodeId, p2pEndpoint) =>
        associateP2PEndpointIdToBftNodeId(p2pEndpoint.id, bftNodeId)
      }
  }

  def associateP2PEndpointIdToBftNodeId(
      p2pAddress: P2PAddress,
      owningNetworkRef: P2PNetworkRef[BftOrderingMessage],
  )(implicit traceContext: TraceContext): Option[P2PEndpointIdAssociationResult[Unit]] = {
    // Validate ownership in the same CAS as association: a separate check would let a removed
    //  actor recreate an endpoint-to-node mapping after teardown, without any network ref.
    val (result, refsToClose) = AtomicUtil
      .updateAndGetComputed(stateRef) { state =>
        if (!state.ownsNetworkRef(p2pAddress.id, owningNetworkRef))
          state -> ResultWithLogs(
            (
              None: Option[P2PEndpointIdAssociationResult[Unit]],
              Iterable.empty[
                (P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])
              ],
            ),
            Level.DEBUG -> (() =>
              s"Not associating $p2pAddress because its network ref no longer belongs to the requesting actor"
            ),
          )
        else
          p2pAddress.maybeP2PEndpoint
            .flatMap(endpoint => p2pAddress.maybeBftNodeId.map(endpoint.id -> _))
            .fold(
              state -> ResultWithLogs(
                (
                  Some(Right(())): Option[P2PEndpointIdAssociationResult[Unit]],
                  Iterable.empty[
                    (P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])
                  ],
                )
              )
            ) { case (endpointId, nodeId) =>
              val (newState, association) =
                state.associateP2PEndpointIdToBftNodeId(
                  thisNode,
                  endpointId,
                  nodeId,
                  rejectConflictingEndpointAssociations,
                )
              val (_, _, result, refsToClose) = association.result
              newState -> ResultWithLogs(
                (
                  Some(result.map(_ => ())): Option[P2PEndpointIdAssociationResult[Unit]],
                  refsToClose,
                ),
                association.logs*
              )
            }
      }
      .logAndExtract(logger, prefix = s"Associating $p2pAddress for its owning network ref: ")
    closeDuplicateNetworkRefs(refsToClose, p2pAddress.maybeP2PEndpoint.map(_.id))
    result
  }

  // `outgoingAttemptCompleting` is set only when the endpoint's own outgoing attempt is the one
  //  authenticating; an incoming connection advertising the endpoint does not complete it.
  def associateP2PEndpointIdToBftNodeId(
      p2pEndpointId: P2PEndpoint.Id,
      bftNodeId: BftNodeId,
      outgoingAttemptCompleting: Boolean = false,
  )(implicit traceContext: TraceContext): P2PEndpointIdAssociationResult[Unit] = {
    val (prevState, newState, result, refsToClose) =
      AtomicUtil
        .updateAndGetComputed(stateRef)(
          _.associateP2PEndpointIdToBftNodeId(
            thisNode,
            p2pEndpointId,
            bftNodeId,
            rejectConflictingEndpointAssociations,
          )
        )
        .logAndExtract(
          logger,
          prefix = s"Associating P2P endpoint $p2pEndpointId to BFT node ID $bftNodeId: ",
        )

    closeDuplicateNetworkRefs(refsToClose, Option.when(outgoingAttemptCompleting)(p2pEndpointId))
    if (result.getOrElse(false)) { // Changes made
      val trimmedPrevState = prevState.only(p2pEndpointId, bftNodeId)
      val trimmedNewState = newState.only(p2pEndpointId, bftNodeId)
      logger.info(
        "Relevant P2P connection state before and after " +
          s"`associateP2PEndpointIdToBftNodeId($p2pEndpointId, $bftNodeId)`: " +
          s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
      )
    } else {
      logger.debug(
        s"No association change of P2P endpoint $p2pEndpointId to BFT node ID $bftNodeId: $result"
      )
    }
    result.map(_ => ())
  }

  // Closes the duplicate refs left after consolidating endpoints onto one node ref.
  //
  //  Closing a ref only stops its actor; the endpoint's connect worker (the gRPC dial and its retry
  //  loop) is registered separately in the connection manager and would keep retrying with no ref
  //  owning it. So the manager is also told which endpoints lost their ref, so that it stops their
  //  workers (see `registerDisplacedEndpointRefsListener`).
  //
  //  The endpoint whose own outgoing attempt is completing authentication is excluded: that
  //  attempt is the one now being established and must not be cancelled.
  private def closeDuplicateNetworkRefs(
      refsToClose: Iterable[(P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])],
      authenticatingEndpointIdO: Option[P2PEndpoint.Id],
  )(implicit traceContext: TraceContext): Unit = {
    refsToClose.foreach { case (endpointId, networkRef) =>
      logger.info(
        s"Closing duplicate network ref ${objId(networkRef)} for endpoint $endpointId after re-association"
      )
      networkRef.close()
    }
    val displacedSiblings =
      refsToClose.view.map(_._1).filterNot(authenticatingEndpointIdO.contains).toSeq.distinct
    if (displacedSiblings.nonEmpty) onEndpointRefsDisplaced(displacedSiblings)
  }

  /** Adds a new sender or completes the endpoint information if already present, returning `false`
    * in that case; called by the connection manager when a new P2P connection is established.
    */
  def addSenderIfMissing(
      bftNodeId: BftNodeId,
      peerSender: PeerSender,
  )(implicit traceContext: TraceContext): Boolean = {
    val (prevState, newState, existingPeerSenderO) =
      AtomicUtil
        .updateAndGetComputed(stateRef)(_.addSenderIfMissing(bftNodeId, peerSender))
        .logAndExtract(
          logger,
          prefix = s"Adding peer sender $peerSender for BFT node ID $bftNodeId: ",
        )
    existingPeerSenderO.fold {
      val trimmedPrevState = prevState.only(bftNodeId, peerSender)
      val trimmedNewState = newState.only(bftNodeId, peerSender)
      logger.info(
        s"Added peer sender $peerSender for BFT node ID $bftNodeId, " +
          s"relevant P2P connection state before and after `addSenderIfMissing($bftNodeId, $peerSender)`: " +
          s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
      )
      true
    } { existingPeerSender =>
      logger.debug(
        s"No association added for BFT node ID $bftNodeId and peer sender $peerSender because one already exists: $existingPeerSender"
      )
      false
    }
  }

  @SuppressWarnings(Array("org.wartremover.warts.Equals"))
  override def addNetworkRefIfMissing(
      p2pAddressId: P2PAddress.Id,
      requireLiveSender: Boolean,
  )(
      actionIfPresent: () => Unit
  )(
      createNetworkRef: () => P2PNetworkRef[BftOrderingMessage]
  )(implicit traceContext: TraceContext): Unit = {
    // The network ref (and thus its connection actor) is created eagerly, on this (the caller's,
    //  i.e. the P2P network output module actor) thread, and *before* it is published to `stateRef`.
    //  This ensures a concurrent shutdown or consolidation always observes the ref and can close it,
    //  rather than racing with a still-pending creation and leaking an untracked connection actor.
    //
    //  Creation uses a two-phase start: the ref is created parked and inert (its connection actor
    //  does not initialize nor touch any address-based connection state), and only the winning ref
    //  is activated, via `startConnection()`, *after* it has been published below. This is why a
    //  parked ref created during a superseded attempt can simply be closed without corrupting the
    //  state now owned by the winner for the same address.
    //
    //  Creation is memoized so that it happens at most once even though the update function may be
    //  re-run on CAS retries. It is only triggered when a new ref is actually needed (i.e. from the
    //  `created` branch of the state transition), so `createNetworkRef` is never called when a ref
    //  already exists.
    val createdNetworkRef = new SingleUseCell[P2PNetworkRef[BftOrderingMessage]]
    def getOrCreateNetworkRef(): P2PNetworkRef[BftOrderingMessage] =
      createdNetworkRef.getOrElse {
        val ref = createNetworkRef()
        createdNetworkRef.putIfAbsent(ref).getOrElse(ref)
      }

    val (prevState, newState, created) =
      AtomicUtil.updateAndGetComputed(stateRef)(
        _.addNetworkRefIfMissing(p2pAddressId, () => getOrCreateNetworkRef(), requireLiveSender)
      )

    if (!created) {
      // A network ref may have been created during a superseded CAS attempt (one that lost the race
      //  to a concurrent modification and, on retry, found a ref already present); it was never
      //  installed and never started, so closing it here is inert (no address-based cleanup) and
      //  simply avoids leaking its parked connection actor.
      createdNetworkRef.get.foreach { orphanNetworkRef =>
        logger.debug(
          s"Closing network ref ${objId(orphanNetworkRef)} created for $p2pAddressId during a " +
            "superseded attempt, as one already exists"
        )
        orphanNetworkRef.close()
      }
      actionIfPresent()
      logger.debug(s"No network ref created for $p2pAddressId as one already exists")
    } else {
      // The winning ref has been published, so it is now safe to start its connection: any
      //  concurrent shutdown or consolidation can already observe and close it through the state.
      createdNetworkRef.get.foreach { networkRef =>
        logger.debug(s"Created network ref ${objId(networkRef)} for $p2pAddressId, starting it")
        networkRef.startConnection()
      }
      // A node ref replaces the endpoint-local refs of its endpoints. Closing a displaced ref does
      //  not stop its connect worker, so the manager is notified via `onEndpointRefsDisplaced`
      //  to stop the workers that no longer have an owning ref; otherwise they would keep
      //  retrying their connection.
      val remainingRefs =
        newState.p2pEndpointIdToNetworkRef.values ++ newState.bftNodeIdToNetworkRef.values
      val displaced = prevState.p2pEndpointIdToNetworkRef.view.filterNot { case (_, ref) =>
        remainingRefs.exists(_ eq ref)
      }.toSeq
      displaced.foreach { case (endpointId, displacedRef) =>
        logger.info(
          s"Closing network ref ${objId(displacedRef)} for $endpointId, displaced by the new ref for $p2pAddressId"
        )
        displacedRef.close()
      }
      if (displaced.nonEmpty) onEndpointRefsDisplaced(displaced.map(_._1))
      val trimmedPrevState = prevState.only(p2pAddressId)
      val trimmedNewState = newState.only(p2pAddressId)
      logger.info(
        s"Relevant P2P connection state before and after `addNetworkRefIfMissing($p2pAddressId)`: " +
          s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
      )
    }
  }

  /** Tears down the connection identified by `p2pAddressId` and returns:
    *
    *   - the sender that was associated with the underlying peer (if any), so the caller can
    *     complete it;
    *   - all endpoint IDs known to have been affected by the shutdown, i.e., the endpoints that
    *     were associated with the same peer (possibly more than one, since `consolidateNetworkRefs`
    *     may have several endpoints share a single sender/network ref), or just the requested
    *     endpoint ID if the endpoint had no association to a BFT node ID; the caller is responsible
    *     for notifying the disconnection of each of them, so as to keep the P2P network out
    *     module's `connectedP2PEndpointIds` in sync.
    *
    * When `expectedNetworkRefO` is supplied, teardown is conditional on that ref still owning the
    * address. The ownership check and cleanup are atomic, so a stopping actor cannot erase a
    * replacement ref without closing it. `clearEndpointAssociations` removes only the requested
    * endpoint's identity binding, and only when refs are also cleared. A node-addressed shutdown
    * never removes endpoint identity bindings.
    */
  def shutdownConnectionAndReturnPeerSender(
      p2pAddressId: P2PAddress.Id,
      clearNetworkRefAssociations: Boolean,
      closeNetworkRef: Boolean,
      clearEndpointAssociations: Boolean,
      expectedNetworkRefO: Option[P2PNetworkRef[BftOrderingMessage]] = None,
  )(implicit traceContext: TraceContext): (Option[PeerSender], Seq[P2PEndpoint.Id]) = {
    require(
      clearNetworkRefAssociations || !closeNetworkRef,
      "Cannot close network ref without clearing associations first",
    )

    val (prevState, newState, peerSenderO, networkRefO, affectedP2PEndpointIds) =
      AtomicUtil
        .updateAndGetComputed(stateRef) { state =>
          if (expectedNetworkRefO.forall(state.ownsNetworkRef(p2pAddressId, _)))
            state.shutdownConnectionAndReturnPeerSender(
              p2pAddressId,
              clearNetworkRefAssociations,
              closeNetworkRef,
              clearEndpointAssociations,
            )
          else
            state -> ResultWithLogs(
              (state, state, None, None, Seq.empty[P2PEndpoint.Id]),
              Level.DEBUG -> (() =>
                s"Not shutting down $p2pAddressId because its network ref no longer belongs to the closing actor"
              ),
            )
        }
        .logAndExtract(
          logger,
          prefix = s"Shutting down connection for $p2pAddressId: ",
        )

    networkRefO.foreach { networkRef =>
      if (closeNetworkRef) {
        logger.info(
          s"Closing network ref ${objId(networkRef)} for $p2pAddressId as part of connection shutdown (as requested)"
        )
        networkRef.close()
      }
    }

    val trimmedPrevState = prevState.only(p2pAddressId)
    val trimmedNewState = newState.only(p2pAddressId)
    logger.info(
      "Relevant P2P connection state before and after " +
        s"`shutdownConnectionAndReturnPeerSender($p2pAddressId, $clearNetworkRefAssociations, $closeNetworkRef)`: " +
        s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
    )

    peerSenderO -> affectedP2PEndpointIds
  }

  def shutdownAndCleanupActiveConnectionAndReturnEndpointIds(
      peerSender: PeerSender
  )(implicit traceContext: TraceContext): Seq[P2PEndpoint.Id] = {
    val (prevState, newState, networkRefs, endpointIds) =
      AtomicUtil
        .updateAndGetComputed(stateRef)(_.clearActiveConnectionState(peerSender))
        .logAndExtract(
          logger,
          prefix = s"Shutting down and cleaning up active connection of sender $peerSender: ",
        )
    networkRefs.foreach { networkRef =>
      logger.info(
        s"Closing network ref ${objId(networkRef)} for $peerSender as part of connection shutdown and cleanup"
      )
      networkRef.close()
    }
    val trimmedPrevState = prevState.only(peerSender)
    val trimmedNewState = newState.only(peerSender)
    logger.info(
      s"Relevant P2P connection state before and after `shutdownAndCleanupActiveConnection($peerSender)`: " +
        s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
    )
    endpointIds
  }

  def unassociateSenderAndReturnEndpointIds(
      peerSender: PeerSender
  )(implicit traceContext: TraceContext): Seq[P2PEndpoint.Id] = {
    val (prevState, newState, endpointIds) =
      AtomicUtil
        .updateAndGetComputed(stateRef)(_.unassociateSenderAndReturnEndpointIds(peerSender))
        .logAndExtract(logger, prefix = s"Unassociating sender $peerSender: ")
    if (endpointIds.nonEmpty) {
      val trimmedPrevState = prevState.only(peerSender)
      val trimmedNewState = newState.only(peerSender)
      logger.info(
        s"Relevant P2P connection state before and after `unassociateSenderAndReturnEndpointIds($peerSender)`: " +
          s"${BeforeAndAfter(trimmedPrevState, trimmedNewState)}"
      )
    } else {
      logger.debug(s"No association change for sender $peerSender: $endpointIds")
    }
    endpointIds
  }

  // Only used to simulate a restart
  def clear()(implicit traceContext: TraceContext): Unit = {
    val prevState = stateRef.getAndUpdate(_ => State())
    logger.info(s"P2P connection state before `clear`: $prevState")
  }
}

object P2PGrpcConnectionState extends PrettyPrintingCompanion[P2PGrpcConnectionState] {

  override protected val pretty: Pretty[P2PGrpcConnectionState] =
    prettyOfClass(
      param("thisNode", _.thisNode.doubleQuoted),
      param("state", _.stateRef.get()),
    )

  private final case class State(
      // Node IDs and senders are in a 1:1 relationship, so we use a bidirectional mapping.
      bftNodeIdToPeerSender: Map[BftNodeId, PeerSender] = Map.empty,
      peerSenderToBftNodeId: Map[PeerSender, BftNodeId] = Map.empty,

      // Multiple endpoints may be associated to the same BFT node ID.
      p2pEndpointIdToBftNodeId: Map[P2PEndpoint.Id, BftNodeId] = Map.empty,

      // Node IDs and network refs are kept in a 1:1 relationship, but we never look up by network ref,
      //  so a single map is sufficient.
      bftNodeIdToNetworkRef: Map[BftNodeId, P2PNetworkRef[BftOrderingMessage]] = Map.empty,

      // For outgoing connections, a network ref is initially associated to an endpoint ID
      //  but is later be associated to a BFT node ID when authentication completes, or
      //  if an outgoing connection turns out to be a duplicate of an existing one
      //  for the same BFT node ID.
      p2pEndpointIdToNetworkRef: Map[P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage]] = Map.empty,
  ) extends PrettyPrintingFromCompanion {

    override def prettyCompanion: PrettyPrintingCompanion[State] = State

    // Returns the new state with the endpoint associated to the node,
    //  the state transition with logs, potentially an error if the association is not allowed
    //  and the network refs to close, if any duplicates were replaced.
    @SuppressWarnings(Array("org.wartremover.warts.Var"))
    def associateP2PEndpointIdToBftNodeId(
        thisNode: BftNodeId,
        p2pEndpointId: P2PEndpoint.Id,
        bftNodeId: BftNodeId,
        rejectConflictingEndpointAssociations: Boolean,
    ): (
        State,
        ResultWithLogs[
          (
              State,
              State,
              P2PEndpointIdAssociationResult[Boolean],
              Iterable[(P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])],
          )
        ],
    ) = {
      var result: P2PEndpointIdAssociationResult[Boolean] = Right(false)
      var refsToClose: Iterable[(P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])] = Seq.empty
      var annotation = ""
      var logLevel = Level.DEBUG
      var updatedState =
        copy(p2pEndpointIdToBftNodeId =
          p2pEndpointIdToBftNodeId
            .updatedWith(p2pEndpointId) {
              // Check self-association before the conflict case below: a self-claim on an already
              //  bound endpoint would otherwise be reported as an identity conflict (and counted as
              //  equivocation) instead of triggering the self-connection handling, and with
              //  conflict checks disabled it would rebind the endpoint to this node.
              //  Any existing association is left untouched, i.e., the association is refused.
              case previousBftNodeIdO if bftNodeId === thisNode =>
                result = Left(
                  P2PConnectionState.Error
                    .CannotAssociateP2PEndpointIdsToSelf(p2pEndpointId, thisNode)
                )
                annotation =
                  s"Not associating $p2pEndpointId to this node ($thisNode): the endpoint resolves to this node" +
                    previousBftNodeIdO.fold("")(previousBftNodeId =>
                      s"; its existing association with $previousBftNodeId is thus stale " +
                        "and the connection is being shut down"
                    )
                logLevel = Level.WARN
                previousBftNodeIdO
              case Some(previousBftNodeId)
                  if rejectConflictingEndpointAssociations && previousBftNodeId =!= bftNodeId =>
                result = Left(
                  P2PConnectionState.Error.P2PEndpointIdAlreadyAssociated(
                    p2pEndpointId,
                    previousBftNodeId,
                    bftNodeId,
                  )
                )
                annotation =
                  s"Not associating $p2pEndpointId to $bftNodeId: it is already associated with $previousBftNodeId"
                logLevel = Level.INFO
                Some(previousBftNodeId)
              case Some(previousBftNodeId) =>
                if (previousBftNodeId === bftNodeId) {
                  annotation =
                    s"Endpoint $p2pEndpointId already associated with $previousBftNodeId, no change"
                } else {
                  annotation =
                    s"Endpoint $p2pEndpointId was previously associated with $previousBftNodeId, changing to $bftNodeId"
                  logLevel = Level.INFO
                  result = Right(true)
                }
                Some(bftNodeId)
              case _ =>
                annotation = s"Associated $p2pEndpointId -> $bftNodeId, no previous association"
                logLevel = Level.INFO
                result = Right(true)
                Some(bftNodeId)
            }
        )
      // Also consolidate when the binding was retained across a transport cleanup that removed the
      //  node's ref, so that the endpoint that just authenticated provides the node's ref.
      if (
        result.isRight && (result.getOrElse(false) || !bftNodeIdToNetworkRef.contains(bftNodeId))
      ) {
        val consolidateResult = updatedState.consolidateNetworkRefs(bftNodeId, p2pEndpointId)
        updatedState = consolidateResult._1
        refsToClose = consolidateResult._2
      }
      updatedState -> ResultWithLogs(
        (this, updatedState, result, refsToClose),
        logLevel -> (() => annotation),
      )
    }

    // Associates a sender to the node if one is missing, returning the new state, the state transition with logs
    //  and a boolean indicating whether an association was added.
    @SuppressWarnings(Array("org.wartremover.warts.Var"))
    def addSenderIfMissing(
        bftNodeId: BftNodeId,
        peerSender: PeerSender,
    ): (State, ResultWithLogs[(State, State, Option[PeerSender])]) = {
      var updatedState = this
      var annotation = ""
      val result =
        bftNodeIdToPeerSender
          .get(bftNodeId)
          .fold[Option[PeerSender]] {
            annotation = s"Associating $bftNodeId <-> $peerSender"
            updatedState = biAssociateBftNodeIdWithPeerSender(bftNodeId, peerSender)
            None
          } { existingPeerSender =>
            annotation =
              s"Not associating $bftNodeId <-> $peerSender because one for this node already exists"
            Some(existingPeerSender)
          }
      updatedState -> ResultWithLogs(
        (this, updatedState, result),
        Level.DEBUG -> (() => annotation),
      )
    }

    def ownsNetworkRef(
        p2pAddressId: P2PAddress.Id,
        networkRef: P2PNetworkRef[BftOrderingMessage],
    ): Boolean = {
      val currentNetworkRefO = p2pAddressId match {
        case Right(bftNodeId) => bftNodeIdToNetworkRef.get(bftNodeId)
        case Left(endpointId) =>
          p2pEndpointIdToBftNodeId
            .get(endpointId)
            .flatMap(bftNodeIdToNetworkRef.get)
            .orElse(p2pEndpointIdToNetworkRef.get(endpointId))
      }
      currentNetworkRefO.contains(networkRef)
    }

    // Shuts down the connection to the node,
    //  removing the sender and optionally the network ref associations if requested;
    //  returns the new state, the state transition with logs, the sender and the network ref
    //  to close (if any), and all endpoint IDs affected by the shutdown, i.e., all endpoints
    //  known to be associated to the same peer as the sender being torn down, or just the
    //  requested endpoint ID if there is no association to a BFT node ID.
    def shutdownConnectionAndReturnPeerSender(
        p2pAddressId: P2PAddress.Id,
        clearNetworkRefAssociations: Boolean,
        closeNetworkRef: Boolean,
        clearEndpointAssociations: Boolean,
    ): (
        State,
        ResultWithLogs[
          (
              State,
              State,
              Option[PeerSender],
              Option[P2PNetworkRef[BftOrderingMessage]],
              Seq[P2PEndpoint.Id],
          )
        ],
    ) =
      p2pAddressId match {
        case Right(bftNodeId) =>
          // Snapshot all endpoints associated to this node before unassociation, so that the
          //  caller can notify their disconnection: a single sender/network ref may back several
          //  endpoints via `consolidateNetworkRefs`, and all of them are effectively disconnected
          //  when the sender is torn down.
          val associatedEndpointIds =
            p2pEndpointIdToBftNodeId.collect {
              case (endpointId, nodeId) if nodeId === bftNodeId => endpointId
            }.toSeq
          // Remove the BFT node ID and its associated sender
          val unassociateR = unassociateAndReturnPeerSender(bftNodeId)
          val (prevState, newState, peerSenderO) = unassociateR.result
          val cleanupR =
            newState.cleanupNetworkRef(bftNodeId, clearNetworkRefAssociations, closeNetworkRef)
          val (cleanedState, networkRefO) = cleanupR.result
          cleanedState ->
            ResultWithLogs(
              (prevState, cleanedState, peerSenderO, networkRefO, associatedEndpointIds),
              ResultWithLogs.prefixLogsWith(
                s"Shutdown connection for $bftNodeId",
                ResultWithLogs.prefixLogsWith(
                  s"Unassociating peer sender from $bftNodeId: ",
                  unassociateR.logs,
                ) ++
                  ResultWithLogs.prefixLogsWith(
                    s"Cleaning up network ref for $bftNodeId: ",
                    cleanupR.logs,
                  ),
              )*
            )

        case Left(p2pEndpointId) =>
          p2pEndpointIdToBftNodeId
            .get(p2pEndpointId)
            .fold {
              // If no BFT node ID is associated, check if the endpoint ID is directly associated with a network ref
              p2pEndpointIdToNetworkRef
                .get(p2pEndpointId)
                .fold {
                  this ->
                    ResultWithLogs(
                      (
                        this,
                        this,
                        Option.empty[PeerSender],
                        Option.empty[P2PNetworkRef[BftOrderingMessage]],
                        Seq(p2pEndpointId),
                      ),
                      Level.DEBUG -> (() =>
                        s"No connection nor network ref found for $p2pEndpointId"
                      ),
                    )
                } { networkRef =>
                  if (clearNetworkRefAssociations) {
                    val updatedState =
                      copy(p2pEndpointIdToNetworkRef =
                        p2pEndpointIdToNetworkRef.removed(p2pEndpointId)
                      )
                    updatedState ->
                      ResultWithLogs(
                        (this, updatedState, None, Some(networkRef), Seq(p2pEndpointId)),
                        Level.DEBUG -> (() =>
                          s"Network ref ${objId(networkRef)} unassociated from $p2pEndpointId (as requested)"
                        ),
                      )
                  } else {
                    this ->
                      ResultWithLogs(
                        (this, this, None, Some(networkRef), Seq(p2pEndpointId)),
                        Level.DEBUG -> (() =>
                          s"Network ref ${objId(networkRef)} not unassociated from $p2pEndpointId (as requested)"
                        ),
                      )
                  }
                }
            } { bftNodeId =>
              // Tear down the shared transport and report every affected endpoint. The teardown
              //  keeps all pins (`clearEndpointAssociations = false`); only the explicitly
              //  requested endpoint's pin is removed below, and sibling endpoints keep theirs.
              val (cleanedState, ResultWithLogs((prevState, _, senderO, refO, endpoints), logs*)) =
                shutdownConnectionAndReturnPeerSender(
                  Right(bftNodeId),
                  clearNetworkRefAssociations,
                  closeNetworkRef,
                  clearEndpointAssociations = false,
                )
              // While the node has no live ref, a pinned endpoint dials through its own ref.
              val ownRefO =
                if (clearNetworkRefAssociations && refO.isEmpty)
                  cleanedState.p2pEndpointIdToNetworkRef.get(p2pEndpointId)
                else None
              val refCleanedState =
                ownRefO.fold(cleanedState)(_ =>
                  cleanedState.copy(p2pEndpointIdToNetworkRef =
                    cleanedState.p2pEndpointIdToNetworkRef.removed(p2pEndpointId)
                  )
                )
              val updatedState =
                if (clearNetworkRefAssociations && clearEndpointAssociations)
                  refCleanedState.copy(
                    p2pEndpointIdToBftNodeId =
                      refCleanedState.p2pEndpointIdToBftNodeId.removed(p2pEndpointId)
                  )
                else refCleanedState
              updatedState -> ResultWithLogs(
                (
                  prevState,
                  updatedState,
                  senderO,
                  refO.orElse(ownRefO.filter(_ => closeNetworkRef)),
                  endpoints,
                ),
                logs*
              )
            }
      }

    // Removes the sender associated with the node ID, returning the new state, the state transition with logs
    //  and any endpoints that are associated to the node.
    def unassociateSenderAndReturnEndpointIds(
        peerSender: PeerSender
    ): (State, ResultWithLogs[(State, State, Seq[P2PEndpoint.Id])]) =
      peerSenderToBftNodeId
        .get(peerSender)
        .fold {
          this -> ResultWithLogs(
            (this, this, Seq.empty[P2PEndpoint.Id]),
            Level.DEBUG -> (() =>
              s"Not removing peer sender $peerSender because it does not exist yet (or possibly removed as duplicate)"
            ),
          )
        } { bftNodeId =>
          val updatedState =
            copy(
              peerSenderToBftNodeId = peerSenderToBftNodeId.removed(peerSender),
              bftNodeIdToPeerSender = bftNodeIdToPeerSender.removed(bftNodeId),
            )
          updatedState -> ResultWithLogs(
            (
              this,
              updatedState,
              p2pEndpointIdToBftNodeId.collect {
                case (endpointId, nodeId) if nodeId === bftNodeId => endpointId
              }.toSeq,
            ),
            Level.DEBUG -> (() => s"Removed peer sender $bftNodeId <-> $peerSender"),
          )
        }

    // Associates a new network ref to the node ID if one does not exist already,
    //  returning the new state, the state transition and a boolean indicating
    //  whether a new network ref was associated. `getOrCreateNetworkRef` is only called when a new
    //  ref is actually needed.
    def addNetworkRefIfMissing(
        p2pAddressId: P2PAddress.Id,
        getOrCreateNetworkRef: () => P2PNetworkRef[BftOrderingMessage],
        requireLiveSender: Boolean,
    ): (State, (State, State, Boolean)) =
      p2pAddressId match {
        case Left(p2pEndpointId) =>
          // A retained identity binding is not a routing alias: only a live node ref covers the
          //  endpoint. Otherwise each endpoint dials through its own ref, so that a down endpoint
          //  cannot hide other reachable endpoints of the same peer. The refs are consolidated
          //  once one of the endpoints authenticates.
          p2pEndpointIdToBftNodeId
            .get(p2pEndpointId)
            .flatMap(bftNodeIdToNetworkRef.get)
            .orElse(p2pEndpointIdToNetworkRef.get(p2pEndpointId))
            .fold {
              val updatedState =
                copy(p2pEndpointIdToNetworkRef =
                  p2pEndpointIdToNetworkRef.updated(p2pEndpointId, getOrCreateNetworkRef())
                )
              updatedState -> (this, updatedState, true)
            } { _ =>
              this -> (this, this, false)
            }

        case Right(bftNodeId) =>
          // On PV36/37 an incoming connection authenticates without an endpoint, so its node ref
          //  has no address to dial. Installing it replaces the dialing refs of the node's pinned
          //  endpoints, which would leave nothing able to reconnect if that connection is gone.
          //  An `Authenticated` event can be handled after its connection has already
          //  disconnected, so, if requested, install the ref only while the node has a live
          //  sender. The check and the installation happen in the same atomic state update.
          if (requireLiveSender && !bftNodeIdToPeerSender.contains(bftNodeId))
            this -> (this, this, false)
          else
            addNetworkRefForBftNodeIdIfMissing(
              bftNodeId,
              getOrCreateNetworkRef,
            )
      }

    // Associates a new network ref to the BFT node ID if one does not exist already,
    //  returning the new state, the state transition and a boolean indicating
    //  whether a new network ref was associated.
    //
    // Consistently with `consolidateNetworkRefs`, also propagates the ref
    //  to the associated endpoints; this is necessary (and not already done
    //  by `consolidateNetworkRefs`) when a new network ref is created for
    //  a BFT node ID whose endpoints are already associated (e.g., on retry
    //  after cleanup), because `consolidateNetworkRefs` only runs when
    //  `associateP2PEndpointIdToBftNodeId` makes changes, which doesn't
    //  happen when the association already exists.
    private def addNetworkRefForBftNodeIdIfMissing(
        bftNodeId: BftNodeId,
        getOrCreateNetworkRef: () => P2PNetworkRef[BftOrderingMessage],
    ): (State, (State, State, Boolean)) =
      bftNodeIdToNetworkRef
        .get(bftNodeId)
        .fold {
          val networkRef = getOrCreateNetworkRef()
          val associatedEndpointIds =
            p2pEndpointIdToBftNodeId.filter(_._2 === bftNodeId).keys
          val updatedState =
            copy(
              bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.updated(bftNodeId, networkRef),
              p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef ++
                associatedEndpointIds.map(_ -> networkRef),
            )
          updatedState -> (
            this,
            updatedState,
            true,
          )
        } { _ =>
          this -> (this, this, false)
        }

    // Returns the new state with a single network ref for the node ID and all the endpoints known to be
    //  associated to it, and the network refs to close, if any duplicates were replaced.
    private def consolidateNetworkRefs(
        bftNodeId: BftNodeId,
        authenticatedEndpointId: P2PEndpoint.Id,
    ): (State, Iterable[(P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])]) = {
      val p2pEndpointIds =
        p2pEndpointIdToBftNodeId
          .collect {
            case (endpointId, nodeId) if nodeId === bftNodeId => endpointId
          }

      // Prioritize the network ref already associated to the node ID (potentially
      //  an incoming connection), if any.
      val maybeExistingNetworkRefAssociatedToNodeIdOrElseEndpoint =
        bftNodeIdToNetworkRef
          .get(bftNodeId)
          .orElse(
            // Prefer the ref of the endpoint that just authenticated over those of its siblings.
            (authenticatedEndpointId +: p2pEndpointIds.toSeq).view
              .flatMap(p2pEndpointIdToNetworkRef.get)
              .headOption
          )

      maybeExistingNetworkRefAssociatedToNodeIdOrElseEndpoint
        .map { selectedNetworkRef =>
          val newState =
            copy(bftNodeIdToNetworkRef =
              bftNodeIdToNetworkRef
                .updated(bftNodeId, selectedNetworkRef)
            ) // No-op if there was already a network ref associated to the node ID
          newState.updateEndpointsNetworkRef(p2pEndpointIds, selectedNetworkRef)
        }
        .getOrElse(this -> Seq.empty)
    }

    // Returns the new state with a network ref associated to the endpoints
    //  and the network refs to close, if any duplicates were replaced.
    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    private def updateEndpointsNetworkRef(
        p2pEndpointIds: Iterable[P2PEndpoint.Id],
        selectedNetworkRef: P2PNetworkRef[BftOrderingMessage],
    ): (State, Iterable[(P2PEndpoint.Id, P2PNetworkRef[BftOrderingMessage])]) = {
      val updatedState =
        copy(p2pEndpointIdToNetworkRef =
          p2pEndpointIdToNetworkRef ++
            p2pEndpointIds.map { p2pEndpointId =>
              p2pEndpointId -> selectedNetworkRef
            }
        )

      val previousAssociatedRefs =
        p2pEndpointIds.flatMap(p2pEndpointId =>
          p2pEndpointIdToNetworkRef.get(p2pEndpointId).map { networkRef =>
            p2pEndpointId -> networkRef
          }
        )

      updatedState ->
        // Duplicated refs to close
        (for ((p2pEndpointId, networkRef) <- previousAssociatedRefs) yield {
          Option.when(
            networkRef ne selectedNetworkRef
          )(p2pEndpointId -> networkRef)
        }).flatten
    }

    // Returns the new state with a sender associated to the node and vice versa.
    private def biAssociateBftNodeIdWithPeerSender(
        bftNodeId: BftNodeId,
        peerSender: PeerSender,
    ): State =
      copy(
        bftNodeIdToPeerSender = bftNodeIdToPeerSender.updated(bftNodeId, peerSender),
        peerSenderToBftNodeId = peerSenderToBftNodeId.updated(peerSender, bftNodeId),
      )

    // Removes the association of a sender to the node, returning the state transition with logs
    //  and the sender that was associated, if any.
    private def unassociateAndReturnPeerSender(
        bftNodeId: BftNodeId
    ): ResultWithLogs[(State, State, Option[PeerSender])] =
      bftNodeIdToPeerSender
        .get(bftNodeId)
        .fold {
          ResultWithLogs(
            (
              this,
              this,
              Option.empty[PeerSender],
            ),
            Level.DEBUG -> (() =>
              s"Not removing connection state for $bftNodeId " +
                s"because it does not exist yet (or possibly removed as duplicate)"
            ),
          )
        } { peerSender =>
          val updatedState =
            copy(
              bftNodeIdToPeerSender = bftNodeIdToPeerSender.removed(bftNodeId),
              peerSenderToBftNodeId = peerSenderToBftNodeId.removed(peerSender),
            )
          ResultWithLogs(
            (this, updatedState, Some(peerSender)),
            Level.DEBUG -> (() => s"Removed  peer sender $bftNodeId <-> $peerSender"),
          )
        }

    // Clear the active incoming transport while retaining its endpoint identity bindings.
    def clearActiveConnectionState(
        peerSender: PeerSender
    ): (
        State,
        ResultWithLogs[
          (State, State, Seq[P2PNetworkRef[BftOrderingMessage]], Seq[P2PEndpoint.Id])
        ],
    ) =
      peerSenderToBftNodeId
        .get(peerSender)
        .fold {
          this -> ResultWithLogs(
            (
              this,
              this,
              Seq.empty[P2PNetworkRef[BftOrderingMessage]],
              Seq.empty[P2PEndpoint.Id],
            ),
            Level.DEBUG -> (() =>
              s"Not removing connection state for $peerSender because it does not exist yet " +
                "(or possibly removed as duplicate)"
            ),
          )
        } { bftNodeId =>
          val ResultWithLogs((updatedState1, networkRefO), logs1*) =
            cleanupNetworkRef(bftNodeId, clearNetworkRefAssociations = true, closeNetworkRef = true)
          val (updatedState2, ResultWithLogs((_, _, endpointIds), logs2*)) =
            updatedState1.unassociateSenderAndReturnEndpointIds(peerSender)
          // Endpoint-local refs of the node's pinned endpoints may be idle (their attempt was
          //  cancelled in favor of this sender) and would otherwise leave no node route and no
          //  redial: remove and close them, so the disconnection re-arms a fresh ref.
          val endpointLocalRefs =
            updatedState2.p2pEndpointIdToNetworkRef.view
              .filterKeys(endpointIds.contains)
              .toSeq
          val updatedState3 =
            updatedState2.copy(p2pEndpointIdToNetworkRef =
              updatedState2.p2pEndpointIdToNetworkRef.removedAll(endpointLocalRefs.map(_._1))
            )
          val refsToClose =
            networkRefO.toList ++ endpointLocalRefs.map(_._2)
          updatedState3 -> ResultWithLogs(
            (this, updatedState3, refsToClose, endpointIds),
            (logs1 ++ logs2 :+ Level.DEBUG -> (() =>
              s"Removed connection state for $peerSender <-> $bftNodeId " +
                s"while retaining endpoint identity bindings for $endpointIds"
            ))*
          )
        }

    // Removes the association of a network to the node and its endpoints, returning the new state with logs
    //  and the network ref that was associated, if any.
    private def cleanupNetworkRef(
        bftNodeId: BftNodeId,
        clearNetworkRefAssociations: Boolean,
        closeNetworkRef: Boolean,
    ): ResultWithLogs[(State, Option[P2PNetworkRef[BftOrderingMessage]])] =
      if (clearNetworkRefAssociations) {
        // Remove the BFT node ID from the network ref associations
        bftNodeIdToNetworkRef
          .get(bftNodeId)
          .fold {
            ResultWithLogs(
              (this, Option.empty[P2PNetworkRef[BftOrderingMessage]]),
              Level.DEBUG -> (() => s"No network ref found for $bftNodeId"),
            )
          } { networkRef =>
            val updatedState =
              copy(
                bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.removed(bftNodeId),
                p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter {
                  case (p2pEndpointId, _)
                      if p2pEndpointIdToBftNodeId.get(p2pEndpointId).contains(bftNodeId) =>
                    false
                  case _ => true
                },
              )
            ResultWithLogs(
              (updatedState, Option.when(closeNetworkRef)(networkRef)),
              Level.DEBUG -> (() =>
                s"Removed network ref ${objId(networkRef)} for $bftNodeId and cleaned up its associations"
              ),
            )
          }
      } else {
        ResultWithLogs(
          (this, None),
          Level.DEBUG -> (() => s"Not removing network ref for $bftNodeId (as requested)"),
        )
      }

    def only(p2pEndpointId: P2PEndpoint.Id, bftNodeId: BftNodeId): State =
      copy(
        bftNodeIdToPeerSender = bftNodeIdToPeerSender.filter { case (nodeId, _) =>
          nodeId === bftNodeId
        },
        peerSenderToBftNodeId = peerSenderToBftNodeId.filter { case (_, nodeId) =>
          nodeId === bftNodeId
        },
        p2pEndpointIdToBftNodeId = p2pEndpointIdToBftNodeId.filter { case (endpointId, nodeId) =>
          endpointId === p2pEndpointId || nodeId === bftNodeId
        },
        bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.filter { case (nodeId, _) =>
          nodeId === bftNodeId
        },
        p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter { case (endpointId, _) =>
          endpointId === p2pEndpointId
        },
      )

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def only(bftNodeId: BftNodeId, peerSender: PeerSender): State =
      copy(
        bftNodeIdToPeerSender = bftNodeIdToPeerSender.filter { case (nodeId, sender) =>
          nodeId === bftNodeId || (sender eq peerSender)
        },
        peerSenderToBftNodeId = peerSenderToBftNodeId.filter { case (sender, nodeId) =>
          nodeId === bftNodeId || (sender eq peerSender)
        },
        p2pEndpointIdToBftNodeId = p2pEndpointIdToBftNodeId.filter { case (_, nodeId) =>
          nodeId === bftNodeId
        },
        bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.filter { case (nodeId, _) =>
          nodeId === bftNodeId
        },
        p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter { case (endpointId, _) =>
          p2pEndpointIdToBftNodeId.get(endpointId).contains(bftNodeId)
        },
      )

    def only(p2pAddressId: P2PAddress.Id): State =
      p2pAddressId match {
        case Left(p2pEndpointId) =>
          copy(
            bftNodeIdToPeerSender = bftNodeIdToPeerSender.filter { case (nodeId, _) =>
              p2pEndpointIdToBftNodeId.get(p2pEndpointId).contains(nodeId)
            },
            peerSenderToBftNodeId = peerSenderToBftNodeId.filter { case (_, nodeId) =>
              p2pEndpointIdToBftNodeId.get(p2pEndpointId).contains(nodeId)
            },
            p2pEndpointIdToBftNodeId = p2pEndpointIdToBftNodeId.filter { case (endpointId, _) =>
              endpointId === p2pEndpointId
            },
            bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.filter { case (nodeId, _) =>
              p2pEndpointIdToBftNodeId.get(p2pEndpointId).contains(nodeId)
            },
            p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter { case (endpointId, _) =>
              endpointId === p2pEndpointId
            },
          )
        case Right(bftNodeId) =>
          copy(
            bftNodeIdToPeerSender = bftNodeIdToPeerSender.filter { case (nodeId, _) =>
              nodeId === bftNodeId
            },
            peerSenderToBftNodeId = peerSenderToBftNodeId.filter { case (_, nodeId) =>
              nodeId === bftNodeId
            },
            p2pEndpointIdToBftNodeId = p2pEndpointIdToBftNodeId.filter { case (_, nodeId) =>
              nodeId === bftNodeId
            },
            bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.filter { case (nodeId, _) =>
              nodeId === bftNodeId
            },
            p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter { case (endpointId, _) =>
              p2pEndpointIdToBftNodeId.get(endpointId).contains(bftNodeId)
            },
          )
      }

    @SuppressWarnings(Array("org.wartremover.warts.Equals"))
    def only(peerSender: PeerSender): State =
      copy(
        bftNodeIdToPeerSender = bftNodeIdToPeerSender.filter { case (_, sender) =>
          sender eq peerSender
        },
        peerSenderToBftNodeId = peerSenderToBftNodeId.filter { case (sender, _) =>
          sender eq peerSender
        },
        p2pEndpointIdToBftNodeId = p2pEndpointIdToBftNodeId.filter { case (_, nodeId) =>
          peerSenderToBftNodeId.get(peerSender).contains(nodeId)
        },
        bftNodeIdToNetworkRef = bftNodeIdToNetworkRef.filter { case (nodeId, _) =>
          peerSenderToBftNodeId.get(peerSender).contains(nodeId)
        },
        p2pEndpointIdToNetworkRef = p2pEndpointIdToNetworkRef.filter { case (endpointId, _) =>
          peerSenderToBftNodeId.get(peerSender).exists { nodeId =>
            p2pEndpointIdToBftNodeId.get(endpointId).contains(nodeId)
          }
        },
      )
  }

  private object State extends PrettyPrintingCompanion[State] {

    override protected val pretty: Pretty[State] =
      prettyOfClass(
        param(
          "bftNodeIdToPeerSender",
          _.bftNodeIdToPeerSender.map { case (bftNodeId, sender) =>
            bftNodeId.doubleQuoted -> sender.toString.unquoted
          },
        ),
        param(
          "peerSenderToBftNodeId",
          _.peerSenderToBftNodeId.map { case (sender, bftNodeId) =>
            sender.toString.unquoted -> bftNodeId.doubleQuoted
          },
        ),
        param(
          "p2pEndpointIdToBftNodeId",
          _.p2pEndpointIdToBftNodeId.map { case (p2pEndpointId, bftNodeId) =>
            p2pEndpointId -> bftNodeId.doubleQuoted
          },
        ),
        param(
          "bftNodeIdToNetworkRef",
          _.bftNodeIdToNetworkRef.map { case (bftNodeId, networkRef) =>
            bftNodeId.doubleQuoted -> networkRef.toString.unquoted
          },
        ),
        param(
          "p2pEndpointIdToNetworkRef",
          _.p2pEndpointIdToNetworkRef.map { case (endpointId, networkRef) =>
            endpointId -> networkRef.toString.unquoted
          },
        ),
      )
  }
}
