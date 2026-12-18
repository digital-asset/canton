// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules

import com.digitalasset.canton.config.RequireTypes.PositiveInt
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.admin.SequencerBftAdminData.PeerNetworkStatus
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.bindings.p2p.grpc.P2PGrpcNetworking.P2PEndpoint
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.BftOrderingIdentifiers.{
  BftNodeId,
  WorkflowId,
}
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.SignedMessage
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.data.topology.Membership
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.modules.dependencies.P2PNetworkOutModuleDependencies
import com.digitalasset.canton.synchronizer.sequencer.block.bftordering.framework.{
  Env,
  Module,
  P2PConnectionSetupId,
  P2PNetworkManager,
}
import com.digitalasset.canton.synchronizer.sequencing.sequencer.bftordering.v30

object P2PNetworkOut {

  sealed trait Message extends Product

  case object Start extends Message

  sealed trait Internal extends Message
  object Internal {
    final case class EndpointAdded(p2pEndpoint: P2PEndpoint) extends Internal
    final case class EndpointRemoved(p2pEndpointId: P2PEndpoint.Id) extends Internal
  }

  sealed trait Network extends Message
  object Network {
    final case class SelfConnection(
        p2pEndpointId: P2PEndpoint.Id,
        generation: Option[java.util.UUID],
    ) extends Network
    final case class Connected(
        setupId: P2PConnectionSetupId,
        maybeP2pEndpointId: Option[P2PEndpoint.Id],
    ) extends Network
    final case class Disconnected(
        setupId: P2PConnectionSetupId,
        p2pEndpointId: P2PEndpoint.Id,
    ) extends Network
    final case class NodeDisconnected(setupId: P2PConnectionSetupId) extends Network
    final case class Authenticated(bftNodeId: BftNodeId, maybeP2PEndpoint: Option[P2PEndpoint])
        extends Network
    final case class TopologyUpdate(membership: Membership) extends Network
  }

  sealed trait Admin extends Message
  object Admin {
    final case class AddEndpoint(
        p2pEndpoint: P2PEndpoint,
        callback: Boolean => Unit,
    ) extends Admin
    final case class RemoveEndpoint(
        p2pEndpointId: P2PEndpoint.Id,
        callback: Boolean => Unit,
    ) extends Admin
    final case class ListConfiguredEndpoints(
        callback: Seq[(P2PEndpoint, Option[BftNodeId])] => Unit
    ) extends Admin
    final case class GetStatus(
        callback: PeerNetworkStatus => Unit,
        p2pEndpointIds: Option[Iterable[P2PEndpoint.Id]] = None,
    ) extends Admin
  }

  sealed trait BftOrderingNetworkMessage {
    def toProtoV30: v30.BftOrderingMessageBody
  }

  object BftOrderingNetworkMessage {
    final case class AvailabilityMessage(
        signedMessage: SignedMessage[Availability.RemoteProtocolMessage]
    ) extends BftOrderingNetworkMessage {
      override def toProtoV30: v30.BftOrderingMessageBody = v30.BftOrderingMessageBody(
        v30.BftOrderingMessageBody.Message.AvailabilityMessage(signedMessage.toProtoV30)
      )
    }

    final case class ConsensusMessage(
        signedMessage: SignedMessage[ConsensusSegment.ConsensusMessage.PbftNetworkMessage]
    ) extends BftOrderingNetworkMessage {
      override def toProtoV30: v30.BftOrderingMessageBody = v30.BftOrderingMessageBody(
        v30.BftOrderingMessageBody.Message.ConsensusMessage(signedMessage.toProtoV30)
      )
    }

    final case class RetransmissionMessage(
        message: Consensus.RetransmissionsMessage.RetransmissionsNetworkMessage
    ) extends BftOrderingNetworkMessage {
      override def toProtoV30: v30.BftOrderingMessageBody = v30.BftOrderingMessageBody(
        v30.BftOrderingMessageBody.Message.RetransmissionMessage(message.toProtoV30)
      )
    }

    final case class StateTransferMessage(
        signedMessage: SignedMessage[Consensus.StateTransferMessage.StateTransferNetworkMessage]
    ) extends BftOrderingNetworkMessage {
      override def toProtoV30: v30.BftOrderingMessageBody = v30.BftOrderingMessageBody(
        v30.BftOrderingMessageBody.Message.StateTransferMessage(signedMessage.toProtoV30)
      )
    }

    final case object Empty extends BftOrderingNetworkMessage {
      override def toProtoV30: v30.BftOrderingMessageBody =
        v30.BftOrderingMessageBody(v30.BftOrderingMessageBody.Message.Empty)
    }
  }

  final case class Multicast(
      message: BftOrderingNetworkMessage,
      destinationBftNodeIds: Set[BftNodeId],
  ) extends Message

  def send(
      message: BftOrderingNetworkMessage,
      destinationBftNodeId: BftNodeId,
  ): Multicast =
    Multicast(message, Set(destinationBftNodeId))

  final case class SendToRandomAuthenticated(
      message: BftOrderingNetworkMessage,
      firstChoiceRecipientsPool: Seq[BftNodeId],
      secondChoiceRecipientsPool: Option[Seq[BftNodeId]],
      workflowId: Option[WorkflowId] = None,
      nodesThatFailed: Seq[BftNodeId] = Seq.empty,
      onRecipientsDecision: Option[Seq[BftNodeId] => Unit] = None,
      howManyRecipients: PositiveInt = PositiveInt.one,
  ) extends Message

  final case class EndWorkflow(workflowId: WorkflowId) extends Message
}

trait P2PNetworkOut[
    E <: Env[E],
    P2PNetworkManagerT <: P2PNetworkManager[E, v30.BftOrderingMessage],
] extends Module[E, P2PNetworkOut.Message] {
  val dependencies: P2PNetworkOutModuleDependencies[E, P2PNetworkManagerT]
}
