// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.admin.api.client.data.NodeStatus.*
import com.digitalasset.canton.admin.mediator.v30 as mediatorV30
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, UniqueIdentifier}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}

import java.time.Duration

final case class MediatorStatus(
    uid: UniqueIdentifier,
    synchronizerId: PhysicalSynchronizerId,
    uptime: Duration,
    ports: Map[String, Port],
    active: Boolean,
    topologyQueue: TopologyQueueStatus,
    components: Seq[ComponentStatus],
    version: ReleaseVersion,
    protocolVersion: ProtocolVersion,
) extends NodeStatus.Status {

  override def prettyCompanion: PrettyPrintingCompanion[MediatorStatus] = MediatorStatus
}

object MediatorStatus extends PrettyPrintingCompanion[MediatorStatus] {
  override protected val pretty: Pretty[MediatorStatus] =
    prettyOfString(status =>
      Seq(
        s"Node uid: ${status.uid.toProtoPrimitive}",
        s"Synchronizer id: ${status.synchronizerId.toProtoPrimitive}",
        show"Uptime: ${status.uptime}",
        s"Ports: ${portsString(status.ports)}",
        s"Active: ${status.active}",
        s"Components: ${multiline(status.components.map(_.toString))}",
        s"Version: ${status.version}",
        s"Protocol version: ${status.protocolVersion}",
      ).mkString(System.lineSeparator())
    )

  def fromProtoV30(
      proto: mediatorV30.MediatorStatusResponse
  ): ParsingResult[NodeStatus[MediatorStatus]] =
    proto.kind match {
      case mediatorV30.MediatorStatusResponse.Kind.Empty =>
        Left(ProtoDeserializationError.FieldNotSet("MediatorStatusResponse.Kind"))

      case mediatorV30.MediatorStatusResponse.Kind.Status(mediatorStatusP) =>
        for {
          statusP <- ProtoConverter.required(
            "MediatorStatusResponse.common_status",
            mediatorStatusP.commonStatus,
          )
          status <- SimpleStatus.fromProtoV30(statusP)
          synchronizerId <- PhysicalSynchronizerId.fromProtoPrimitive(
            mediatorStatusP.physicalSynchronizerId,
            "MediatorStatusResponse.physical_synchronizer_id",
          )
          protocolVersion <- ProtocolVersion.fromProtoPrimitive(
            mediatorStatusP.protocolVersion,
            allowDeleted = true,
          )
        } yield NodeStatus.Success(
          MediatorStatus(
            uid = status.uid,
            synchronizerId = synchronizerId,
            uptime = status.uptime,
            ports = status.ports,
            active = status.active,
            topologyQueue = status.topologyQueue,
            components = status.components,
            version = status.version,
            protocolVersion = protocolVersion,
          )
        )

      case mediatorV30.MediatorStatusResponse.Kind.NotInitialized(notInitialized) =>
        // Be lenient on the version: older nodes don't populate it, and we don't want to fail the
        // whole status response over an unparseable version string.
        val version = ReleaseVersion
          .fromProtoPrimitive(notInitialized.version, "NotInitialized.version")
          .toOption
        WaitingForExternalInput
          .fromProtoV30(notInitialized.waitingForExternalInput)
          .map(NodeStatus.NotInitialized(notInitialized.active, _, version))
    }
}
