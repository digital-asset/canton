// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.synchronizer.mediator.admin.data

import cats.syntax.option.*
import com.digitalasset.canton.admin.mediator.v30 as mediatorV30
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.health.ComponentStatus
import com.digitalasset.canton.health.admin.data.NodeStatus.{multiline, portsString}
import com.digitalasset.canton.health.admin.data.{NodeStatus, TopologyQueueStatus}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.topology.{PhysicalSynchronizerId, UniqueIdentifier}
import com.digitalasset.canton.version.ReleaseVersion

import java.time.Duration

final case class MediatorNodeStatus(
    uid: UniqueIdentifier,
    psid: PhysicalSynchronizerId,
    uptime: Duration,
    ports: Map[String, Port],
    active: Boolean,
    topologyQueue: TopologyQueueStatus,
    components: Seq[ComponentStatus],
    version: ReleaseVersion,
) extends NodeStatus.Status {
  override def prettyCompanion: PrettyPrintingCompanion[MediatorNodeStatus] = MediatorNodeStatus

  def toMediatorStatusProto: mediatorV30.MediatorStatusResponse.MediatorStatusResponseStatus =
    mediatorV30.MediatorStatusResponse.MediatorStatusResponseStatus(
      commonStatus = toProtoV30.some,
      physicalSynchronizerId = psid.toProtoPrimitive,
      protocolVersion = psid.protocolVersion.toProtoPrimitive,
    )
}

object MediatorNodeStatus extends PrettyPrintingCompanion[MediatorNodeStatus] {
  override protected val pretty: Pretty[MediatorNodeStatus] =
    prettyOfString(status =>
      Seq(
        s"Node uid: ${status.uid.toProtoPrimitive}",
        s"Synchronizer id: ${status.psid.toProtoPrimitive}",
        show"Uptime: ${status.uptime}",
        s"Ports: ${portsString(status.ports)}",
        s"Active: ${status.active}",
        s"Components: ${multiline(status.components.map(_.toString))}",
        s"Version: ${status.version.fullVersion}",
        s"Protocol version: ${status.psid.protocolVersion}",
      ).mkString(System.lineSeparator())
    )
}
