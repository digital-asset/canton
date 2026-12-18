// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.participant.health.admin

import com.digitalasset.canton.admin.participant.v30 as participantV30
import com.digitalasset.canton.admin.participant.v30.ConnectedSynchronizer
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.health.ComponentStatus
import com.digitalasset.canton.health.admin.data.NodeStatus.{
  multiline,
  portsString,
  protocolVersionsString,
}
import com.digitalasset.canton.health.admin.data.{NodeStatus, TopologyQueueStatus}
import com.digitalasset.canton.logging.pretty.{Pretty, PrettyPrintingCompanion}
import com.digitalasset.canton.participant.sync.ConnectedSynchronizer.SubmissionReady
import com.digitalasset.canton.topology.{
  ParticipantId,
  PhysicalSynchronizerId,
  Synchronizer,
  UniqueIdentifier,
}
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}

import java.time.Duration
import scala.collection.immutable

final case class ParticipantStatus(
    uid: UniqueIdentifier,
    uptime: Duration,
    ports: Map[String, Port],
    connectedSynchronizers: Map[PhysicalSynchronizerId, SubmissionReady],
    active: Boolean,
    topologyQueue: TopologyQueueStatus,
    components: Seq[ComponentStatus],
    version: ReleaseVersion,
    supportedProtocolVersions: Seq[ProtocolVersion],
) extends NodeStatus.Status {
  val id: ParticipantId = ParticipantId(uid)

  private def connectedHealthySynchronizers: immutable.Iterable[PhysicalSynchronizerId] =
    connectedSynchronizers.collect {
      case (synchronizerId, submissionReady) if submissionReady.unwrap => synchronizerId
    }

  private def connectedUnhealthySynchronizers: immutable.Iterable[PhysicalSynchronizerId] =
    connectedSynchronizers.collect {
      case (synchronizerId, submissionReady) if !submissionReady.unwrap => synchronizerId
    }

  override def prettyCompanion: PrettyPrintingCompanion[ParticipantStatus] = ParticipantStatus

  /** Restricts the status to the given synchronizer: node-level components (without a synchronizer
    * label) are kept, while connected synchronizers and synchronizer-labeled components are kept
    * only if they match `synchronizer`. A physical synchronizer id matches exactly; a logical
    * synchronizer id matches all its physical instances.
    */
  def filterBySynchronizer(synchronizer: Synchronizer): ParticipantStatus = {
    val matchingSynchronizers = connectedSynchronizers.filter { case (psid, _) =>
      synchronizer.isCompatibleWith(psid)
    }

    // component labels carry the full psid
    val matchingLabels = matchingSynchronizers.keySet.map(_.toProtoPrimitive)

    copy(
      connectedSynchronizers = matchingSynchronizers,
      components = components.filter(
        _.labels.get(ComponentStatus.SynchronizerLabelKey).forall(matchingLabels)
      ),
    )
  }

  def toParticipantStatusProto
      : participantV30.ParticipantStatusResponse.ParticipantStatusResponseStatus = {

    val synchronizers = connectedSynchronizers.map { case (synchronizerId, isHealthy) =>
      val health =
        if (isHealthy.unwrap) participantV30.ConnectedSynchronizer.Health.HEALTH_HEALTHY
        else participantV30.ConnectedSynchronizer.Health.HEALTH_UNHEALTHY

      ConnectedSynchronizer(
        physicalSynchronizerId = synchronizerId.toProtoPrimitive,
        health = health,
      )
    }.toList

    participantV30.ParticipantStatusResponse.ParticipantStatusResponseStatus(
      commonStatus = Some(toProtoV30),
      connectedSynchronizers = synchronizers,
      active = active,
      supportedProtocolVersions = supportedProtocolVersions.map(_.toProtoPrimitive),
    )
  }
}

object ParticipantStatus extends PrettyPrintingCompanion[ParticipantStatus] {
  override protected val pretty: Pretty[ParticipantStatus] =
    prettyOfString(status =>
      (Seq(
        s"Participant id: ${status.id.toProtoPrimitive}",
        show"Uptime: ${status.uptime}",
        s"Ports: ${portsString(status.ports)}",
        s"Connected synchronizers: ${multiline(status.connectedHealthySynchronizers.map(_.toString))}",
        s"Unhealthy synchronizers: ${multiline(status.connectedUnhealthySynchronizers.map(_.toString))}",
        s"Active: ${status.active}",
        s"Components: ${multiline(ComponentStatus.renderGrouped(status.components))}",
        s"Version: ${status.version.fullVersion}",
      ) ++ protocolVersionsString(status.supportedProtocolVersions))
        .mkString(System.lineSeparator())
    )
}
