// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError
import com.digitalasset.canton.admin.api.client.data.NodeStatus.*
import com.digitalasset.canton.admin.sequencer.v30 as sequencerV30
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyInstances,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.{
  MediatorId,
  ParticipantId,
  PhysicalSynchronizerId,
  UniqueIdentifier,
}
import com.digitalasset.canton.util.ShowUtil
import com.digitalasset.canton.version.{ProtocolVersion, ReleaseVersion}

import java.time.Duration

final case class SequencerStatus(
    uid: UniqueIdentifier,
    synchronizerId: PhysicalSynchronizerId,
    uptime: Duration,
    ports: Map[String, Port],
    connectedParticipants: Seq[ParticipantId],
    connectedMediators: Seq[MediatorId],
    sequencer: SequencerHealthStatus,
    topologyQueue: TopologyQueueStatus,
    admin: SequencerAdminStatus,
    components: Seq[ComponentStatus],
    version: ReleaseVersion,
    protocolVersion: ProtocolVersion,
) extends NodeStatus.Status {

  override def active: Boolean = sequencer.isActive

  override def prettyCompanion: PrettyPrintingCompanion[SequencerStatus] = SequencerStatus
}

object SequencerStatus extends PrettyPrintingCompanion[SequencerStatus] {
  override protected val pretty: Pretty[SequencerStatus] =
    prettyOfString(status =>
      Seq(
        s"Sequencer id: ${status.uid.toProtoPrimitive}",
        s"Synchronizer id: ${status.synchronizerId.toProtoPrimitive}",
        show"Uptime: ${status.uptime}",
        s"Ports: ${portsString(status.ports)}",
        s"Connected participants: ${multiline(status.connectedParticipants.map(_.toString))}",
        s"Connected mediators: ${multiline(status.connectedMediators.map(_.toString))}",
        show"Sequencer: ${status.sequencer}",
        s"details-extra: ${status.sequencer.details}",
        s"Components: ${multiline(status.components.map(_.toString))}",
        s"Accepts admin changes: ${status.admin.acceptsAdminChanges}",
        s"Version: ${status.version}",
        s"Protocol version: ${status.protocolVersion}",
      ).mkString(System.lineSeparator())
    )

  private def fromProtoV30(
      proto: sequencerV30.SequencerStatusResponse.ConnectedMediator
  ): ParsingResult[MediatorId] =
    UniqueIdentifier
      .fromProtoPrimitive(proto.uid, "uid")
      .map(MediatorId(_))

  private def fromProtoV30(
      proto: sequencerV30.SequencerStatusResponse.ConnectedParticipant
  ): ParsingResult[ParticipantId] =
    UniqueIdentifier
      .fromProtoPrimitive(proto.uid, "uid")
      .map(ParticipantId(_))

  def fromProtoV30(
      proto: sequencerV30.SequencerStatusResponse
  ): ParsingResult[NodeStatus[SequencerStatus]] =
    proto.kind match {
      case sequencerV30.SequencerStatusResponse.Kind.Empty =>
        Left(ProtoDeserializationError.FieldNotSet("SequencerStatusResponse.Kind"))
      case sequencerV30.SequencerStatusResponse.Kind.Status(sequencerStatusP) =>
        for {
          statusP <- ProtoConverter.required(
            "SequencerStatusResponse.common_status",
            sequencerStatusP.commonStatus,
          )
          status <- SimpleStatus.fromProtoV30(statusP)

          participants <- sequencerStatusP.connectedParticipants.traverse(fromProtoV30)
          mediators <- sequencerStatusP.connectedMediators.traverse(fromProtoV30)

          sequencer <- ProtoConverter.parseRequired(
            SequencerHealthStatus.fromProtoV30,
            "SequencerStatusResponse.SequencerHealthStatus.sequencer",
            sequencerStatusP.sequencer,
          )
          synchronizerId <- PhysicalSynchronizerId.fromProtoPrimitive(
            sequencerStatusP.physicalSynchronizerId,
            "SequencerStatusResponse.physical_synchronizer_id",
          )
          adminP <- ProtoConverter.required("admin", sequencerStatusP.admin)
          admin <- SequencerAdminStatus.fromProtoV30(adminP)
          protocolVersion <- ProtocolVersion.fromProtoPrimitive(
            sequencerStatusP.protocolVersion,
            allowDeleted = true,
          )
        } yield NodeStatus.Success(
          SequencerStatus(
            uid = status.uid,
            uptime = status.uptime,
            ports = status.ports,
            connectedParticipants = participants,
            connectedMediators = mediators,
            topologyQueue = status.topologyQueue,
            components = status.components,
            version = status.version,
            protocolVersion = protocolVersion,
            synchronizerId = synchronizerId,
            sequencer = sequencer,
            admin = admin,
          )
        )

      case sequencerV30.SequencerStatusResponse.Kind.NotInitialized(notInitialized) =>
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

/** Health status of the sequencer component itself.
  * @param isActive
  *   implementation specific flag indicating whether the sequencer is active
  */
final case class SequencerHealthStatus(isActive: Boolean, details: Option[String] = None)
    extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SequencerHealthStatus] =
    SequencerHealthStatus
}

object SequencerHealthStatus extends PrettyPrintingCompanion[SequencerHealthStatus] with ShowUtil {
  def fromProtoV30(
      statusP: sequencerV30.SequencerHealthStatus
  ): ParsingResult[SequencerHealthStatus] =
    Right(SequencerHealthStatus(statusP.active, statusP.details))

  implicit val implicitPrettyString: Pretty[String] = PrettyInstances.prettyString
  override protected val pretty: Pretty[SequencerHealthStatus] =
    prettyOfClass[SequencerHealthStatus](
      param("active", _.isActive),
      paramIfDefined("details", _.details.map(_.unquoted)),
    )
}

/** Admin status of the sequencer node.
  * @param acceptsAdminChanges
  *   indicates whether the sequencer node accepts administration commands
  */
final case class SequencerAdminStatus(acceptsAdminChanges: Boolean)
    extends PrettyPrintingFromCompanion {
  override def prettyCompanion: PrettyPrintingCompanion[SequencerAdminStatus] =
    SequencerAdminStatus
}

object SequencerAdminStatus extends PrettyPrintingCompanion[SequencerAdminStatus] with ShowUtil {
  def fromProtoV30(
      statusP: sequencerV30.SequencerAdminStatus
  ): ParsingResult[SequencerAdminStatus] =
    Right(SequencerAdminStatus(statusP.acceptsAdminChanges))

  implicit val implicitPrettyString: Pretty[String] = PrettyInstances.prettyString
  override protected val pretty: Pretty[SequencerAdminStatus] =
    prettyOfClass[SequencerAdminStatus](
      param("admin", _.acceptsAdminChanges)
    )
}
