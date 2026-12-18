// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.admin.api.client.data

import cats.syntax.either.*
import cats.syntax.option.*
import cats.syntax.traverse.*
import com.digitalasset.canton.ProtoDeserializationError.{InvariantViolation, UnrecognizedEnum}
import com.digitalasset.canton.admin.api.client.data.NodeStatus.*
import com.digitalasset.canton.admin.health.v30
import com.digitalasset.canton.admin.health.v30.NotInitialized.WaitingForExternalInput as V30WaitingForExternalInput
import com.digitalasset.canton.config.RequireTypes.Port
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.serialization.ProtoConverter
import com.digitalasset.canton.serialization.ProtoConverter.{DurationConverter, ParsingResult}
import com.digitalasset.canton.topology.UniqueIdentifier
import com.digitalasset.canton.version.ReleaseVersion

import java.time.Duration

sealed trait NodeStatus[+S <: NodeStatus.Status]
    extends PrettyPrintingFromCompanion
    with Product
    with Serializable {
  def trySuccess: S
  def successOption: Option[S]

  def isRunning: Boolean
  def isInitialized: Boolean

  /** Return the node activeness if it is known or None otherwise.
    */
  def isActive: Option[Boolean]
  def releaseVersion: Option[ReleaseVersion]
}

object NodeStatus {

  /** A failure to query the node's status */
  final case class Failure(msg: String) extends NodeStatus[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[Failure] = Failure

    override def trySuccess: Nothing =
      sys.error(s"Status did not complete successfully. Error: $msg")
    override def successOption: Option[Nothing] = None

    override def isActive: Option[Boolean] = None

    override def isInitialized: Boolean = false

    override def isRunning: Boolean = false

    override def releaseVersion: Option[ReleaseVersion] = None
  }

  /** A node is running but not yet initialized.
    *
    * @param version
    *   The version of the node binary, if known. May be `None` when talking to an older node that
    *   did not yet include the version in its `NotInitialized` status, or if the version string
    *   could not be parsed.
    */
  final case class NotInitialized(
      active: Boolean,
      waitingFor: Option[WaitingForExternalInput],
      version: Option[ReleaseVersion],
  ) extends NodeStatus[Nothing] {
    override def prettyCompanion: PrettyPrintingCompanion[NotInitialized] = NotInitialized

    override def trySuccess: Nothing = sys.error(s"Node is not yet initialized.")
    override def successOption: Option[Nothing] = None

    override def isActive: Option[Boolean] = Some(active)

    override def isInitialized: Boolean = false

    override def isRunning: Boolean = true

    override def releaseVersion: Option[ReleaseVersion] = version
  }

  final case class Success[S <: Status](status: S) extends NodeStatus[S] {
    override def trySuccess: S = status
    override def prettyCompanion: PrettyPrintingCompanion[Success[? <: Status]] = Success
    override def successOption: Option[S] = status.some

    override def isActive: Option[Boolean] = Some(status.active)

    override def isInitialized: Boolean = true

    override def isRunning: Boolean = true

    override def releaseVersion: Option[ReleaseVersion] = Some(status.version)
  }

  object Failure extends PrettyPrintingCompanion[Failure] {
    override protected val pretty: Pretty[Failure] = prettyOfString(_.msg)
  }

  object NotInitialized extends PrettyPrintingCompanion[NotInitialized] {
    override protected val pretty: Pretty[NotInitialized] =
      prettyOfClass(
        param("active", _.active),
        paramIfDefined("waitingFor", _.waitingFor),
        paramIfDefined("version", _.version),
      )
  }

  object Success extends PrettyPrintingCompanion[Success[? <: Status]] {
    override protected val pretty: Pretty[Success[? <: Status]] =
      prettyOfParam[Success[? <: Status], Status](_.status)
  }

  trait Status extends PrettyPrintingFromCompanion with Product with Serializable {
    def uid: UniqueIdentifier
    def uptime: Duration
    def ports: Map[String, Port]
    def active: Boolean
    def components: Seq[ComponentStatus]
    def version: ReleaseVersion
  }

  def portsString(ports: Map[String, Port]): String =
    multiline(ports.map { case (portDescription, port) =>
      s"$portDescription: ${port.unwrap}"
    }.toSeq)

  def multiline(elements: Seq[String]): String =
    if (elements.isEmpty) "None" else elements.map(el => s"${System.lineSeparator()}\t$el").mkString
}

sealed abstract class WaitingForExternalInput extends PrettyPrintingFromCompanion

case object WaitingForId extends WaitingForExternalInput {
  override def prettyCompanion: PrettyPrintingCompanion[WaitingForId.type] =
    WaitingForIdPrettyPrintingCompanion
}

private object WaitingForIdPrettyPrintingCompanion
    extends PrettyPrintingCompanion[WaitingForId.type] {
  override protected val pretty: Pretty[WaitingForId.type] = prettyOfString(_ => "ID")
}

case object WaitingForNodeTopology extends WaitingForExternalInput {
  override def prettyCompanion: PrettyPrintingCompanion[WaitingForNodeTopology.type] =
    WaitingForNodeTopologyPrettyPrintingCompanion
}

private object WaitingForNodeTopologyPrettyPrintingCompanion
    extends PrettyPrintingCompanion[WaitingForNodeTopology.type] {
  override protected val pretty: Pretty[WaitingForNodeTopology.type] =
    prettyOfString(_ => "Node Topology")
}

case object WaitingForInitialization extends WaitingForExternalInput {
  override def prettyCompanion: PrettyPrintingCompanion[WaitingForInitialization.type] =
    WaitingForInitializationPrettyPrintingCompanion
}

private object WaitingForInitializationPrettyPrintingCompanion
    extends PrettyPrintingCompanion[WaitingForInitialization.type] {
  override protected val pretty: Pretty[WaitingForInitialization.type] =
    prettyOfString(_ => "Initialization")
}

object WaitingForExternalInput {
  def fromProtoV30(
      externalInput: V30WaitingForExternalInput
  ): ParsingResult[Option[WaitingForExternalInput]] = externalInput match {
    case V30WaitingForExternalInput.WAITING_FOR_EXTERNAL_INPUT_UNSPECIFIED => Right(None)
    case V30WaitingForExternalInput.WAITING_FOR_EXTERNAL_INPUT_ID => Right(Some(WaitingForId))
    case V30WaitingForExternalInput.WAITING_FOR_EXTERNAL_INPUT_NODE_TOPOLOGY =>
      Right(Some(WaitingForNodeTopology))
    case V30WaitingForExternalInput.WAITING_FOR_EXTERNAL_INPUT_INITIALIZATION =>
      Right(Some(WaitingForInitialization))
    case V30WaitingForExternalInput.Unrecognized(unrecognizedValue) =>
      Left(UnrecognizedEnum("waiting_for_external_input", unrecognizedValue))
  }
}

final case class SimpleStatus(
    uid: UniqueIdentifier,
    uptime: Duration,
    ports: Map[String, Port],
    active: Boolean,
    topologyQueue: TopologyQueueStatus,
    components: Seq[ComponentStatus],
    version: ReleaseVersion,
) extends NodeStatus.Status {
  override def prettyCompanion: PrettyPrintingCompanion[SimpleStatus] = SimpleStatus
}

object SimpleStatus extends PrettyPrintingCompanion[SimpleStatus] {
  override protected val pretty: Pretty[SimpleStatus] =
    prettyOfString(status =>
      Seq(
        s"Node uid: ${status.uid.toProtoPrimitive}",
        show"Uptime: ${status.uptime}",
        s"Ports: ${portsString(status.ports)}",
        s"Active: ${status.active}",
        s"Components: ${multiline(status.components.map(_.toString))}",
        s"Version: ${status.version}",
      ).mkString(System.lineSeparator())
    )

  def fromProtoV30(proto: v30.Status): ParsingResult[SimpleStatus] =
    for {
      uid <- UniqueIdentifier.fromProtoPrimitive(proto.uid, "Status.uid")
      uptime <- ProtoConverter
        .required("Status.uptime", proto.uptime)
        .flatMap(DurationConverter.fromProtoPrimitive)
      ports <- proto.ports.toList
        .traverse { case (description, port) =>
          Port
            .create(port)
            .leftMap(InvariantViolation.toProtoDeserializationError("port", _))
            .map(p => (description, p))
        }
        .map(_.toMap)
      topology <- ProtoConverter.parseRequired(
        TopologyQueueStatus.fromProto,
        "TopologyQueueStatus.topology_queues",
        proto.topologyQueues,
      )
      components <- proto.components.toList.traverse(ComponentStatus.fromProtoV30)
      version <- ReleaseVersion.fromProtoPrimitive(proto.version, "Status.version")
    } yield SimpleStatus(
      uid,
      uptime,
      ports,
      proto.active,
      topology,
      components,
      version,
    )
}

/** Topology manager queue status
  *
  * Status around topology management queues
  * @param manager
  *   number of queued commands in the topology manager
  * @param dispatcher
  *   number of queued transactions in the dispatcher
  * @param clients
  *   number of observed transactions that are not yet effective
  */
final case class TopologyQueueStatus(manager: Int, dispatcher: Int, clients: Int)
    extends PrettyPrintingFromCompanion {
  def isIdle: Boolean = Seq(manager, dispatcher, clients).forall(_ == 0)

  override def prettyCompanion: PrettyPrintingCompanion[TopologyQueueStatus] = TopologyQueueStatus
}

object TopologyQueueStatus extends PrettyPrintingCompanion[TopologyQueueStatus] {
  override protected val pretty: Pretty[TopologyQueueStatus] = prettyOfClass(
    param("manager", _.manager),
    param("dispatcher", _.dispatcher),
    param("clients", _.clients),
  )
  def fromProto(
      statusP: v30.TopologyQueueStatus
  ): ParsingResult[TopologyQueueStatus] = {
    val v30.TopologyQueueStatus(manager, dispatcher, clients) = statusP
    Right(TopologyQueueStatus(manager = manager, dispatcher = dispatcher, clients = clients))
  }
}
