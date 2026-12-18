// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.sequencing

import cats.syntax.either.*
import cats.syntax.eq.*
import cats.syntax.traverse.*
import com.digitalasset.canton.admin.sequencer.v30
import com.digitalasset.canton.crypto.ValidatedPemCertificate
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.networking.grpc.{
  ClientChannelBuilder,
  ClientChannelParams,
  ManagedChannelBuilderProxy,
}
import com.digitalasset.canton.networking.{Endpoint, UrlValidator}
import com.digitalasset.canton.serialization.ProtoConverter.ParsingResult
import com.digitalasset.canton.topology.SequencerId
import com.digitalasset.canton.{ProtoDeserializationError, SequencerAlias}
import com.digitalasset.nonempty.NonEmpty

import java.net.URI
import java.util.concurrent.Executor

/** Our [[com.digitalasset.canton.config.ClientConfig]] provides the static configuration of API
  * connections between console and nodes, and between synchronizer members via the config files.
  * Participants however can connect to multiple synchronizers and sequencers, and the configuration
  * of these connections is more dynamic. The structures below are used to represent the dynamic
  * configuration of how a participant connects to a sequencer.
  */
sealed trait SequencerConnection extends PrettyPrintingFromCompanion {
  def withAlias(alias: SequencerAlias): SequencerConnection

  def toProtoV30: v30.SequencerConnection

  def addEndpoints(
      connection: String,
      additionalConnections: String*
  ): Either[String, SequencerConnection] =
    addEndpoints(new URI(connection), additionalConnections.map(new URI(_))*)

  def addEndpoints(
      connection: URI,
      additionalConnections: URI*
  ): Either[String, SequencerConnection]

  def sequencerAlias: SequencerAlias

  def certificates: Option[ValidatedPemCertificate]

  def withCertificates(certificates: ValidatedPemCertificate): SequencerConnection

  def withSequencerId(sequencerId: SequencerId): SequencerConnection

  def sequencerId: Option[SequencerId]
}

final case class GrpcSequencerConnection(
    endpoints: NonEmpty[Set[Endpoint]],
    transportSecurity: Boolean,
    customTrustCertificates: Option[ValidatedPemCertificate],
    sequencerAlias: SequencerAlias,
    sequencerId: Option[SequencerId],
) extends SequencerConnection {
  override def certificates: Option[ValidatedPemCertificate] = customTrustCertificates

  def mkChannelBuilder(clientChannelBuilder: ClientChannelBuilder, params: ClientChannelParams)(
      implicit executor: Executor
  ): ManagedChannelBuilderProxy =
    // This is only called by the GrpcSequencerConnectClient, and the unicity of endpoints has been checked before.
    ManagedChannelBuilderProxy(
      clientChannelBuilder
        .create(
          endpoints.head1,
          useTls = transportSecurity,
          executor,
          customTrustCertificates,
          params,
        )
    )

  override def toProtoV30: v30.SequencerConnection =
    v30.SequencerConnection(
      v30.SequencerConnection.Type.Grpc(
        v30.SequencerConnection.Grpc(
          endpoints.map(_.toURI(transportSecurity).toString).toList,
          transportSecurity,
          customTrustCertificates.map(_.toProtoPrimitive),
        )
      ),
      alias = sequencerAlias.toProtoPrimitive,
      sequencerId = sequencerId.map(_.toProtoPrimitive),
    )

  override def prettyCompanion: PrettyPrintingCompanion[GrpcSequencerConnection] =
    GrpcSequencerConnection

  override def addEndpoints(
      connection: URI,
      additionalConnections: URI*
  ): Either[String, SequencerConnection] =
    Endpoint
      .fromUris(NonEmpty(Seq, connection, additionalConnections*))
      .map(newEndpoints => copy(endpoints = endpoints ++ newEndpoints._1))

  override def withCertificates(certificates: ValidatedPemCertificate): SequencerConnection =
    copy(customTrustCertificates = Some(certificates))

  override def withAlias(alias: SequencerAlias): SequencerConnection = copy(sequencerAlias = alias)

  override def withSequencerId(sequencerId: SequencerId): SequencerConnection =
    copy(sequencerId = Some(sequencerId))
}

object GrpcSequencerConnection extends PrettyPrintingCompanion[GrpcSequencerConnection] {

  override protected val pretty: Pretty[GrpcSequencerConnection] = prettyOfClass(
    param("sequencerAlias", _.sequencerAlias),
    paramIfDefined("sequencerId", _.sequencerId),
    param("endpoints", x => x.endpoints.map(_.toURI(x.transportSecurity)).toList),
    paramIfTrue("transportSecurity", _.transportSecurity),
    paramIfTrue("customTrustCertificates", _.customTrustCertificates.nonEmpty),
  )

  def create(
      connection: String,
      customTrustCertificates: Option[ValidatedPemCertificate] = None,
      sequencerAlias: SequencerAlias = SequencerAlias.Default,
      sequencerId: Option[SequencerId] = None,
  ): Either[String, GrpcSequencerConnection] =
    for {
      uri <- UrlValidator.validate(connection).leftMap(_.message)
      endpointsWithTlsFlag <- Endpoint.fromUris(NonEmpty(Seq, uri))
      (endpoints, useTls) = endpointsWithTlsFlag
    } yield GrpcSequencerConnection(
      endpoints.toSet,
      useTls,
      customTrustCertificates,
      sequencerAlias,
      sequencerId,
    )
}

object SequencerConnection {
  def fromProtoV30(
      configP: v30.SequencerConnection
  ): ParsingResult[SequencerConnection] =
    configP.`type` match {
      case v30.SequencerConnection.Type.Empty => Left(ProtoDeserializationError.FieldNotSet("type"))
      case v30.SequencerConnection.Type.Grpc(grpc) =>
        fromGrpcProto(grpc, configP.alias, configP.sequencerId)
    }

  private def fromGrpcProto(
      grpcP: v30.SequencerConnection.Grpc,
      alias: String,
      sequencerIdP: Option[String],
  ): ParsingResult[SequencerConnection] =
    for {
      uris <- grpcP.connections
        .traverse { connection =>
          UrlValidator
            .validate(connection)
            .leftMap(err =>
              ProtoDeserializationError
                .OtherError(s"Connection `$connection` is invalid: ${err.message}")
            )
        }
      urisNE <- NonEmpty.from(uris).toRight(ProtoDeserializationError.FieldNotSet("connections"))
      endpoints <- Endpoint
        .fromUris(urisNE)
        .leftMap(err => ProtoDeserializationError.ValueConversionError("connections", err))
      sequencerAlias <- SequencerAlias.fromProtoPrimitive(alias)
      sequencerId <- sequencerIdP.traverse(SequencerId.fromProtoPrimitive(_, "sequencer_id"))
      customTrustCertificates <- grpcP.customTrustCertificates.traverse(
        ValidatedPemCertificate.fromProtoPrimitive
      )
    } yield GrpcSequencerConnection(
      endpoints._1.toSet,
      grpcP.transportSecurity,
      customTrustCertificates,
      sequencerAlias,
      sequencerId,
    )

  def merge(connections: Seq[SequencerConnection]): Either[String, SequencerConnection] =
    for {
      connectionsNel <- NonEmpty
        .from(connections)
        .toRight("There must be at least one sequencer connection defined")
      _ <- Either.cond(
        connections.forall(_.sequencerAlias === connectionsNel.head1.sequencerAlias),
        (),
        "Sequencer connections can only be merged of the same alias",
      )
      firstSequencerIdO = connectionsNel.map(_.sequencerId).collectFirst { case Some(sequencerId) =>
        sequencerId
      }
      _ <- Either.cond(
        connections
          .flatMap(_.sequencerId)
          .forall(sequencerId => firstSequencerIdO.forall(_ === sequencerId)),
        (),
        "Sequencer connections can only be merged of the same sequencer id",
      )

      conn <- connectionsNel.head1 match {
        case grpc @ GrpcSequencerConnection(endpoints, _, _, _, _) =>
          for {
            allMergedEndpoints <- connectionsNel.tail1.flatTraverse {
              case grpc: GrpcSequencerConnection => Right(grpc.endpoints.forgetNE.toSeq)
              case _ => Left("Cannot merge grpc and http sequencer connections")
            }
          } yield grpc.copy(
            endpoints = endpoints ++ allMergedEndpoints,
            sequencerId = firstSequencerIdO,
          )
      }
    } yield conn
}
